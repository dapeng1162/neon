use bytes::{BufMut, Bytes, BytesMut};
use pageserver_api::key::CompactKey;
use postgres_ffi::{PgMajorVersion, has_wide_xids};
use prost::{DecodeError, EncodeError, Message};
use serde::{Serialize, de::DeserializeOwned};
use tokio::io::AsyncWriteExt;
use utils::bin_ser::{BeSer, DeserializeError, SerializeError};
use utils::lsn::Lsn;
use utils::postgres_client::{Compression, InterpretedFormat};

use crate::models::{
    FlushUncommittedRecords, InterpretedWalRecord, InterpretedWalRecords, MetadataRecord, proto,
};
use crate::serialized_batch::{
    ObservedValueMeta, SerializedValueBatch, SerializedValueMeta, ValueMeta,
};

mod legacy;

#[derive(Debug, thiserror::Error)]
pub enum ToWireFormatError {
    #[error("interpreted WAL cannot be represented with 32-bit XIDs")]
    XidWidth,
    #[error("{0}")]
    Bincode(#[from] SerializeError),
    #[error("{0}")]
    Protobuf(#[from] ProtobufSerializeError),
    #[error("{0}")]
    Compression(#[from] std::io::Error),
}

#[derive(Debug, thiserror::Error)]
pub enum ProtobufSerializeError {
    #[error("{0}")]
    MetadataRecord(#[from] SerializeError),
    #[error("{0}")]
    Encode(#[from] EncodeError),
}

#[derive(Debug, thiserror::Error)]
pub enum FromWireFormatError {
    #[error("incompatible interpreted WAL XID width")]
    XidWidth,
    #[error("{0}")]
    Bincode(#[from] DeserializeError),
    #[error("{0}")]
    Protobuf(#[from] ProtobufDeserializeError),
    #[error("{0}")]
    Decompress(#[from] std::io::Error),
}

#[derive(Debug, thiserror::Error)]
pub enum ProtobufDeserializeError {
    #[error("{0}")]
    Transcode(#[from] TranscodeError),
    #[error("{0}")]
    Decode(#[from] DecodeError),
}

#[derive(Debug, thiserror::Error)]
pub enum TranscodeError {
    #[error("{0}")]
    BadInput(String),
    #[error("{0}")]
    MetadataRecord(#[from] DeserializeError),
}

pub trait ToWireFormat {
    fn to_wire(
        self,
        format: InterpretedFormat,
        compression: Option<Compression>,
        pg_version: PgMajorVersion,
    ) -> impl std::future::Future<Output = Result<Bytes, ToWireFormatError>> + Send;
}

pub trait FromWireFormat {
    type T;
    fn from_wire(
        buf: &Bytes,
        format: InterpretedFormat,
        compression: Option<Compression>,
        pg_version: PgMajorVersion,
    ) -> impl std::future::Future<Output = Result<Self::T, FromWireFormatError>> + Send;
}

// Interpreted WAL contains bincode metadata even when the enclosing
// message is protobuf. An experimental sender and receiver must agree on
// the timeline XID width. Legacy wire bytes remain entirely unchanged.
// A zero protobuf field tag, or zero bincode records followed by an invalid
// Option tag, ensures old receivers reject an experimental frame too.
const XID64_PREFIX: &[u8] = b"\0\0\0\0\0\0\0\0NEONXID64\x01";
const WIDE_ABI: bool = has_wide_xids(PgMajorVersion::PG17);

impl ToWireFormat for InterpretedWalRecords {
    async fn to_wire(
        self,
        format: InterpretedFormat,
        compression: Option<Compression>,
        pg_version: PgMajorVersion,
    ) -> Result<Bytes, ToWireFormatError> {
        use async_compression::Level;
        use async_compression::tokio::write::ZstdEncoder;

        let mut buf = BytesMut::new();
        if has_wide_xids(pg_version) {
            buf.put_slice(XID64_PREFIX);
            encode(self, format, &mut buf)?;
        } else if WIDE_ABI {
            let legacy =
                legacy::convert::<_, u32>(self).map_err(|_| ToWireFormatError::XidWidth)?;
            encode(legacy, format, &mut buf)?;
        } else {
            encode(self, format, &mut buf)?;
        }
        let buf = buf.freeze();
        let compressed_buf = match compression {
            Some(Compression::Zstd { level }) => {
                let mut encoder = ZstdEncoder::with_quality(
                    Vec::with_capacity(buf.len() / 4),
                    Level::Precise(level as i32),
                );
                encoder.write_all(&buf).await?;
                encoder.shutdown().await?;
                Bytes::from(encoder.into_inner())
            }
            None => buf,
        };

        Ok(compressed_buf)
    }
}

impl FromWireFormat for InterpretedWalRecords {
    type T = Self;

    async fn from_wire(
        buf: &Bytes,
        format: InterpretedFormat,
        compression: Option<Compression>,
        pg_version: PgMajorVersion,
    ) -> Result<Self, FromWireFormatError> {
        let decompressed_buf = match compression {
            Some(Compression::Zstd { .. }) => {
                use async_compression::tokio::write::ZstdDecoder;
                let mut decoded_buf = Vec::with_capacity(buf.len());
                let mut decoder = ZstdDecoder::new(&mut decoded_buf);
                decoder.write_all(buf).await?;
                decoder.flush().await?;
                Bytes::from(decoded_buf)
            }
            None => buf.clone(),
        };

        let wide = has_wide_xids(pg_version);
        if decompressed_buf.starts_with(XID64_PREFIX) != wide {
            return Err(FromWireFormatError::XidWidth);
        }
        if wide {
            decode(decompressed_buf.slice(XID64_PREFIX.len()..), format)
        } else if WIDE_ABI {
            let legacy = decode::<u32>(decompressed_buf, format)?;
            legacy::convert(legacy).map_err(|_| FromWireFormatError::XidWidth)
        } else {
            decode(decompressed_buf, format)
        }
    }
}

fn encode<Xid: Serialize + Into<u64>>(
    records: InterpretedWalRecords<Xid>,
    format: InterpretedFormat,
    buf: &mut BytesMut,
) -> Result<(), ToWireFormatError> {
    match format {
        InterpretedFormat::Bincode => records.ser_into(&mut buf.writer())?,
        InterpretedFormat::Protobuf => {
            let proto: proto::InterpretedWalRecords = records.try_into()?;
            proto
                .encode(buf)
                .map_err(|e| ToWireFormatError::Protobuf(e.into()))?;
        }
    }
    Ok(())
}

fn decode<Xid: DeserializeOwned + TryFrom<u64>>(
    payload: Bytes,
    format: InterpretedFormat,
) -> Result<InterpretedWalRecords<Xid>, FromWireFormatError> {
    match format {
        InterpretedFormat::Bincode => {
            InterpretedWalRecords::des(&payload).map_err(FromWireFormatError::Bincode)
        }
        InterpretedFormat::Protobuf => {
            let proto = proto::InterpretedWalRecords::decode(payload)
                .map_err(|e| FromWireFormatError::Protobuf(e.into()))?;
            InterpretedWalRecords::try_from(proto)
                .map_err(|e| FromWireFormatError::Protobuf(e.into()))
        }
    }
}

impl<Xid: Serialize + Into<u64>> TryFrom<InterpretedWalRecords<Xid>>
    for proto::InterpretedWalRecords
{
    type Error = SerializeError;

    fn try_from(value: InterpretedWalRecords<Xid>) -> Result<Self, Self::Error> {
        let records = value
            .records
            .into_iter()
            .map(proto::InterpretedWalRecord::try_from)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(proto::InterpretedWalRecords {
            records,
            next_record_lsn: Some(value.next_record_lsn.0),
            raw_wal_start_lsn: value.raw_wal_start_lsn.map(|l| l.0),
        })
    }
}

impl<Xid: Serialize + Into<u64>> TryFrom<InterpretedWalRecord<Xid>>
    for proto::InterpretedWalRecord
{
    type Error = SerializeError;

    fn try_from(value: InterpretedWalRecord<Xid>) -> Result<Self, Self::Error> {
        let metadata_record = value
            .metadata_record
            .map(|meta_rec| -> Result<Vec<u8>, Self::Error> {
                let mut buf = Vec::new();
                meta_rec.ser_into(&mut buf)?;
                Ok(buf)
            })
            .transpose()?;

        Ok(proto::InterpretedWalRecord {
            metadata_record,
            batch: Some(proto::SerializedValueBatch::from(value.batch)),
            next_record_lsn: value.next_record_lsn.0,
            flush_uncommitted: matches!(value.flush_uncommitted, FlushUncommittedRecords::Yes),
            xid: value.xid.into(),
        })
    }
}

impl From<SerializedValueBatch> for proto::SerializedValueBatch {
    fn from(value: SerializedValueBatch) -> Self {
        proto::SerializedValueBatch {
            raw: value.raw,
            metadata: value
                .metadata
                .into_iter()
                .map(proto::ValueMeta::from)
                .collect(),
            max_lsn: value.max_lsn.0,
            len: value.len as u64,
        }
    }
}

impl From<ValueMeta> for proto::ValueMeta {
    fn from(value: ValueMeta) -> Self {
        match value {
            ValueMeta::Observed(obs) => proto::ValueMeta {
                r#type: proto::ValueMetaType::Observed.into(),
                key: Some(proto::CompactKey::from(obs.key)),
                lsn: obs.lsn.0,
                batch_offset: None,
                len: None,
                will_init: None,
            },
            ValueMeta::Serialized(ser) => proto::ValueMeta {
                r#type: proto::ValueMetaType::Serialized.into(),
                key: Some(proto::CompactKey::from(ser.key)),
                lsn: ser.lsn.0,
                batch_offset: Some(ser.batch_offset),
                len: Some(ser.len as u64),
                will_init: Some(ser.will_init),
            },
        }
    }
}

impl From<CompactKey> for proto::CompactKey {
    fn from(value: CompactKey) -> Self {
        proto::CompactKey {
            high: (value.raw() >> 64) as u64,
            low: value.raw() as u64,
        }
    }
}

impl<Xid: DeserializeOwned + TryFrom<u64>> TryFrom<proto::InterpretedWalRecords>
    for InterpretedWalRecords<Xid>
{
    type Error = TranscodeError;

    fn try_from(value: proto::InterpretedWalRecords) -> Result<Self, Self::Error> {
        let records = value
            .records
            .into_iter()
            .map(InterpretedWalRecord::<Xid>::try_from)
            .collect::<Result<_, _>>()?;

        Ok(InterpretedWalRecords {
            records,
            next_record_lsn: value
                .next_record_lsn
                .map(Lsn::from)
                .ok_or_else(|| TranscodeError::BadInput("missing next_record_lsn".to_owned()))?,
            raw_wal_start_lsn: value.raw_wal_start_lsn.map(Lsn::from),
        })
    }
}

impl<Xid: DeserializeOwned + TryFrom<u64>> TryFrom<proto::InterpretedWalRecord>
    for InterpretedWalRecord<Xid>
{
    type Error = TranscodeError;

    fn try_from(value: proto::InterpretedWalRecord) -> Result<Self, Self::Error> {
        let metadata_record = value
            .metadata_record
            .map(|mrec| -> Result<_, DeserializeError> { MetadataRecord::<Xid>::des(&mrec) })
            .transpose()?;

        let batch = {
            let batch = value.batch.ok_or_else(|| {
                TranscodeError::BadInput("InterpretedWalRecord::batch missing".to_string())
            })?;

            SerializedValueBatch::try_from(batch)?
        };

        Ok(InterpretedWalRecord {
            metadata_record,
            batch,
            next_record_lsn: Lsn(value.next_record_lsn),
            flush_uncommitted: if value.flush_uncommitted {
                FlushUncommittedRecords::Yes
            } else {
                FlushUncommittedRecords::No
            },
            xid: Xid::try_from(value.xid).map_err(|_| {
                TranscodeError::BadInput("XID exceeds the configured PostgreSQL ABI".to_owned())
            })?,
        })
    }
}

impl TryFrom<proto::SerializedValueBatch> for SerializedValueBatch {
    type Error = TranscodeError;

    fn try_from(value: proto::SerializedValueBatch) -> Result<Self, Self::Error> {
        let metadata = value
            .metadata
            .into_iter()
            .map(ValueMeta::try_from)
            .collect::<Result<Vec<_>, _>>()?;

        Ok(SerializedValueBatch {
            raw: value.raw,
            metadata,
            max_lsn: Lsn(value.max_lsn),
            len: value.len as usize,
        })
    }
}

impl TryFrom<proto::ValueMeta> for ValueMeta {
    type Error = TranscodeError;

    fn try_from(value: proto::ValueMeta) -> Result<Self, Self::Error> {
        match proto::ValueMetaType::try_from(value.r#type) {
            Ok(proto::ValueMetaType::Serialized) => {
                Ok(ValueMeta::Serialized(SerializedValueMeta {
                    key: value
                        .key
                        .ok_or_else(|| {
                            TranscodeError::BadInput("ValueMeta::key missing".to_string())
                        })?
                        .into(),
                    lsn: Lsn(value.lsn),
                    batch_offset: value.batch_offset.ok_or_else(|| {
                        TranscodeError::BadInput("ValueMeta::batch_offset missing".to_string())
                    })?,
                    len: value.len.ok_or_else(|| {
                        TranscodeError::BadInput("ValueMeta::len missing".to_string())
                    })? as usize,
                    will_init: value.will_init.ok_or_else(|| {
                        TranscodeError::BadInput("ValueMeta::will_init missing".to_string())
                    })?,
                }))
            }
            Ok(proto::ValueMetaType::Observed) => Ok(ValueMeta::Observed(ObservedValueMeta {
                key: value
                    .key
                    .ok_or_else(|| TranscodeError::BadInput("ValueMeta::key missing".to_string()))?
                    .into(),
                lsn: Lsn(value.lsn),
            })),
            Err(_) => Err(TranscodeError::BadInput(format!(
                "Unexpected ValueMeta::type {}",
                value.r#type
            ))),
        }
    }
}

impl From<proto::CompactKey> for CompactKey {
    fn from(value: proto::CompactKey) -> Self {
        (((value.high as i128) << 64) | (value.low as i128)).into()
    }
}

#[test]
fn test_compact_key_with_large_relnode() {
    use pageserver_api::key::Key;

    let inputs = vec![
        Key {
            field1: 0,
            field2: 0x100,
            field3: 0x200,
            field4: 0,
            field5: 0x10,
            field6: 0x5,
        },
        Key {
            field1: 0,
            field2: 0x100,
            field3: 0x200,
            field4: 0x007FFFFF,
            field5: 0x10,
            field6: 0x5,
        },
        Key {
            field1: 0,
            field2: 0x100,
            field3: 0x200,
            field4: 0x00800000,
            field5: 0x10,
            field6: 0x5,
        },
        Key {
            field1: 0,
            field2: 0x100,
            field3: 0x200,
            field4: 0x00800001,
            field5: 0x10,
            field6: 0x5,
        },
        Key {
            field1: 0,
            field2: 0xFFFFFFFF,
            field3: 0xFFFFFFFF,
            field4: 0xFFFFFFFF,
            field5: 0x0,
            field6: 0x0,
        },
    ];

    for input in inputs {
        assert!(input.is_valid_key_on_write_path());
        let compact = input.to_compact();
        let proto: proto::CompactKey = compact.into();
        let from_proto: CompactKey = proto.into();

        assert_eq!(
            compact, from_proto,
            "Round trip failed for key with relnode={:#x}",
            input.field4
        );
    }
}

#[tokio::test]
async fn interpreted_wal_requires_matching_abi() {
    for format in [InterpretedFormat::Bincode, InterpretedFormat::Protobuf] {
        let batch = InterpretedWalRecords {
            records: vec![],
            next_record_lsn: Lsn(128),
            raw_wal_start_lsn: Some(Lsn(96)),
        };
        let wire = batch
            .to_wire(format, None, PgMajorVersion::PG17)
            .await
            .unwrap();
        let other = if WIDE_ABI {
            wire.slice(XID64_PREFIX.len()..)
        } else {
            Bytes::from([XID64_PREFIX, wire.as_ref()].concat())
        };
        assert!(matches!(
            InterpretedWalRecords::from_wire(&other, format, None, PgMajorVersion::PG17).await,
            Err(FromWireFormatError::XidWidth)
        ));
        let roundtrip = InterpretedWalRecords::from_wire(&wire, format, None, PgMajorVersion::PG17)
            .await
            .unwrap();
        assert_eq!(roundtrip.next_record_lsn, Lsn(128));
    }
}

#[tokio::test]
async fn legacy_interpreted_wal_golden_frames() {
    use crate::models::{ClogRecord, ClogTruncate};
    use postgres_ffi::WalXid;
    // Original u32 wire layouts. Includes an embedded bincode CLOG truncate
    // with a high-bit transaction ID and the independent header XID.
    const BINCODE: &[u8] = b"\0\0\0\0\0\0\0\x01\x01\
        \0\0\0\x04\0\0\0\x01\0\0\0\x04\xde\xad\xbe\xef\0\0\0\x05\
        \0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\
        \0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\
        \0\0\0\0\0\0\0\x80\0\0\0\x01\0\0\x01\x2c\
        \0\0\0\0\0\0\0\x80\x01\0\0\0\0\0\0\0\x60";
    const PROTOBUF: &[u8] = b"\x0a\x1e\x0a\x14\
        \0\0\0\x04\0\0\0\x01\0\0\0\x04\xde\xad\xbe\xef\0\0\0\x05\
        \x12\x00\x18\x80\x01\x28\xac\x02\x10\x80\x01\x18\x60";

    for version in [
        PgMajorVersion::PG14,
        PgMajorVersion::PG15,
        PgMajorVersion::PG16,
        PgMajorVersion::PG17,
    ] {
        if has_wide_xids(version) {
            continue;
        }
        for (format, expected) in [
            (InterpretedFormat::Bincode, BINCODE),
            (InterpretedFormat::Protobuf, PROTOBUF),
        ] {
            let batch = |oldest| InterpretedWalRecords {
                records: vec![InterpretedWalRecord {
                    metadata_record: Some(MetadataRecord::Clog(ClogRecord::Truncate(
                        ClogTruncate {
                            pageno: 4,
                            oldest_xid: oldest,
                            oldest_xid_db: 5,
                        },
                    ))),
                    batch: SerializedValueBatch::default(),
                    next_record_lsn: Lsn(128),
                    flush_uncommitted: FlushUncommittedRecords::No,
                    xid: 300,
                }],
                next_record_lsn: Lsn(128),
                raw_wal_start_lsn: Some(Lsn(96)),
            };
            let payload = batch(0xdeadbeef)
                .to_wire(format, None, version)
                .await
                .unwrap();
            assert_eq!(payload.as_ref(), expected);
            let decoded = InterpretedWalRecords::from_wire(&payload, format, None, version)
                .await
                .unwrap();
            assert_eq!(decoded.records[0].xid, 300);
            assert_eq!(
                decoded.to_wire(format, None, version).await.unwrap(),
                payload
            );
            let compression = Some(Compression::Zstd { level: 1 });
            let compressed = batch(0xdeadbeef)
                .to_wire(format, compression, version)
                .await
                .unwrap();
            let decoded =
                InterpretedWalRecords::from_wire(&compressed, format, compression, version)
                    .await
                    .unwrap();
            assert_eq!(
                decoded.to_wire(format, None, version).await.unwrap(),
                payload
            );
            if WIDE_ABI {
                let high = WalXid::try_from(1_u64 << 32).unwrap();
                assert!(matches!(
                    batch(high).to_wire(format, None, version).await,
                    Err(ToWireFormatError::XidWidth)
                ));
                assert!(matches!(
                    InterpretedWalRecords::from_wire(&payload, format, None, PgMajorVersion::PG17)
                        .await,
                    Err(FromWireFormatError::XidWidth)
                ));
            }
        }
    }
}

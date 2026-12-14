//! This module defines the WAL record format used within the pageserver.

use bytes::Bytes;
use postgres_ffi::walrecord::{MultiXactMember, describe_postgres_wal_record};
use postgres_ffi::{MultiXactId, MultiXactOffset, TransactionId, pg_constants};
use postgres_ffi_types::TimestampTz;
use serde::{Deserialize, Serialize};
use utils::bin_ser::DeserializeError;

/// All transactions in one CLOG update belong to the same 32K-XID page.
/// A page number and u16 offsets retain every XID bit and keep even a full
/// page below the vectored read limit used by existing pageservers.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct ClogPageData {
    version: [u8; 4],
    page: u64,
    offsets: Vec<u16>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(try_from = "ClogPageData")]
pub struct ClogPage64(ClogPageData);

impl ClogPage64 {
    const VERSION: [u8; 4] = *b"CLG1";
    const PER_PAGE: u64 = pg_constants::CLOG_XACTS_PER_PAGE as u64;

    pub fn from_xids(page: u64, xids: &[u64]) -> anyhow::Result<Self> {
        let mut offsets = Vec::with_capacity(xids.len());
        for &xid in xids {
            anyhow::ensure!(xid / Self::PER_PAGE == page, "XID on wrong CLOG page");
            offsets.push(u16::try_from(xid % Self::PER_PAGE)?);
        }
        Self::try_from(ClogPageData {
            version: Self::VERSION,
            page,
            offsets,
        })
    }

    pub fn page(&self) -> u64 {
        self.0.page
    }

    pub fn offsets(&self) -> &[u16] {
        &self.0.offsets
    }
}

// Enforce the same bounds during ingest and when reading a delta layer.
impl TryFrom<ClogPageData> for ClogPage64 {
    type Error = anyhow::Error;

    fn try_from(data: ClogPageData) -> Result<Self, Self::Error> {
        anyhow::ensure!(data.version == Self::VERSION, "unknown wide CLOG format");
        anyhow::ensure!(data.page <= u64::MAX / Self::PER_PAGE, "CLOG page overflow");
        anyhow::ensure!(
            !data.offsets.is_empty() && data.offsets.len() <= Self::PER_PAGE as usize,
            "invalid CLOG offset count"
        );
        anyhow::ensure!(
            data.offsets.iter().all(|&offset| {
                u64::from(offset) < Self::PER_PAGE
                    && (data.page > 0
                        || u32::from(offset) >= pg_constants::FIRST_NORMAL_TRANSACTION_ID)
            }),
            "invalid CLOG offset"
        );
        Ok(Self(data))
    }
}

#[test]
fn clog_page_encoding_checks_width_and_version() -> anyhow::Result<()> {
    use utils::bin_ser::BeSer;

    let page = 0x0001_0123_4567_89ab;
    let start = page * ClogPage64::PER_PAGE;
    let xids = ClogPage64::from_xids(page, &[start, start + 0x7fff])?;
    let encoded = xids.ser()?;
    // Layer records use big-endian bincode, independent of native WAL order.
    assert_eq!(
        encoded,
        b"CLG1\x00\x01\x01\x23\x45\x67\x89\xab\0\0\0\0\0\0\0\x02\0\0\x7f\xff"
    );
    assert_eq!(ClogPage64::des(&encoded)?, xids);
    assert!(ClogPage64::from_xids(page, &[start - 1]).is_err());
    assert!(ClogPage64::from_xids(page, &[start + 0x8000]).is_err());
    assert!(ClogPage64::from_xids(0, &[2]).is_err());
    assert!(ClogPage64::from_xids(page, &[]).is_err());
    let valid = xids.0;
    for corrupt in [
        ClogPageData {
            version: *b"CLG2",
            ..valid.clone()
        },
        ClogPageData {
            page: u64::MAX / ClogPage64::PER_PAGE + 1,
            ..valid.clone()
        },
        ClogPageData {
            page: 0,
            ..valid.clone()
        },
        ClogPageData {
            offsets: vec![0x8000],
            ..valid.clone()
        },
        ClogPageData {
            offsets: vec![],
            ..valid.clone()
        },
        ClogPageData {
            offsets: vec![0; 32769],
            ..valid
        },
    ] {
        assert!(ClogPage64::des(&corrupt.ser()?).is_err());
    }
    let all = (start..start + ClogPage64::PER_PAGE).collect::<Vec<_>>();
    let rec = NeonWalRecord::ClogSet64 {
        xids: ClogPage64::from_xids(page, &all)?,
        timestamp: Some(0),
    };
    let bytes = rec.ser()?;
    assert!(bytes.len() < 65 * 1024);
    assert_eq!(NeonWalRecord::des(&bytes)?, rec);
    Ok(())
}

/// Each update to a page is represented by a NeonWalRecord. It can be a wrapper
/// around a PostgreSQL WAL record, or a custom neon-specific "record".
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum NeonWalRecord {
    /// Native PostgreSQL WAL record
    Postgres {
        will_init: bool,
        rec: Bytes,
    },

    /// Clear bits in heap visibility map. ('flags' is bitmap of bits to clear)
    ClearVisibilityMapFlags {
        new_heap_blkno: Option<u32>,
        old_heap_blkno: Option<u32>,
        flags: u8,
    },
    /// Mark transaction IDs as committed on a CLOG page
    ClogSetCommitted {
        xids: Vec<TransactionId>,
        timestamp: TimestampTz,
    },
    /// Mark transaction IDs as aborted on a CLOG page
    ClogSetAborted {
        xids: Vec<TransactionId>,
    },
    /// Extend multixact offsets SLRU
    MultixactOffsetCreate {
        mid: MultiXactId,
        moff: MultiXactOffset,
    },
    /// Extend multixact members SLRU.
    MultixactMembersCreate {
        moff: MultiXactOffset,
        members: Vec<MultiXactMember<u32>>,
    },
    /// Update the map of AUX files, either writing or dropping an entry
    AuxFile {
        file_path: String,
        content: Option<Bytes>,
    },
    // Truncate visibility map page
    TruncateVisibilityMap {
        trunc_byte: usize,
        trunc_offs: usize,
    },

    // Append new on-disk variants. Do not widen fields in existing variants:
    // a single binary must still be able to replay PG14–16 delta layers.
    ClogSet64 {
        xids: ClogPage64,
        /// A commit has a timestamp. An abort has none.
        timestamp: Option<TimestampTz>,
    },
    CsnSetCommitted {
        xids: Vec<u64>,
        commit_lsn: u64,
    },
    MultixactMembersCreate64 {
        moff: MultiXactOffset,
        members: Vec<MultiXactMember<u64>>,
    },

    /// A testing record for unit testing purposes. It supports append data to an existing image, or clear it.
    #[cfg(feature = "testing")]
    Test {
        /// Append a string to the image.
        append: String,
        /// Clear the image before appending.
        clear: bool,
        /// Treat this record as an init record. `clear` should be set to true if this field is set
        /// to true. This record does not need the history WALs to reconstruct. See [`NeonWalRecord::will_init`] and
        /// its references in `timeline.rs`.
        will_init: bool,
        /// Only append the record if the current image is the same as the one specified in this field.
        only_if: Option<String>,
    },
}

impl NeonWalRecord {
    /// Does replaying this WAL record initialize the page from scratch, or does
    /// it need to be applied over the previous image of the page?
    pub fn will_init(&self) -> bool {
        // If you change this function, you'll also need to change ValueBytes::will_init
        match self {
            NeonWalRecord::Postgres { will_init, rec: _ } => *will_init,
            #[cfg(feature = "testing")]
            NeonWalRecord::Test { will_init, .. } => *will_init,
            // None of the special neon record types currently initialize the page
            _ => false,
        }
    }

    #[cfg(feature = "testing")]
    pub fn wal_append(s: impl AsRef<str>) -> Self {
        Self::Test {
            append: s.as_ref().to_string(),
            clear: false,
            will_init: false,
            only_if: None,
        }
    }

    #[cfg(feature = "testing")]
    pub fn wal_append_conditional(s: impl AsRef<str>, only_if: impl AsRef<str>) -> Self {
        Self::Test {
            append: s.as_ref().to_string(),
            clear: false,
            will_init: false,
            only_if: Some(only_if.as_ref().to_string()),
        }
    }

    #[cfg(feature = "testing")]
    pub fn wal_clear(s: impl AsRef<str>) -> Self {
        Self::Test {
            append: s.as_ref().to_string(),
            clear: true,
            will_init: false,
            only_if: None,
        }
    }

    #[cfg(feature = "testing")]
    pub fn wal_init(s: impl AsRef<str>) -> Self {
        Self::Test {
            append: s.as_ref().to_string(),
            clear: true,
            will_init: true,
            only_if: None,
        }
    }
}

/// Build a human-readable string to describe a WAL record
///
/// For debugging purposes
pub fn describe_wal_record(rec: &NeonWalRecord) -> Result<String, DeserializeError> {
    match rec {
        NeonWalRecord::Postgres { will_init, rec } => Ok(format!(
            "will_init: {}, {}",
            will_init,
            describe_postgres_wal_record(rec)?
        )),
        _ => Ok(format!("{rec:?}")),
    }
}

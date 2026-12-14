//! This module houses types used in decoding of PG WAL
//! records.
//!
//! TODO: Generate separate types for each supported PG version

use bytes::{Buf, Bytes};
use postgres_ffi_types::TimestampTz;
use serde::{Deserialize, Serialize};
use utils::bin_ser::DeserializeError;
use utils::lsn::Lsn;

use crate::{
    BLCKSZ, BlockNumber, MultiXactId, MultiXactOffset, MultiXactStatus, Oid, PgMajorVersion,
    RepOriginId, WalXid, has_wide_xids, pg_constants,
};

/// The SQL XID type is selected at build time for PG17, but a single
/// pageserver continues to consume WAL from older servers too.
fn read_xid(buf: &mut Bytes, version: PgMajorVersion) -> WalXid {
    if has_wide_xids(version) {
        let mut bytes = [0; size_of::<WalXid>()];
        buf.copy_to_slice(&mut bytes);
        WalXid::from_le_bytes(bytes)
    } else {
        WalXid::from(buf.get_u32_le())
    }
}

/// Extract high-water XID from a wide PREPARE record without modifying its
/// image. Two-phase state contains a MAXALIGNed header, GID and child array.
pub fn prepared_max_xid(data: &[u8], xid: WalXid) -> anyhow::Result<WalXid> {
    use crate::v17::bindings::xl_xact_prepare as Header;
    use std::mem::offset_of;

    anyhow::ensure!(data.len() >= size_of::<Header>(), "short PREPARE record");
    let header_xid = (&data[offset_of!(Header, xid)..]).get_u64_le();
    anyhow::ensure!(
        header_xid == crate::wal_xid_value(xid),
        "inconsistent prepared XID"
    );
    let gidlen = (&data[offset_of!(Header, gidlen)..]).get_u16_le() as usize;
    let count = (&data[offset_of!(Header, nsubxacts)..]).get_u32_le() as usize;
    let start = size_of::<Header>().next_multiple_of(8) + gidlen.next_multiple_of(8);
    anyhow::ensure!(
        start <= data.len() && count <= (data.len() - start) / 8,
        "short PREPARE subtransaction array"
    );
    let mut children = &data[start..];
    let mut max = header_xid;
    for _ in 0..count {
        max = max.max(children.get_u64_le());
    }
    Ok(WalXid::try_from(max)?)
}

struct RecordHeader {
    xl_tot_len: u32,
    xl_xid: WalXid,
    xl_rmid: u8,
    xl_info: u8,
}

impl RecordHeader {
    fn decode(buf: &mut Bytes, version: PgMajorVersion) -> Result<Self, DeserializeError> {
        dispatch_pgversion!(version, {
            let header = pgv::XLogRecord::from_bytes(buf)?;
            Ok(Self {
                xl_tot_len: header.xl_tot_len,
                xl_xid: WalXid::from(header.xl_xid),
                xl_rmid: header.xl_rmid,
                xl_info: header.xl_info,
            })
        })
    }
}

#[repr(C)]
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct XlMultiXactCreate<Xid = WalXid> {
    pub mid: MultiXactId,
    /* new MultiXact's ID */
    pub moff: MultiXactOffset,
    /* its starting offset in members file */
    pub nmembers: u32,
    /* number of member XIDs */
    pub members: Vec<MultiXactMember<Xid>>,
}

impl XlMultiXactCreate {
    pub fn decode(buf: &mut Bytes, version: PgMajorVersion) -> anyhow::Result<Self> {
        let header = dispatch_pgversion!(
            version,
            std::mem::offset_of!(pgv::bindings::xl_multixact_create, members)
        );
        let width = dispatch_pgversion!(version, size_of::<pgv::bindings::MultiXactMember>());
        anyhow::ensure!(buf.remaining() >= header, "short MultiXact header");
        let mid = buf.get_u32_le();
        let moff = buf.get_u32_le();
        let nmembers = buf.get_u32_le();
        buf.advance(header - 12);
        anyhow::ensure!(
            buf.remaining() == nmembers as usize * width,
            "invalid MultiXact member array"
        );
        let members = (0..nmembers)
            .map(|_| MultiXactMember::decode(buf, version))
            .collect();
        Ok(Self {
            mid,
            moff,
            nmembers,
            members,
        })
    }
}

#[repr(C)]
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct XlMultiXactTruncate {
    pub oldest_multi_db: Oid,
    /* to-be-truncated range of multixact offsets */
    pub start_trunc_off: MultiXactId,
    /* just for completeness' sake */
    pub end_trunc_off: MultiXactId,

    /* to-be-truncated range of multixact members */
    pub start_trunc_memb: MultiXactOffset,
    pub end_trunc_memb: MultiXactOffset,
}

impl XlMultiXactTruncate {
    pub fn decode(buf: &mut Bytes) -> XlMultiXactTruncate {
        XlMultiXactTruncate {
            oldest_multi_db: buf.get_u32_le(),
            start_trunc_off: buf.get_u32_le(),
            end_trunc_off: buf.get_u32_le(),
            start_trunc_memb: buf.get_u32_le(),
            end_trunc_memb: buf.get_u32_le(),
        }
    }
}

#[repr(C)]
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct XlRelmapUpdate {
    pub dbid: Oid,   /* database ID, or 0 for shared map */
    pub tsid: Oid,   /* database's tablespace, or pg_global */
    pub nbytes: i32, /* size of relmap data */
}

impl XlRelmapUpdate {
    pub fn decode(buf: &mut Bytes) -> XlRelmapUpdate {
        XlRelmapUpdate {
            dbid: buf.get_u32_le(),
            tsid: buf.get_u32_le(),
            nbytes: buf.get_i32_le(),
        }
    }
}

#[repr(C)]
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct XlReploriginDrop {
    pub node_id: RepOriginId,
}

impl XlReploriginDrop {
    pub fn decode(buf: &mut Bytes) -> XlReploriginDrop {
        XlReploriginDrop {
            node_id: buf.get_u16_le(),
        }
    }
}

#[repr(C)]
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct XlReploriginSet {
    pub remote_lsn: Lsn,
    pub node_id: RepOriginId,
}

impl XlReploriginSet {
    pub fn decode(buf: &mut Bytes) -> XlReploriginSet {
        XlReploriginSet {
            remote_lsn: Lsn(buf.get_u64_le()),
            node_id: buf.get_u16_le(),
        }
    }
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct RelFileNode {
    pub spcnode: Oid, /* tablespace */
    pub dbnode: Oid,  /* database */
    pub relnode: Oid, /* relation */
}

#[repr(C)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MultiXactMember<Xid = WalXid> {
    pub xid: Xid,
    pub status: MultiXactStatus,
}

impl MultiXactMember {
    pub fn decode(buf: &mut Bytes, version: PgMajorVersion) -> MultiXactMember {
        let xid = read_xid(buf, version);
        let status = buf.get_u32_le();
        if has_wide_xids(version) {
            buf.advance(4); // Trailing padding in each array element.
        }
        MultiXactMember { xid, status }
    }
}

/// DecodedBkpBlock represents per-page data contained in a WAL record.
#[derive(Default)]
pub struct DecodedBkpBlock {
    /* Is this block ref in use? */
    //in_use: bool,

    /* Identify the block this refers to */
    pub rnode_spcnode: u32,
    pub rnode_dbnode: u32,
    pub rnode_relnode: u32,
    // Note that we have a few special forknum values for non-rel files.
    pub forknum: u8,
    pub blkno: u32,

    /* copy of the fork_flags field from the XLogRecordBlockHeader */
    pub flags: u8,

    /* Information on full-page image, if any */
    pub has_image: bool,
    /* has image, even for consistency checking */
    pub apply_image: bool,
    /* has image that should be restored */
    pub will_init: bool,
    /* record doesn't need previous page version to apply */
    //char	   *bkp_image;
    pub hole_offset: u16,
    pub hole_length: u16,
    pub bimg_offset: u32,
    pub bimg_len: u16,
    pub bimg_info: u8,

    /* Buffer holding the rmgr-specific data associated with this block */
    has_data: bool,
    data_len: u16,
}

impl DecodedBkpBlock {
    pub fn new() -> DecodedBkpBlock {
        Default::default()
    }
}

#[derive(Default)]
pub struct DecodedWALRecord {
    pub xl_xid: WalXid,
    pub xl_info: u8,
    pub xl_rmid: u8,
    pub record: Bytes, // raw XLogRecord

    pub blocks: Vec<DecodedBkpBlock>,
    pub main_data_offset: usize,
    pub origin_id: u16,
}

impl DecodedWALRecord {
    /// Check if this WAL record represents a legacy "copy" database creation, which populates new relations
    /// by reading other existing relations' data blocks.  This is more complex to apply than new-style database
    /// creations which simply include all the desired blocks in the WAL, so we need a helper function to detect this case.
    pub fn is_dbase_create_copy(&self, pg_version: PgMajorVersion) -> bool {
        if self.xl_rmid == pg_constants::RM_DBASE_ID {
            let info = self.xl_info & pg_constants::XLR_RMGR_INFO_MASK;
            match pg_version {
                PgMajorVersion::PG14 => {
                    // Postgres 14 database creations are always the legacy kind
                    info == crate::v14::bindings::XLOG_DBASE_CREATE
                }
                PgMajorVersion::PG15 => info == crate::v15::bindings::XLOG_DBASE_CREATE_FILE_COPY,
                PgMajorVersion::PG16 => info == crate::v16::bindings::XLOG_DBASE_CREATE_FILE_COPY,
                PgMajorVersion::PG17 => info == crate::v17::bindings::XLOG_DBASE_CREATE_FILE_COPY,
            }
        } else {
            false
        }
    }
}

/// Main routine to decode a WAL record and figure out which blocks are modified
//
// See xlogrecord.h for details
// The overall layout of an XLOG record is:
//		Fixed-size header (XLogRecord struct)
//      XLogRecordBlockHeader struct
//          If pg_constants::BKPBLOCK_HAS_IMAGE, an XLogRecordBlockImageHeader struct follows
//	           If pg_constants::BKPIMAGE_HAS_HOLE and pg_constants::BKPIMAGE_IS_COMPRESSED, an
//	           XLogRecordBlockCompressHeader struct follows.
//          If pg_constants::BKPBLOCK_SAME_REL is not set, a RelFileNode follows
//          BlockNumber follows
//      XLogRecordBlockHeader struct
//      ...
//      XLogRecordDataHeader[Short|Long] struct
//      block data
//      block data
//      ...
//      main data
//
//
// For performance reasons, the caller provides the DecodedWALRecord struct and the function just fills it in.
// It would be more natural for this function to return a DecodedWALRecord as return value,
// but reusing the caller-supplied struct avoids an allocation.
// This code is in the hot path for digesting incoming WAL, and is very performance sensitive.
//
pub fn decode_wal_record(
    record: Bytes,
    decoded: &mut DecodedWALRecord,
    pg_version: PgMajorVersion,
) -> anyhow::Result<()> {
    let mut rnode_spcnode: u32 = 0;
    let mut rnode_dbnode: u32 = 0;
    let mut rnode_relnode: u32 = 0;
    let mut got_rnode = false;
    let mut origin_id: u16 = 0;

    let mut buf = record.clone();

    // 1. Parse XLogRecord struct

    // FIXME: assume little-endian here
    let xlogrec = RecordHeader::decode(&mut buf, pg_version)?;

    tracing::trace!(
        "decode_wal_record xl_rmid = {} xl_info = {}",
        xlogrec.xl_rmid,
        xlogrec.xl_info
    );

    anyhow::ensure!(
        xlogrec.xl_tot_len as usize == record.len(),
        "WAL record length does not match xl_tot_len"
    );

    let mut last_block_id = None;
    let mut blocks_total_len: u32 = 0;
    let mut main_data_len = 0;
    let mut datatotal = 0usize;
    decoded.blocks.clear();

    // 2. Decode the headers.
    // XLogRecordBlockHeaders if any,
    // XLogRecordDataHeader[Short|Long]
    while buf.remaining() > datatotal {
        let block_id = buf.get_u8();

        match block_id {
            pg_constants::XLR_BLOCK_ID_DATA_SHORT => {
                /* XLogRecordDataHeaderShort */
                anyhow::ensure!(buf.has_remaining(), "short WAL data header");
                main_data_len = buf.get_u8() as u32;
                datatotal += main_data_len as usize;
                break;
            }

            pg_constants::XLR_BLOCK_ID_DATA_LONG => {
                /* XLogRecordDataHeaderLong */
                anyhow::ensure!(buf.remaining() >= 4, "short long WAL data header");
                main_data_len = buf.get_u32_le();
                datatotal += main_data_len as usize;
                break;
            }

            pg_constants::XLR_BLOCK_ID_ORIGIN => {
                // RepOriginId is uint16
                anyhow::ensure!(buf.remaining() >= 2, "short WAL origin");
                origin_id = buf.get_u16_le();
            }

            pg_constants::XLR_BLOCK_ID_TOPLEVEL_XID => {
                let width =
                    dispatch_pgversion!(pg_version, size_of::<pgv::bindings::TransactionId>());
                anyhow::ensure!(buf.remaining() >= width, "short top-level XID");
                buf.advance(width);
            }

            0..=pg_constants::XLR_MAX_BLOCK_ID => {
                /* XLogRecordBlockHeader */
                let mut blk = DecodedBkpBlock::new();

                anyhow::ensure!(
                    last_block_id.is_none_or(|id| id < block_id),
                    "out-of-order WAL block id"
                );
                last_block_id = Some(block_id);
                anyhow::ensure!(buf.remaining() >= 3, "short WAL block header");

                let fork_flags: u8 = buf.get_u8();
                blk.forknum = fork_flags & pg_constants::BKPBLOCK_FORK_MASK;
                blk.flags = fork_flags;
                blk.has_image = (fork_flags & pg_constants::BKPBLOCK_HAS_IMAGE) != 0;
                blk.has_data = (fork_flags & pg_constants::BKPBLOCK_HAS_DATA) != 0;
                blk.will_init = (fork_flags & pg_constants::BKPBLOCK_WILL_INIT) != 0;
                blk.data_len = buf.get_u16_le();

                anyhow::ensure!(
                    blk.has_data == (blk.data_len != 0),
                    "invalid WAL block data length"
                );

                datatotal += blk.data_len as usize;
                blocks_total_len += blk.data_len as u32;

                if blk.has_image {
                    anyhow::ensure!(buf.remaining() >= 5, "short WAL image header");
                    blk.bimg_len = buf.get_u16_le();
                    anyhow::ensure!(blk.bimg_len <= BLCKSZ, "oversized WAL image");
                    blk.hole_offset = buf.get_u16_le();
                    blk.bimg_info = buf.get_u8();

                    blk.apply_image = dispatch_pgversion!(
                        pg_version,
                        (blk.bimg_info & pgv::bindings::BKPIMAGE_APPLY) != 0
                    );

                    let blk_img_is_compressed =
                        crate::bkpimage_is_compressed(blk.bimg_info, pg_version);

                    if blk_img_is_compressed {
                        tracing::debug!("compressed block image , pg_version = {}", pg_version);
                    }

                    if blk_img_is_compressed {
                        if blk.bimg_info & pg_constants::BKPIMAGE_HAS_HOLE != 0 {
                            anyhow::ensure!(buf.remaining() >= 2, "short WAL image hole");
                            blk.hole_length = buf.get_u16_le();
                        } else {
                            blk.hole_length = 0;
                        }
                    } else {
                        blk.hole_length = BLCKSZ - blk.bimg_len;
                    }
                    datatotal += blk.bimg_len as usize;
                    blocks_total_len += blk.bimg_len as u32;

                    /*
                     * cross-check that hole_offset > 0, hole_length > 0 and
                     * bimg_len < BLCKSZ if the HAS_HOLE flag is set.
                     */
                    if blk.bimg_info & pg_constants::BKPIMAGE_HAS_HOLE != 0
                        && (blk.hole_offset == 0 || blk.hole_length == 0 || blk.bimg_len == BLCKSZ)
                    {
                        // TODO
                        /*
                        report_invalid_record(state,
                                      "pg_constants::BKPIMAGE_HAS_HOLE set, but hole offset %u length %u block image length %u at %X/%X",
                                      (unsigned int) blk->hole_offset,
                                      (unsigned int) blk->hole_length,
                                      (unsigned int) blk->bimg_len,
                                      (uint32) (state->ReadRecPtr >> 32), (uint32) state->ReadRecPtr);
                        goto err;
                                     */
                    }

                    /*
                     * cross-check that hole_offset == 0 and hole_length == 0 if
                     * the HAS_HOLE flag is not set.
                     */
                    if blk.bimg_info & pg_constants::BKPIMAGE_HAS_HOLE == 0
                        && (blk.hole_offset != 0 || blk.hole_length != 0)
                    {
                        // TODO
                        /*
                        report_invalid_record(state,
                                      "pg_constants::BKPIMAGE_HAS_HOLE not set, but hole offset %u length %u at %X/%X",
                                      (unsigned int) blk->hole_offset,
                                      (unsigned int) blk->hole_length,
                                      (uint32) (state->ReadRecPtr >> 32), (uint32) state->ReadRecPtr);
                        goto err;
                                     */
                    }

                    /*
                     * cross-check that bimg_len < BLCKSZ if the IS_COMPRESSED
                     * flag is set.
                     */
                    if !blk_img_is_compressed && blk.bimg_len == BLCKSZ {
                        // TODO
                        /*
                        report_invalid_record(state,
                                      "pg_constants::BKPIMAGE_IS_COMPRESSED set, but block image length %u at %X/%X",
                                      (unsigned int) blk->bimg_len,
                                      (uint32) (state->ReadRecPtr >> 32), (uint32) state->ReadRecPtr);
                        goto err;
                                     */
                    }

                    /*
                     * cross-check that bimg_len = BLCKSZ if neither HAS_HOLE nor
                     * IS_COMPRESSED flag is set.
                     */
                    if blk.bimg_info & pg_constants::BKPIMAGE_HAS_HOLE == 0
                        && !blk_img_is_compressed
                        && blk.bimg_len != BLCKSZ
                    {
                        // TODO
                        /*
                        report_invalid_record(state,
                                      "neither pg_constants::BKPIMAGE_HAS_HOLE nor pg_constants::BKPIMAGE_IS_COMPRESSED set, but block image length is %u at %X/%X",
                                      (unsigned int) blk->data_len,
                                      (uint32) (state->ReadRecPtr >> 32), (uint32) state->ReadRecPtr);
                        goto err;
                                     */
                    }
                }
                if fork_flags & pg_constants::BKPBLOCK_SAME_REL == 0 {
                    anyhow::ensure!(buf.remaining() >= 12, "short WAL relation locator");
                    rnode_spcnode = buf.get_u32_le();
                    rnode_dbnode = buf.get_u32_le();
                    rnode_relnode = buf.get_u32_le();
                    got_rnode = true;
                } else if !got_rnode {
                    anyhow::bail!("missing previous WAL relation locator");
                }

                blk.rnode_spcnode = rnode_spcnode;
                blk.rnode_dbnode = rnode_dbnode;
                blk.rnode_relnode = rnode_relnode;

                anyhow::ensure!(buf.remaining() >= 4, "short WAL block number");
                blk.blkno = buf.get_u32_le();
                tracing::trace!(
                    "this record affects {}/{}/{} blk {}",
                    rnode_spcnode,
                    rnode_dbnode,
                    rnode_relnode,
                    blk.blkno
                );

                decoded.blocks.push(blk);
            }

            _ => anyhow::bail!("invalid WAL block id {block_id}"),
        }
    }

    // 3. Decode blocks.
    anyhow::ensure!(datatotal == buf.remaining(), "invalid WAL data length");
    let mut ptr = record.len() - buf.remaining();
    for blk in decoded.blocks.iter_mut() {
        if blk.has_image {
            blk.bimg_offset = ptr as u32;
            ptr += blk.bimg_len as usize;
        }
        if blk.has_data {
            ptr += blk.data_len as usize;
        }
    }
    // We don't need them, so just skip blocks_total_len bytes
    buf.advance(blocks_total_len as usize);
    assert_eq!(ptr, record.len() - buf.remaining());

    let main_data_offset = (xlogrec.xl_tot_len - main_data_len) as usize;

    // 4. Decode main_data
    if main_data_len > 0 {
        assert_eq!(buf.remaining(), main_data_len as usize);
    }

    decoded.xl_xid = xlogrec.xl_xid;
    decoded.xl_info = xlogrec.xl_info;
    decoded.xl_rmid = xlogrec.xl_rmid;
    decoded.record = record;
    decoded.origin_id = origin_id;
    decoded.main_data_offset = main_data_offset;

    Ok(())
}

pub mod v14 {
    use bytes::{Buf, Bytes};

    use crate::{OffsetNumber, TransactionId};

    #[repr(C)]
    #[derive(Debug)]
    pub struct XlHeapInsert {
        pub offnum: OffsetNumber,
        pub flags: u8,
    }

    impl XlHeapInsert {
        pub fn decode(buf: &mut Bytes) -> XlHeapInsert {
            XlHeapInsert {
                offnum: buf.get_u16_le(),
                flags: buf.get_u8(),
            }
        }
    }

    #[repr(C)]
    #[derive(Debug)]
    pub struct XlHeapMultiInsert {
        pub flags: u8,
        pub _padding: u8,
        pub ntuples: u16,
    }

    impl XlHeapMultiInsert {
        pub fn decode(buf: &mut Bytes) -> XlHeapMultiInsert {
            XlHeapMultiInsert {
                flags: buf.get_u8(),
                _padding: buf.get_u8(),
                ntuples: buf.get_u16_le(),
            }
        }
    }

    #[repr(C)]
    #[derive(Debug)]
    pub struct XlHeapDelete {
        pub xmax: TransactionId,
        pub offnum: OffsetNumber,
        pub _padding: u16,
        pub t_cid: u32,
        pub infobits_set: u8,
        pub flags: u8,
    }

    impl XlHeapDelete {
        pub fn decode(buf: &mut Bytes) -> XlHeapDelete {
            XlHeapDelete {
                xmax: buf.get_u32_le(),
                offnum: buf.get_u16_le(),
                _padding: buf.get_u16_le(),
                t_cid: buf.get_u32_le(),
                infobits_set: buf.get_u8(),
                flags: buf.get_u8(),
            }
        }
    }

    #[repr(C)]
    #[derive(Debug)]
    pub struct XlHeapUpdate {
        pub old_xmax: TransactionId,
        pub old_offnum: OffsetNumber,
        pub old_infobits_set: u8,
        pub flags: u8,
        pub t_cid: u32,
        pub new_xmax: TransactionId,
        pub new_offnum: OffsetNumber,
    }

    impl XlHeapUpdate {
        pub fn decode(buf: &mut Bytes) -> XlHeapUpdate {
            XlHeapUpdate {
                old_xmax: buf.get_u32_le(),
                old_offnum: buf.get_u16_le(),
                old_infobits_set: buf.get_u8(),
                flags: buf.get_u8(),
                t_cid: buf.get_u32_le(),
                new_xmax: buf.get_u32_le(),
                new_offnum: buf.get_u16_le(),
            }
        }
    }

    #[repr(C)]
    #[derive(Debug)]
    pub struct XlHeapLock {
        pub locking_xid: TransactionId,
        pub offnum: OffsetNumber,
        pub _padding: u16,
        pub t_cid: u32,
        pub infobits_set: u8,
        pub flags: u8,
    }

    impl XlHeapLock {
        pub fn decode(buf: &mut Bytes) -> XlHeapLock {
            XlHeapLock {
                locking_xid: buf.get_u32_le(),
                offnum: buf.get_u16_le(),
                _padding: buf.get_u16_le(),
                t_cid: buf.get_u32_le(),
                infobits_set: buf.get_u8(),
                flags: buf.get_u8(),
            }
        }
    }

    #[repr(C)]
    #[derive(Debug)]
    pub struct XlHeapLockUpdated {
        pub xmax: TransactionId,
        pub offnum: OffsetNumber,
        pub infobits_set: u8,
        pub flags: u8,
    }

    impl XlHeapLockUpdated {
        pub fn decode(buf: &mut Bytes) -> XlHeapLockUpdated {
            XlHeapLockUpdated {
                xmax: buf.get_u32_le(),
                offnum: buf.get_u16_le(),
                infobits_set: buf.get_u8(),
                flags: buf.get_u8(),
            }
        }
    }

    #[repr(C)]
    #[derive(Debug)]
    pub struct XlParameterChange {
        pub max_connections: i32,
        pub max_worker_processes: i32,
        pub max_wal_senders: i32,
        pub max_prepared_xacts: i32,
        pub max_locks_per_xact: i32,
        pub wal_level: i32,
        pub wal_log_hints: bool,
        pub track_commit_timestamp: bool,
        pub _padding: [u8; 2],
    }

    impl XlParameterChange {
        pub fn decode(buf: &mut Bytes) -> XlParameterChange {
            XlParameterChange {
                max_connections: buf.get_i32_le(),
                max_worker_processes: buf.get_i32_le(),
                max_wal_senders: buf.get_i32_le(),
                max_prepared_xacts: buf.get_i32_le(),
                max_locks_per_xact: buf.get_i32_le(),
                wal_level: buf.get_i32_le(),
                wal_log_hints: buf.get_u8() != 0,
                track_commit_timestamp: buf.get_u8() != 0,
                _padding: [buf.get_u8(), buf.get_u8()],
            }
        }
    }
}

pub mod v15 {
    pub use super::v14::{
        XlHeapDelete, XlHeapInsert, XlHeapLock, XlHeapLockUpdated, XlHeapMultiInsert, XlHeapUpdate,
        XlParameterChange,
    };
}

pub mod v16 {
    use bytes::{Buf, Bytes};

    pub use super::v14::{XlHeapInsert, XlHeapMultiInsert, XlParameterChange};
    use crate::{OffsetNumber, PgMajorVersion, WalXid, walrecord::read_xid};

    // Same fields in xl_heap_lock_updated, including the XID alignment.
    pub type XlHeapLockUpdated = XlHeapDelete;

    pub struct XlHeapDelete {
        pub xmax: WalXid,
        pub offnum: OffsetNumber,
        pub infobits_set: u8,
        pub flags: u8,
    }

    impl XlHeapDelete {
        pub fn decode(buf: &mut Bytes, version: PgMajorVersion) -> XlHeapDelete {
            XlHeapDelete {
                xmax: read_xid(buf, version),
                offnum: buf.get_u16_le(),
                infobits_set: buf.get_u8(),
                flags: buf.get_u8(),
            }
        }
    }

    #[repr(C)]
    #[derive(Debug)]
    pub struct XlHeapUpdate {
        pub old_xmax: WalXid,
        pub old_offnum: OffsetNumber,
        pub old_infobits_set: u8,
        pub flags: u8,
        pub new_xmax: WalXid,
        pub new_offnum: OffsetNumber,
    }

    impl XlHeapUpdate {
        pub fn decode(buf: &mut Bytes, version: PgMajorVersion) -> XlHeapUpdate {
            XlHeapUpdate {
                old_xmax: read_xid(buf, version),
                old_offnum: buf.get_u16_le(),
                old_infobits_set: buf.get_u8(),
                flags: buf.get_u8(),
                new_xmax: {
                    // new_xmax follows four bytes of other fields in
                    // xl_heap_update. xl_neon_heap_update has a CID there.
                    if crate::has_wide_xids(version) {
                        buf.advance(4);
                    }
                    read_xid(buf, version)
                },
                new_offnum: buf.get_u16_le(),
            }
        }
    }

    #[repr(C)]
    #[derive(Debug)]
    pub struct XlHeapLock {
        pub locking_xid: WalXid,
        pub offnum: OffsetNumber,
        pub infobits_set: u8,
        pub flags: u8,
    }

    impl XlHeapLock {
        pub fn decode(buf: &mut Bytes, version: PgMajorVersion) -> XlHeapLock {
            XlHeapLock {
                locking_xid: read_xid(buf, version),
                offnum: buf.get_u16_le(),
                infobits_set: buf.get_u8(),
                flags: buf.get_u8(),
            }
        }
    }

    /* Since PG16, we have the Neon RMGR (RM_NEON_ID) to manage Neon-flavored WAL. */
    pub mod rm_neon {
        use bytes::{Buf, Bytes};

        use crate::{OffsetNumber, PgMajorVersion, WalXid, walrecord::read_xid};

        #[repr(C)]
        #[derive(Debug)]
        pub struct XlNeonHeapInsert {
            pub offnum: OffsetNumber,
            pub flags: u8,
        }

        impl XlNeonHeapInsert {
            pub fn decode(buf: &mut Bytes) -> XlNeonHeapInsert {
                XlNeonHeapInsert {
                    offnum: buf.get_u16_le(),
                    flags: buf.get_u8(),
                }
            }
        }

        #[repr(C)]
        #[derive(Debug)]
        pub struct XlNeonHeapMultiInsert {
            pub flags: u8,
            pub _padding: u8,
            pub ntuples: u16,
            pub t_cid: u32,
        }

        impl XlNeonHeapMultiInsert {
            pub fn decode(buf: &mut Bytes) -> XlNeonHeapMultiInsert {
                XlNeonHeapMultiInsert {
                    flags: buf.get_u8(),
                    _padding: buf.get_u8(),
                    ntuples: buf.get_u16_le(),
                    t_cid: buf.get_u32_le(),
                }
            }
        }

        #[repr(C)]
        #[derive(Debug)]
        pub struct XlNeonHeapDelete {
            pub xmax: WalXid,
            pub offnum: OffsetNumber,
            pub infobits_set: u8,
            pub flags: u8,
            pub t_cid: u32,
        }

        impl XlNeonHeapDelete {
            pub fn decode(buf: &mut Bytes, version: PgMajorVersion) -> XlNeonHeapDelete {
                XlNeonHeapDelete {
                    xmax: read_xid(buf, version),
                    offnum: buf.get_u16_le(),
                    infobits_set: buf.get_u8(),
                    flags: buf.get_u8(),
                    t_cid: buf.get_u32_le(),
                }
            }
        }

        #[repr(C)]
        #[derive(Debug)]
        pub struct XlNeonHeapUpdate {
            pub old_xmax: WalXid,
            pub old_offnum: OffsetNumber,
            pub old_infobits_set: u8,
            pub flags: u8,
            pub t_cid: u32,
            pub new_xmax: WalXid,
            pub new_offnum: OffsetNumber,
        }

        impl XlNeonHeapUpdate {
            pub fn decode(buf: &mut Bytes, version: PgMajorVersion) -> XlNeonHeapUpdate {
                XlNeonHeapUpdate {
                    old_xmax: read_xid(buf, version),
                    old_offnum: buf.get_u16_le(),
                    old_infobits_set: buf.get_u8(),
                    flags: buf.get_u8(),
                    t_cid: buf.get_u32_le(),
                    new_xmax: read_xid(buf, version),
                    new_offnum: buf.get_u16_le(),
                }
            }
        }

        #[repr(C)]
        #[derive(Debug)]
        pub struct XlNeonHeapLock {
            pub locking_xid: WalXid,
            pub t_cid: u32,
            pub offnum: OffsetNumber,
            pub infobits_set: u8,
            pub flags: u8,
        }

        impl XlNeonHeapLock {
            pub fn decode(buf: &mut Bytes, version: PgMajorVersion) -> XlNeonHeapLock {
                XlNeonHeapLock {
                    locking_xid: read_xid(buf, version),
                    t_cid: buf.get_u32_le(),
                    offnum: buf.get_u16_le(),
                    infobits_set: buf.get_u8(),
                    flags: buf.get_u8(),
                }
            }
        }
    }
}

pub mod v17 {
    use bytes::{Buf, Bytes};

    pub use super::v16::{
        XlHeapDelete, XlHeapInsert, XlHeapLock, XlHeapLockUpdated, XlHeapMultiInsert, XlHeapUpdate,
        XlParameterChange, rm_neon,
    };
    pub use crate::TimeLineID;
    pub use postgres_ffi_types::TimestampTz;

    #[repr(C)]
    #[derive(Debug)]
    pub struct XlEndOfRecovery {
        pub end_time: TimestampTz,
        pub this_time_line_id: TimeLineID,
        pub prev_time_line_id: TimeLineID,
        pub wal_level: i32,
    }

    impl XlEndOfRecovery {
        pub fn decode(buf: &mut Bytes) -> XlEndOfRecovery {
            XlEndOfRecovery {
                end_time: buf.get_i64_le(),
                this_time_line_id: buf.get_u32_le(),
                prev_time_line_id: buf.get_u32_le(),
                wal_level: buf.get_i32_le(),
            }
        }
    }
}

#[repr(C)]
#[derive(Debug)]
pub struct XlSmgrCreate {
    pub rnode: RelFileNode,
    // FIXME: This is ForkNumber in storage_xlog.h. That's an enum. Does it have
    // well-defined size?
    pub forknum: u8,
}

impl XlSmgrCreate {
    pub fn decode(buf: &mut Bytes) -> XlSmgrCreate {
        XlSmgrCreate {
            rnode: RelFileNode {
                spcnode: buf.get_u32_le(), /* tablespace */
                dbnode: buf.get_u32_le(),  /* database */
                relnode: buf.get_u32_le(), /* relation */
            },
            forknum: buf.get_u32_le() as u8,
        }
    }
}

#[repr(C)]
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct XlSmgrTruncate {
    pub blkno: BlockNumber,
    pub rnode: RelFileNode,
    pub flags: u32,
}

impl XlSmgrTruncate {
    pub fn decode(buf: &mut Bytes) -> XlSmgrTruncate {
        XlSmgrTruncate {
            blkno: buf.get_u32_le(),
            rnode: RelFileNode {
                spcnode: buf.get_u32_le(), /* tablespace */
                dbnode: buf.get_u32_le(),  /* database */
                relnode: buf.get_u32_le(), /* relation */
            },
            flags: buf.get_u32_le(),
        }
    }
}

#[repr(C)]
#[derive(Debug)]
pub struct XlCreateDatabase {
    pub db_id: Oid,
    pub tablespace_id: Oid,
    pub src_db_id: Oid,
    pub src_tablespace_id: Oid,
}

impl XlCreateDatabase {
    pub fn decode(buf: &mut Bytes) -> XlCreateDatabase {
        XlCreateDatabase {
            db_id: buf.get_u32_le(),
            tablespace_id: buf.get_u32_le(),
            src_db_id: buf.get_u32_le(),
            src_tablespace_id: buf.get_u32_le(),
        }
    }
}

#[repr(C)]
#[derive(Debug)]
pub struct XlDropDatabase {
    pub db_id: Oid,
    pub n_tablespaces: Oid, /* number of tablespace IDs */
    pub tablespace_ids: Vec<Oid>,
}

impl XlDropDatabase {
    pub fn decode(buf: &mut Bytes) -> XlDropDatabase {
        let mut rec = XlDropDatabase {
            db_id: buf.get_u32_le(),
            n_tablespaces: buf.get_u32_le(),
            tablespace_ids: Vec::<Oid>::new(),
        };

        for _i in 0..rec.n_tablespaces {
            let id = buf.get_u32_le();
            rec.tablespace_ids.push(id);
        }

        rec
    }
}

///
/// Note: Parsing some fields is missing, because they're not needed.
///
/// This is similar to the xl_xact_parsed_commit and
/// xl_xact_parsed_abort structs in PostgreSQL, but we use the same
/// struct for commits and aborts.
///
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct XlXactParsedRecord<Xid = WalXid> {
    pub xid: Xid,
    pub info: u8,
    pub xact_time: TimestampTz,
    pub xinfo: u32,

    pub db_id: Oid,
    /* MyDatabaseId */
    pub ts_id: Oid,
    /* MyDatabaseTableSpace */
    pub subxacts: Vec<Xid>,

    pub xnodes: Vec<RelFileNode>,
    pub origin_lsn: Lsn,
}

impl XlXactParsedRecord {
    /// Decode a XLOG_XACT_COMMIT/ABORT/COMMIT_PREPARED/ABORT_PREPARED
    /// record. This should agree with the ParseCommitRecord and ParseAbortRecord
    /// functions in PostgreSQL (in src/backend/access/rmgr/xactdesc.c)
    pub fn decode(
        buf: &mut Bytes,
        mut xid: WalXid,
        xl_info: u8,
        version: PgMajorVersion,
    ) -> anyhow::Result<Self> {
        // These variable-length sections may be unaligned. Validate the
        // enclosing length and count before advancing, including on an ABI
        // mismatch, so a corrupt record cannot index outside the main data.
        fn count(buf: &mut Bytes, header: usize, stride: usize) -> anyhow::Result<usize> {
            anyhow::ensure!(buf.remaining() >= header, "short XACT section header");
            let n = usize::try_from(buf.get_i32_le())?;
            buf.advance(header - 4);
            anyhow::ensure!(n <= buf.remaining() / stride, "short XACT section");
            Ok(n)
        }
        let xid_width = dispatch_pgversion!(version, size_of::<pgv::bindings::TransactionId>());
        let info = xl_info & pg_constants::XLOG_XACT_OPMASK;
        anyhow::ensure!(buf.remaining() >= 8, "short XACT timestamp");
        let xact_time = buf.get_i64_le();
        let xinfo = if xl_info & pg_constants::XLOG_XACT_HAS_INFO != 0 {
            let size = dispatch_pgversion!(version, size_of::<pgv::bindings::xl_xact_xinfo>());
            anyhow::ensure!(buf.remaining() >= size, "short XACT xinfo");
            let flags = buf.get_u32_le();
            if size == 8 {
                anyhow::ensure!(
                    buf.get_u32_le() == 0,
                    "unexpected XACT xinfo reserved field"
                );
            }
            flags
        } else {
            0
        };
        let (db_id, ts_id) = if xinfo & pg_constants::XACT_XINFO_HAS_DBINFO != 0 {
            anyhow::ensure!(buf.remaining() >= 8, "short XACT dbinfo");
            (buf.get_u32_le(), buf.get_u32_le())
        } else {
            (0, 0)
        };
        let mut subxacts = Vec::new();
        if xinfo & pg_constants::XACT_XINFO_HAS_SUBXACTS != 0 {
            let header = dispatch_pgversion!(
                version,
                std::mem::offset_of!(pgv::bindings::xl_xact_subxacts, subxacts)
            );
            let n = count(buf, header, xid_width)?;
            subxacts.extend((0..n).map(|_| read_xid(buf, version)));
        }
        let mut xnodes = Vec::new();
        if xinfo & pg_constants::XACT_XINFO_HAS_RELFILENODES != 0 {
            let n = count(buf, 4, 12)?;
            xnodes.extend((0..n).map(|_| RelFileNode {
                spcnode: buf.get_u32_le(),
                dbnode: buf.get_u32_le(),
                relnode: buf.get_u32_le(),
            }));
        }
        if xinfo & crate::v15::bindings::XACT_XINFO_HAS_DROPPED_STATS != 0 {
            let n = count(buf, 4, 12)?;
            buf.advance(n * 12);
        }
        if xinfo & pg_constants::XACT_XINFO_HAS_INVALS != 0 {
            let n = count(buf, 4, 16)?;
            buf.advance(n * 16);
        }
        let prepared = matches!(
            info,
            pg_constants::XLOG_XACT_COMMIT_PREPARED | pg_constants::XLOG_XACT_ABORT_PREPARED
        );
        if xinfo & pg_constants::XACT_XINFO_HAS_TWOPHASE != 0 {
            anyhow::ensure!(buf.remaining() >= xid_width, "short two-phase XID");
            xid = read_xid(buf, version);
            anyhow::ensure!(
                xid >= WalXid::from(pg_constants::FIRST_NORMAL_TRANSACTION_ID),
                "invalid two-phase XID"
            );
            if xinfo & pg_constants::XACT_XINFO_HAS_GID != 0 {
                let len = buf
                    .iter()
                    .position(|&b| b == 0)
                    .ok_or_else(|| anyhow::anyhow!("unterminated prepared GID"))?;
                buf.advance(len + 1);
            }
        } else {
            anyhow::ensure!(!prepared, "missing two-phase XID");
        }
        let origin_lsn = if xinfo & pg_constants::XACT_XINFO_HAS_ORIGIN != 0 {
            anyhow::ensure!(buf.remaining() >= 16, "short XACT origin");
            let lsn = Lsn(buf.get_u64_le());
            buf.advance(8); // origin_timestamp
            lsn
        } else {
            Lsn::INVALID
        };
        anyhow::ensure!(buf.is_empty(), "trailing bytes in XACT record");
        Ok(Self {
            xid,
            info,
            xact_time,
            xinfo,
            db_id,
            ts_id,
            subxacts,
            xnodes,
            origin_lsn,
        })
    }
}

#[repr(C)]
#[derive(Debug)]
pub struct XlClogTruncate {
    pub pageno: WalXid,
    pub oldest_xid: WalXid,
    pub oldest_xid_db: Oid,
}

impl XlClogTruncate {
    pub fn decode(buf: &mut Bytes, pg_version: PgMajorVersion) -> anyhow::Result<Self> {
        let len = if has_wide_xids(pg_version) {
            24
        } else if pg_version >= PgMajorVersion::PG17 {
            16
        } else {
            12
        };
        anyhow::ensure!(buf.remaining() == len, "invalid CLOG truncate length");
        Ok(Self {
            pageno: if pg_version < PgMajorVersion::PG17 {
                WalXid::from(buf.get_u32_le())
            } else {
                WalXid::try_from(buf.get_u64_le())?
            },
            oldest_xid: read_xid(buf, pg_version),
            oldest_xid_db: buf.get_u32_le(),
        })
    }
}

#[repr(C)]
#[derive(Debug)]
pub struct XlLogicalMessage {
    pub db_id: Oid,
    pub transactional: bool,
    pub prefix_size: usize,
    pub message_size: usize,
}

impl XlLogicalMessage {
    pub fn decode(buf: &mut Bytes) -> XlLogicalMessage {
        XlLogicalMessage {
            db_id: buf.get_u32_le(),
            transactional: buf.get_u32_le() != 0, // 4-bytes alignment
            prefix_size: buf.get_u64_le() as usize,
            message_size: buf.get_u64_le() as usize,
        }
    }
}

#[repr(C)]
#[derive(Debug)]
pub struct XlRunningXacts {
    pub xcnt: u32,
    pub subxcnt: u32,
    pub subxid_overflow: bool,
    pub next_xid: WalXid,
    pub oldest_running_xid: WalXid,
    pub latest_completed_xid: WalXid,
    pub xids: Vec<WalXid>,
}

impl XlRunningXacts {
    pub fn decode(buf: &mut Bytes, version: PgMajorVersion) -> anyhow::Result<Self> {
        let wide = has_wide_xids(version);
        anyhow::ensure!(
            buf.remaining() >= if wide { 40 } else { 24 },
            "short RUNNING_XACTS"
        );
        let xcnt = buf.get_u32_le();
        let subxcnt = buf.get_u32_le();
        let subxid_overflow = buf.get_u8() != 0;
        buf.advance(if has_wide_xids(version) { 7 } else { 3 });
        let next_xid = read_xid(buf, version);
        let oldest_running_xid = read_xid(buf, version);
        let latest_completed_xid = read_xid(buf, version);
        let n = xcnt as usize + subxcnt as usize;
        anyhow::ensure!(
            buf.remaining() == n * if wide { 8 } else { 4 },
            "invalid RUNNING_XACTS array"
        );
        let xids = (0..n).map(|_| read_xid(buf, version)).collect();
        Ok(Self {
            xcnt,
            subxcnt,
            subxid_overflow,
            next_xid,
            oldest_running_xid,
            latest_completed_xid,
            xids,
        })
    }
}

pub fn describe_postgres_wal_record(record: &Bytes) -> Result<String, DeserializeError> {
    // TODO: It would be nice to use the PostgreSQL rmgrdesc infrastructure for this.
    // Maybe use the postgres wal redo process, the same used for replaying WAL records?
    // Or could we compile the rmgrdesc routines into the dump_layer_file() binary directly,
    // without worrying about security?
    //
    // But for now, we have a hand-written code for a few common WAL record types here.

    let mut buf = record.clone();

    // 1. Parse XLogRecord struct

    // FIXME: assume little-endian here
    // Standalone layer dumps do not carry a server version. Only select
    // the wide header if its CRC matches. Ingestion always has the version.
    let crc_offset = crate::v17::xlog_utils::XLOG_RECORD_CRC_OFFS;
    let version = if has_wide_xids(PgMajorVersion::PG17)
        && record.len() >= crc_offset + 4
        && crc32c::crc32c_append(
            crc32c::crc32c(&record[crc_offset + 4..]),
            &record[..crc_offset],
        ) == (&record[crc_offset..]).get_u32_le()
    {
        PgMajorVersion::PG17
    } else {
        PgMajorVersion::PG14
    };
    let xlogrec = RecordHeader::decode(&mut buf, version)?;

    let unknown_str: String;

    let result: &str = match xlogrec.xl_rmid {
        pg_constants::RM_HEAP2_ID => {
            let info = xlogrec.xl_info & pg_constants::XLOG_HEAP_OPMASK;
            match info {
                pg_constants::XLOG_HEAP2_MULTI_INSERT => "HEAP2 MULTI_INSERT",
                pg_constants::XLOG_HEAP2_VISIBLE => "HEAP2 VISIBLE",
                _ => {
                    unknown_str = format!("HEAP2 UNKNOWN_0x{info:02x}");
                    &unknown_str
                }
            }
        }
        pg_constants::RM_HEAP_ID => {
            let info = xlogrec.xl_info & pg_constants::XLOG_HEAP_OPMASK;
            match info {
                pg_constants::XLOG_HEAP_INSERT => "HEAP INSERT",
                pg_constants::XLOG_HEAP_DELETE => "HEAP DELETE",
                pg_constants::XLOG_HEAP_UPDATE => "HEAP UPDATE",
                pg_constants::XLOG_HEAP_HOT_UPDATE => "HEAP HOT_UPDATE",
                _ => {
                    unknown_str = format!("HEAP2 UNKNOWN_0x{info:02x}");
                    &unknown_str
                }
            }
        }
        pg_constants::RM_XLOG_ID => {
            let info = xlogrec.xl_info & pg_constants::XLR_RMGR_INFO_MASK;
            match info {
                pg_constants::XLOG_FPI => "XLOG FPI",
                pg_constants::XLOG_FPI_FOR_HINT => "XLOG FPI_FOR_HINT",
                _ => {
                    unknown_str = format!("XLOG UNKNOWN_0x{info:02x}");
                    &unknown_str
                }
            }
        }
        rmid => {
            let info = xlogrec.xl_info & pg_constants::XLR_RMGR_INFO_MASK;

            unknown_str = format!("UNKNOWN_RM_{rmid} INFO_0x{info:02x}");
            &unknown_str
        }
    };

    Ok(String::from(result))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::waldecoder::WalStreamDecoder;
    use crate::{ImportedControlFile, v17 as pg17};

    #[test]
    fn wal_and_control_file_layouts() -> anyhow::Result<()> {
        for &version in PgMajorVersion::ALL {
            dispatch_pgversion!(version, {
                let wide = has_wide_xids(version);
                let header_size = if wide { 32 } else { 24 };
                assert_eq!(pgv::xlog_utils::XLOG_SIZE_OF_XLOG_RECORD, header_size);
                assert_eq!(pgv::xlog_utils::XLOG_RECORD_CRC_OFFS, header_size - 4);

                let mut control = pgv::ControlFileData {
                    pg_control_version: pgv::bindings::PG_CONTROL_VERSION,
                    catalog_version_no: pgv::bindings::CATALOG_VERSION_NO,
                    checkPoint: 128,
                    checkPointCopy: pgv::CheckPoint {
                        redo: 64,
                        ..Default::default()
                    },
                    ..Default::default()
                };
                let decoded = ImportedControlFile::decode(&control.encode())?;
                assert_eq!(decoded.version, version);
                assert_eq!(decoded.checkpoint, Lsn(128));
                assert_eq!(decoded.redo, Lsn(64));
                assert_eq!(decoded.checkpoint_bytes, control.checkPointCopy.encode()?);
                control.pg_control_version ^= 1;
                assert!(ImportedControlFile::decode(&control.encode()).is_err());

                let payload = Bytes::from(vec![0x6a; 9500]);
                let record = pgv::wal_generator::Record {
                    rmid: pg_constants::RM_XACT_ID,
                    info: pg_constants::XLOG_XACT_PREPARE,
                    data: payload.clone(),
                };
                let start = Lsn(0x1000000);
                let (_, stream) =
                    pgv::wal_generator::WalGenerator::new(std::iter::once(record), start)
                        .next()
                        .unwrap();
                let mut decoder = WalStreamDecoder::new(start, version);
                for bytes in stream.chunks(17) {
                    decoder.feed_bytes(bytes);
                }
                let (end, raw) = decoder.poll_decode()?.unwrap();
                assert_eq!(end, start + stream.len() as u64);
                let mut decoded = DecodedWALRecord::default();
                decode_wal_record(raw, &mut decoded, version)?;
                assert_eq!(decoded.main_data_offset, header_size + 5);
                assert_eq!(decoded.record.slice(decoded.main_data_offset..), payload);

                for pos in [0, 40 + header_size - 4] {
                    let mut broken = stream.to_vec();
                    broken[pos] ^= 1;
                    let mut decoder = WalStreamDecoder::new(start, version);
                    decoder.feed_bytes(&broken);
                    assert!(decoder.poll_decode().is_err());
                }
            });
        }
        Ok(())
    }

    #[test]
    fn pg17_control_abi_is_exclusive() {
        let control = pg17::ControlFileData {
            pg_control_version: if cfg!(pg17_csn) { 1700 } else { 17052 },
            catalog_version_no: if cfg!(pg17_csn) { 202406281 } else { 202406284 },
            ..Default::default()
        };
        assert!(ImportedControlFile::decode(&control.encode()).is_err());
    }

    #[test]
    fn reject_truncated_xid_and_block_headers() {
        use crate::pg_constants::*;
        let version = PgMajorVersion::PG17;
        let mut cases = vec![
            vec![XLR_BLOCK_ID_DATA_SHORT],
            vec![XLR_BLOCK_ID_DATA_LONG, 0xff, 0xff, 0xff, 0xff],
            vec![XLR_BLOCK_ID_ORIGIN, 0],
            vec![XLR_BLOCK_ID_TOPLEVEL_XID, 0],
            vec![0, BKPBLOCK_HAS_IMAGE, 0, 0, 0],
            vec![0, 0, 0, 0, 0],
        ];
        if has_wide_xids(version) {
            cases.push(vec![XLR_BLOCK_ID_TOPLEVEL_XID, 1, 0, 0, 0]);
        }
        for body in cases {
            let header = pg17::XLogRecord {
                xl_tot_len: (size_of::<pg17::XLogRecord>() + body.len()) as u32,
                ..Default::default()
            };
            let mut wal = header.encode().unwrap().to_vec();
            wal.extend_from_slice(&body);
            assert!(
                decode_wal_record(wal.into(), &mut DecodedWALRecord::default(), version).is_err()
            );
        }
    }

    #[cfg(pg17_csn)]
    #[test]
    fn wide_xact_records_preserve_epoch_and_alignment() -> anyhow::Result<()> {
        use crate::v17::bindings::xl_xact_prepare;
        use bytes::BufMut;
        use pg_constants::*;
        use std::mem::offset_of;

        let version = PgMajorVersion::PG17;
        let xid = (1u64 << 57) + 5;
        let invalid = pg17::XLogRecord {
            xl_reserved: 1,
            ..Default::default()
        };
        assert!(pg17::XLogRecord::from_slice(&invalid.encode()?).is_err());
        let mut cp = pg17::CheckPoint::default();
        assert!(cp.update_next_xid(xid));
        assert!(cp.nextXid.value > xid);
        assert!(!cp.update_next_xid(42));
        assert!(cp.advance_redo_csn(Lsn(128)));
        assert!(cp.advance_published_csn(Lsn(64))?);
        assert!(!cp.advance_published_csn(Lsn(32))?);
        assert!(cp.advance_published_csn(Lsn(136)).is_err());
        assert!(cp.validate_csn(Lsn(120)).is_err());
        pg17::CheckPoint::decode(&cp.encode()?)?.validate_csn(Lsn(128))?;
        let mut control = pg17::ControlFileData {
            pg_control_version: pg17::bindings::PG_CONTROL_VERSION,
            catalog_version_no: pg17::bindings::CATALOG_VERSION_NO,
            checkPoint: 120,
            checkPointCopy: cp,
            ..Default::default()
        };
        assert!(ImportedControlFile::decode(&control.encode()).is_err());
        control.checkPoint = 128;
        ImportedControlFile::decode(&control.encode())?;

        let mut payload = Vec::new();
        payload.put_i64_le(100);
        payload.put_u32_le(
            XACT_XINFO_HAS_SUBXACTS
                | XACT_XINFO_HAS_TWOPHASE
                | XACT_XINFO_HAS_GID
                | XACT_XINFO_HAS_ORIGIN,
        );
        payload.put_u32_le(0); // xl_xact_xinfo.reserved
        payload.put_u32_le(1);
        payload.put_u32_le(0); // xl_xact_subxacts.reserved
        payload.put_u64_le(xid + 1);
        payload.put_u64_le(xid);
        payload.extend_from_slice(b"gid\0");
        payload.put_u64_le(0xcafe);
        payload.put_i64_le(101);
        for n in 0..payload.len() {
            let mut truncated = Bytes::copy_from_slice(&payload[..n]);
            assert!(
                XlXactParsedRecord::decode(
                    &mut truncated,
                    0,
                    XLOG_XACT_HAS_INFO | XLOG_XACT_COMMIT_PREPARED,
                    version
                )
                .is_err()
            );
        }
        let parsed = XlXactParsedRecord::decode(
            &mut payload.into(),
            0,
            XLOG_XACT_HAS_INFO | XLOG_XACT_COMMIT_PREPARED,
            version,
        )?;
        assert_eq!(parsed.xid, xid);
        assert_eq!(parsed.subxacts, vec![xid + 1]);
        assert_eq!(parsed.origin_lsn, Lsn(0xcafe));

        let mut prepare = vec![0; size_of::<xl_xact_prepare>() + 8];
        (&mut prepare[offset_of!(xl_xact_prepare, xid)..]).put_u64_le(xid);
        (&mut prepare[offset_of!(xl_xact_prepare, nsubxacts)..]).put_u32_le(1);
        (&mut prepare[offset_of!(xl_xact_prepare, gidlen)..]).put_u16_le(4);
        assert!(prepared_max_xid(&prepare, xid).is_err());
        prepare.put_u64_le(xid + 1);
        assert_eq!(prepared_max_xid(&prepare, xid)?, xid + 1);

        let mut mx = Vec::new();
        for v in [99, 907, 2, 0] {
            mx.put_u32_le(v);
        }
        for i in 0..2 {
            mx.put_u64_le(xid + i);
            mx.put_u32_le(4);
            mx.put_u32_le(0);
        }
        let mx = XlMultiXactCreate::decode(&mut mx.into(), version)?;
        assert_eq!(mx.members[1].xid, xid + 1);
        assert_eq!(mx.members[0].status, 4);
        let mut heap = Vec::new();
        heap.put_u64_le(xid);
        heap.put_u16_le(1);
        heap.put_u8(5);
        heap.put_u8(7);
        heap.put_u32_le(0);
        heap.put_u64_le(xid + 1);
        heap.put_u16_le(3);
        let update = v17::XlHeapUpdate::decode(&mut heap.into(), version);
        assert_eq!(
            (update.old_xmax, update.flags, update.new_xmax),
            (xid, 7, xid + 1)
        );
        Ok(())
    }
}

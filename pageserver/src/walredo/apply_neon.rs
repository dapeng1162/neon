use anyhow::Context;
use byteorder::{ByteOrder, LittleEndian};
use bytes::BytesMut;
use pageserver_api::key::Key;
use pageserver_api::reltag::SlruKind;
use postgres_ffi::v14::nonrelfile_utils::{
    mx_offset_to_flags_bitshift, mx_offset_to_flags_offset, mx_offset_to_member_offset,
    transaction_id_set_status,
};
use postgres_ffi::{BLCKSZ, PgMajorVersion, has_wide_xids, pg_constants};
use postgres_ffi_types::forknum::VISIBILITYMAP_FORKNUM;
use tracing::*;
use utils::lsn::Lsn;
use wal_decoder::models::record::NeonWalRecord;

/// Can this request be served by neon redo functions
/// or we need to pass it to wal-redo postgres process?
pub(crate) fn can_apply_in_neon(rec: &NeonWalRecord) -> bool {
    // Currently, we don't have bespoken Rust code to replay any
    // Postgres WAL records. But everything else is handled in neon.
    #[allow(clippy::match_like_matches_macro)]
    match rec {
        NeonWalRecord::Postgres {
            will_init: _,
            rec: _,
        } => false,
        _ => true,
    }
}

fn wide_slru_page(key: Key, expected: SlruKind, version: PgMajorVersion) -> anyhow::Result<u64> {
    let (kind, segno, block) = key.to_slru_block()?;
    let pages = pg_constants::SLRU_PAGES_PER_SEGMENT;
    anyhow::ensure!(
        has_wide_xids(version)
            && kind == expected
            && block < pages
            && kind.valid_segment(true, segno),
        "unexpected wide SLRU key {key} for {version}"
    );
    segno
        .checked_mul(u64::from(pages))
        .and_then(|start| start.checked_add(u64::from(block)))
        .context("SLRU page number overflow")
}

pub(crate) fn apply_in_neon(
    record: &NeonWalRecord,
    lsn: Lsn,
    key: Key,
    page: &mut BytesMut,
    pg_version: PgMajorVersion,
) -> Result<(), anyhow::Error> {
    match record {
        NeonWalRecord::ClogSetCommitted { .. }
        | NeonWalRecord::ClogSetAborted { .. }
        | NeonWalRecord::MultixactMembersCreate { .. }
            if has_wide_xids(pg_version) =>
        {
            anyhow::bail!("legacy XID record on wide PG17 timeline")
        }
        NeonWalRecord::Postgres {
            will_init: _,
            rec: _,
        } => {
            anyhow::bail!("tried to pass postgres wal record to neon WAL redo");
        }
        //
        // Code copied from PostgreSQL `visibilitymap_prepare_truncate` function in `visibilitymap.c`
        //
        NeonWalRecord::TruncateVisibilityMap {
            trunc_byte,
            trunc_offs,
        } => {
            // sanity check that this is modifying the correct relation
            let (rel, _) = key.to_rel_block().context("invalid record")?;
            assert!(
                rel.forknum == VISIBILITYMAP_FORKNUM,
                "TruncateVisibilityMap record on unexpected rel {rel}"
            );
            let map = &mut page[pg_constants::MAXALIGN_SIZE_OF_PAGE_HEADER_DATA..];
            map[*trunc_byte + 1..].fill(0u8);
            /*----
             * Mask out the unwanted bits of the last remaining byte.
             *
             * ((1 << 0) - 1) = 00000000
             * ((1 << 1) - 1) = 00000001
             * ...
             * ((1 << 6) - 1) = 00111111
             * ((1 << 7) - 1) = 01111111
             *----
             */
            map[*trunc_byte] &= (1 << *trunc_offs) - 1;
        }
        NeonWalRecord::ClearVisibilityMapFlags {
            new_heap_blkno,
            old_heap_blkno,
            flags,
        } => {
            // sanity check that this is modifying the correct relation
            let (rel, blknum) = key.to_rel_block().context("invalid record")?;
            assert!(
                rel.forknum == VISIBILITYMAP_FORKNUM,
                "ClearVisibilityMapFlags record on unexpected rel {rel}"
            );
            if let Some(heap_blkno) = *new_heap_blkno {
                // Calculate the VM block and offset that corresponds to the heap block.
                let map_block = pg_constants::HEAPBLK_TO_MAPBLOCK(heap_blkno);
                let map_byte = pg_constants::HEAPBLK_TO_MAPBYTE(heap_blkno);
                let map_offset = pg_constants::HEAPBLK_TO_OFFSET(heap_blkno);

                // Check that we're modifying the correct VM block.
                assert!(map_block == blknum);

                // equivalent to PageGetContents(page)
                let map = &mut page[pg_constants::MAXALIGN_SIZE_OF_PAGE_HEADER_DATA..];

                map[map_byte as usize] &= !(flags << map_offset);
                // The page should never be empty, but we're checking it anyway as a precaution, so that if it is empty for some reason anyway, we don't make matters worse by setting the LSN on it.
                if !postgres_ffi::page_is_new(page) {
                    postgres_ffi::page_set_lsn(page, lsn);
                }
            }

            // Repeat for 'old_heap_blkno', if any
            if let Some(heap_blkno) = *old_heap_blkno {
                let map_block = pg_constants::HEAPBLK_TO_MAPBLOCK(heap_blkno);
                let map_byte = pg_constants::HEAPBLK_TO_MAPBYTE(heap_blkno);
                let map_offset = pg_constants::HEAPBLK_TO_OFFSET(heap_blkno);

                assert!(map_block == blknum);

                let map = &mut page[pg_constants::MAXALIGN_SIZE_OF_PAGE_HEADER_DATA..];

                map[map_byte as usize] &= !(flags << map_offset);
                // The page should never be empty, but we're checking it anyway as a precaution, so that if it is empty for some reason anyway, we don't make matters worse by setting the LSN on it.
                if !postgres_ffi::page_is_new(page) {
                    postgres_ffi::page_set_lsn(page, lsn);
                }
            }
        }
        // Non-relational WAL records are handled here, with custom code that has the
        // same effects as the corresponding Postgres WAL redo function.
        NeonWalRecord::CsnSetCommitted { xids, commit_lsn } => {
            let pageno = wide_slru_page(key, SlruKind::CsnLog, pg_version)?;
            let per_page = postgres_ffi::v17::bindings::CSN_XACTS_PER_PAGE;
            anyhow::ensure!(
                page.len() == usize::from(BLCKSZ),
                "invalid CSNLOG page {key}"
            );
            anyhow::ensure!(
                *commit_lsn == lsn.0 && lsn.is_valid(),
                "invalid CSNLOG commit LSN"
            );
            for &xid in xids {
                anyhow::ensure!(
                    xid / per_page == pageno,
                    "CSNLOG XID {xid} does not match key {key}"
                );
                let off = (xid % per_page) as usize * 8;
                let entry = &mut page[off..off + 8];
                let old = LittleEndian::read_u64(entry);
                anyhow::ensure!(
                    old == 0 || old == *commit_lsn,
                    "conflicting CSNLOG value for XID {xid}"
                );
                LittleEndian::write_u64(entry, *commit_lsn);
            }
        }
        NeonWalRecord::ClogSet64 { xids, timestamp } => {
            let pageno = wide_slru_page(key, SlruKind::Clog, pg_version)?;
            anyhow::ensure!(xids.page() == pageno, "CLOG page does not match key {key}");
            anyhow::ensure!(
                page.len() == usize::from(BLCKSZ) || page.len() == usize::from(BLCKSZ) + 8,
                "invalid CLOG page {key}"
            );
            let status = if timestamp.is_some() {
                pg_constants::TRANSACTION_STATUS_COMMITTED
            } else {
                pg_constants::TRANSACTION_STATUS_ABORTED
            };
            for &offset in xids.offsets() {
                transaction_id_set_status(u32::from(offset), status, page);
            }
            if let Some(timestamp) = timestamp {
                page.truncate(usize::from(BLCKSZ));
                page.extend_from_slice(&timestamp.to_be_bytes());
            }
        }
        NeonWalRecord::ClogSetCommitted { xids, timestamp } => {
            let (slru_kind, segno, blknum) = key.to_slru_block().context("invalid record")?;
            assert_eq!(
                slru_kind,
                SlruKind::Clog,
                "ClogSetCommitted record with unexpected key {key}"
            );
            for &xid in xids {
                let pageno = xid / pg_constants::CLOG_XACTS_PER_PAGE;
                let expected_segno = pageno / pg_constants::SLRU_PAGES_PER_SEGMENT;
                let expected_blknum = pageno % pg_constants::SLRU_PAGES_PER_SEGMENT;

                // Check that we're modifying the correct CLOG block.
                assert!(
                    segno == u64::from(expected_segno),
                    "ClogSetCommitted record for XID {xid} with unexpected key {key}"
                );
                assert!(
                    blknum == expected_blknum,
                    "ClogSetCommitted record for XID {xid} with unexpected key {key}"
                );

                transaction_id_set_status(xid, pg_constants::TRANSACTION_STATUS_COMMITTED, page);
            }

            // Append the timestamp
            if page.len() == BLCKSZ as usize + 8 {
                page.truncate(BLCKSZ as usize);
            }
            if page.len() == BLCKSZ as usize {
                page.extend_from_slice(&timestamp.to_be_bytes());
            } else {
                warn!(
                    "CLOG blk {} in seg {} has invalid size {}",
                    blknum,
                    segno,
                    page.len()
                );
            }
        }
        NeonWalRecord::ClogSetAborted { xids } => {
            let (slru_kind, segno, blknum) = key.to_slru_block().context("invalid record")?;
            assert_eq!(
                slru_kind,
                SlruKind::Clog,
                "ClogSetAborted record with unexpected key {key}"
            );
            for &xid in xids {
                let pageno = xid / pg_constants::CLOG_XACTS_PER_PAGE;
                let expected_segno = pageno / pg_constants::SLRU_PAGES_PER_SEGMENT;
                let expected_blknum = pageno % pg_constants::SLRU_PAGES_PER_SEGMENT;

                // Check that we're modifying the correct CLOG block.
                assert!(
                    segno == u64::from(expected_segno),
                    "ClogSetAborted record for XID {xid} with unexpected key {key}"
                );
                assert!(
                    blknum == expected_blknum,
                    "ClogSetAborted record for XID {xid} with unexpected key {key}"
                );

                transaction_id_set_status(xid, pg_constants::TRANSACTION_STATUS_ABORTED, page);
            }
        }
        NeonWalRecord::MultixactOffsetCreate { mid, moff } => {
            let (slru_kind, segno, blknum) = key.to_slru_block().context("invalid record")?;
            assert_eq!(
                slru_kind,
                SlruKind::MultiXactOffsets,
                "MultixactOffsetCreate record with unexpected key {key}"
            );
            // Compute the block and offset to modify.
            // See RecordNewMultiXact in PostgreSQL sources.
            let pageno = mid / pg_constants::MULTIXACT_OFFSETS_PER_PAGE as u32;
            let entryno = mid % pg_constants::MULTIXACT_OFFSETS_PER_PAGE as u32;
            let offset = (entryno * 4) as usize;

            // Check that we're modifying the correct multixact-offsets block.
            let expected_segno = pageno / pg_constants::SLRU_PAGES_PER_SEGMENT;
            let expected_blknum = pageno % pg_constants::SLRU_PAGES_PER_SEGMENT;
            assert!(
                segno == u64::from(expected_segno),
                "MultiXactOffsetsCreate record for multi-xid {mid} with unexpected key {key}"
            );
            assert!(
                blknum == expected_blknum,
                "MultiXactOffsetsCreate record for multi-xid {mid} with unexpected key {key}"
            );

            LittleEndian::write_u32(&mut page[offset..offset + 4], *moff);
        }
        NeonWalRecord::MultixactMembersCreate64 { moff, members } => {
            use postgres_ffi::v17::nonrelfile_utils as mx;
            let pageno = wide_slru_page(key, SlruKind::MultiXactMembers, pg_version)?;
            anyhow::ensure!(
                page.len() == usize::from(BLCKSZ),
                "invalid 64-bit MultiXact page {key}"
            );
            for (i, member) in members.iter().enumerate() {
                let offset = moff.wrapping_add(u32::try_from(i)?);
                anyhow::ensure!(
                    u64::from(offset / mx::MEMBERS_PER_PAGE) == pageno,
                    "MultiXact offset {offset} does not match key {key}"
                );
                let flags = mx::mx_offset_to_flags_offset(offset);
                let flag_byte = mx::mx_offset_to_flags_bitshift(offset) / 8;
                page[flags + usize::from(flag_byte)] = u8::try_from(member.status)?;
                let start = mx::mx_offset_to_member_offset(offset);
                LittleEndian::write_u64(&mut page[start..start + 8], member.xid);
            }
        }
        NeonWalRecord::MultixactMembersCreate { moff, members } => {
            let (slru_kind, segno, blknum) = key.to_slru_block().context("invalid record")?;
            assert_eq!(
                slru_kind,
                SlruKind::MultiXactMembers,
                "MultixactMembersCreate record with unexpected key {key}"
            );
            for (i, member) in members.iter().enumerate() {
                let offset = moff + i as u32;

                // Compute the block and offset to modify.
                // See RecordNewMultiXact in PostgreSQL sources.
                let pageno = offset / pg_constants::MULTIXACT_MEMBERS_PER_PAGE as u32;
                let memberoff = mx_offset_to_member_offset(offset);
                let flagsoff = mx_offset_to_flags_offset(offset);
                let bshift = mx_offset_to_flags_bitshift(offset);

                // Check that we're modifying the correct multixact-members block.
                let expected_segno = pageno / pg_constants::SLRU_PAGES_PER_SEGMENT;
                let expected_blknum = pageno % pg_constants::SLRU_PAGES_PER_SEGMENT;
                assert!(
                    segno == u64::from(expected_segno),
                    "MultiXactMembersCreate record for offset {moff} with unexpected key {key}"
                );
                assert!(
                    blknum == expected_blknum,
                    "MultiXactMembersCreate record for offset {moff} with unexpected key {key}"
                );

                let mut flagsval = LittleEndian::read_u32(&page[flagsoff..flagsoff + 4]);
                flagsval &= !(((1 << pg_constants::MXACT_MEMBER_BITS_PER_XACT) - 1) << bshift);
                flagsval |= member.status << bshift;
                LittleEndian::write_u32(&mut page[flagsoff..flagsoff + 4], flagsval);
                LittleEndian::write_u32(&mut page[memberoff..memberoff + 4], member.xid);
            }
        }
        NeonWalRecord::AuxFile { .. } => {
            // No-op: this record will never be created in aux v2.
            warn!("AuxFile record should not be created in aux v2");
        }
        #[cfg(feature = "testing")]
        NeonWalRecord::Test {
            append,
            clear,
            will_init,
            only_if,
        } => {
            use bytes::BufMut;
            if *will_init {
                assert!(*clear, "init record must be clear to ensure correctness");
                assert!(
                    page.is_empty(),
                    "init record must be the first entry to ensure correctness"
                );
            }
            if *clear {
                page.clear();
            }
            if let Some(only_if) = only_if {
                if page != only_if.as_bytes() {
                    return Err(anyhow::anyhow!(
                        "the current image does not match the expected image, cannot append"
                    ));
                }
            }
            page.put_slice(append.as_bytes());
        }
    }
    Ok(())
}

#[cfg(test)]
mod wide_tests {
    use super::*;
    use pageserver_api::key::slru_block_to_key;
    use postgres_ffi::walrecord::MultiXactMember;

    #[test]
    fn wide_clog_replay_validates_full_page_number() -> anyhow::Result<()> {
        use postgres_ffi::v14::nonrelfile_utils::transaction_id_get_status;
        use wal_decoder::models::record::ClogPage64;

        let xid = 1_u64 << 55;
        let pageno = xid / u64::from(pg_constants::CLOG_XACTS_PER_PAGE);
        let key = slru_block_to_key(SlruKind::Clog, pageno / 32, 0);
        let first = slru_block_to_key(SlruKind::Clog, 0, 0);
        let timestamp = 0x0102_0304_0506_0708_i64;
        let record = NeonWalRecord::ClogSet64 {
            xids: ClogPage64::from_xids(pageno, &[xid, xid + 32767])?,
            timestamp: Some(timestamp),
        };
        let mut page = BytesMut::zeroed(usize::from(BLCKSZ));
        let lsn = Lsn(128);
        let version = PgMajorVersion::PG17;
        assert!(apply_in_neon(&record, lsn, first, &mut page, version).is_err());
        assert!(apply_in_neon(&record, lsn, key, &mut page, PgMajorVersion::PG16).is_err());
        assert!(page.iter().all(|&byte| byte == 0));
        if !has_wide_xids(version) {
            assert!(apply_in_neon(&record, lsn, key, &mut page, version).is_err());
            return Ok(());
        }
        apply_in_neon(&record, lsn, key, &mut page, version)?;
        apply_in_neon(&record, lsn, key, &mut page, version)?;
        for offset in [0, 32767] {
            assert_eq!(
                transaction_id_get_status(offset, &page),
                pg_constants::TRANSACTION_STATUS_COMMITTED
            );
        }
        assert_eq!(&page[8192..], &[1, 2, 3, 4, 5, 6, 7, 8]);
        Ok(())
    }

    #[test]
    fn csn_replay_is_idempotent_and_page_local() -> anyhow::Result<()> {
        let xid = (1_u64 << 55) + 1023;
        let lsn = Lsn(0xabc0);
        let key = slru_block_to_key(SlruKind::CsnLog, xid / 32768, 0);
        let rec = NeonWalRecord::CsnSetCommitted {
            xids: vec![xid],
            commit_lsn: lsn.0,
        };
        let mut page = BytesMut::zeroed(usize::from(BLCKSZ));
        for version in [
            PgMajorVersion::PG14,
            PgMajorVersion::PG15,
            PgMajorVersion::PG16,
            PgMajorVersion::PG17,
        ] {
            if !has_wide_xids(version) {
                assert!(apply_in_neon(&rec, lsn, key, &mut page, version).is_err());
            }
        }
        if !has_wide_xids(PgMajorVersion::PG17) {
            return Ok(());
        }
        let overflow = slru_block_to_key(SlruKind::CsnLog, SlruKind::MAX_SEGNO, 0);
        assert!(apply_in_neon(&rec, lsn, overflow, &mut page, PgMajorVersion::PG17).is_err());
        apply_in_neon(&rec, lsn, key, &mut page, PgMajorVersion::PG17)?;
        apply_in_neon(&rec, lsn, key, &mut page, PgMajorVersion::PG17)?;
        assert_eq!(LittleEndian::read_u64(&page[8184..]), lsn.0);
        assert!(page[..8184].iter().all(|byte| *byte == 0));
        let wrong = slru_block_to_key(SlruKind::CsnLog, xid / 32768, 1);
        assert!(apply_in_neon(&rec, lsn, wrong, &mut page, PgMajorVersion::PG17).is_err());
        let conflict = NeonWalRecord::CsnSetCommitted {
            xids: vec![xid],
            commit_lsn: 0xabc8,
        };
        assert!(
            apply_in_neon(&conflict, Lsn(0xabc8), key, &mut page, PgMajorVersion::PG17).is_err()
        );
        Ok(())
    }

    #[test]
    fn wide_multixact_packed_member_boundary() -> anyhow::Result<()> {
        if !postgres_ffi::has_wide_xids(postgres_ffi::PgMajorVersion::PG17) {
            return Ok(());
        }
        let xid = (1_u64 << 55) + 9;
        for (offset, block, flag, start) in [(907, 0, 8139, 8164), (908, 1, 0, 4)] {
            let key = slru_block_to_key(SlruKind::MultiXactMembers, 0, block);
            let rec = NeonWalRecord::MultixactMembersCreate64 {
                moff: offset,
                members: vec![MultiXactMember { xid, status: 5 }],
            };
            let mut image = BytesMut::zeroed(usize::from(BLCKSZ));
            apply_in_neon(&rec, Lsn(128), key, &mut image, PgMajorVersion::PG17)?;
            assert_eq!(image[flag], 5);
            assert_eq!(LittleEndian::read_u64(&image[start..]), xid);
        }
        Ok(())
    }
}

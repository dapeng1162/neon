//! Exercise the entire decode -> interpreted WAL -> layer -> branch path
//! without a running compute. All generated records have real WAL CRCs.

use anyhow::Result;
use bytes::BufMut;
use futures::StreamExt;
use pageserver_api::models::CsnResolveRequest;
use postgres_ffi::pg_constants::*;
use postgres_ffi::v17::{self as pg, bindings::*, wal_generator::Record};
use postgres_ffi::waldecoder::WalStreamDecoder;
use tokio::io::AsyncReadExt;
use utils::postgres_client::InterpretedFormat;
use wal_decoder::wire_format::{FromWireFormat, ToWireFormat};

use super::*;
use crate::tenant::harness::{NEW_TIMELINE_ID, TIMELINE_ID, TenantHarness};

/// Deliberately cross both a CSNLOG segment and a CLOG page, using
/// segment numbers which need more than 32 bits in both directories.
const XID: u64 = (1_u64 << 54) + 32767;
const VERSION: PgMajorVersion = PgMajorVersion::PG17;

#[test]
fn multixact_offset_cutoff_uses_previous_id() {
    let may_drop = WalIngest::may_drop_mx_offset_segment;
    assert!(!may_drop(0, 65536));
    assert!(may_drop(0, 65537));
    assert!(!may_drop(1, 65537));
    assert!(!may_drop(65535, 1));
    assert!(may_drop(65535, 2));
    assert!(!may_drop(0, 2));
    assert!(!may_drop(32768, 2)); // halfway around the 32-bit space
    assert!(!may_drop(65536, 2));
    assert!(!may_drop(65535, 0));
}

#[tokio::test]
async fn wide_multixact_truncate_wraparound() -> Result<()> {
    if !has_wide_xids(VERSION) {
        return Ok(());
    }
    let harness = TenantHarness::create("csn_multi_cut").await?;
    let (tenant, ctx) = harness.load().await;
    let tline = tenant
        .create_test_timeline(TIMELINE_ID, Lsn(8), VERSION, &ctx)
        .await?;
    let start = Lsn(0x1000);
    let mut m = tline.begin_modification(start);
    m.put_checkpoint(pg::ZERO_CHECKPOINT.clone())?;
    m.commit(&ctx).await?;
    let mut wal = WalIngest::new(&tline, start, &ctx).await?;
    let member_last = u32::MAX / pg::nonrelfile_utils::MEMBERS_PER_PAGE / 32;
    assert_eq!(member_last, 147816);
    for (op, last) in [
        (XLOG_MULTIXACT_ZERO_OFF_PAGE, 65535),
        (XLOG_MULTIXACT_ZERO_MEM_PAGE, member_last),
    ] {
        for segment in [last, 0, 1] {
            let data = u64::from(segment * 32).to_le_bytes().to_vec();
            ingest(&tline, &mut wal, &ctx, RM_MULTIXACT_ID, op, 0, data).await?;
        }
    }
    let before = tline.get_last_record_lsn();
    let mut truncate = Vec::new();
    for value in [1, u32::MAX - 128, 2, u32::MAX - 128, 1] {
        truncate.put_u32_le(value);
    }
    let after = ingest(
        &tline,
        &mut wal,
        &ctx,
        RM_MULTIXACT_ID,
        XLOG_MULTIXACT_TRUNCATE_ID,
        0,
        truncate,
    )
    .await?;
    for (kind, last) in [
        (SlruKind::MultiXactOffsets, 65535),
        (SlruKind::MultiXactMembers, u64::from(member_last)),
    ] {
        assert!(
            tline
                .get_slru_segment_exists(kind, last, Version::at(before), &ctx)
                .await?
        );
        assert!(
            !tline
                .get_slru_segment_exists(kind, last, Version::at(after), &ctx)
                .await?
        );
        for segment in [0, 1] {
            assert!(
                tline
                    .get_slru_segment_exists(kind, segment, Version::at(after), &ctx)
                    .await?
            );
        }
    }
    Ok(())
}

async fn ingest(
    timeline: &Timeline,
    wal: &mut WalIngest,
    ctx: &RequestContext,
    rmid: u8,
    info: u8,
    xid: u64,
    data: Vec<u8>,
) -> Result<Lsn> {
    let mut modification = timeline.begin_modification(timeline.get_last_record_lsn());
    let end = ingest_pending(&mut modification, wal, ctx, rmid, info, xid, data).await?;
    modification.commit(ctx).await?;
    Ok(end)
}

async fn ingest_pending(
    modification: &mut DatadirModification<'_>,
    wal: &mut WalIngest,
    ctx: &RequestContext,
    rmid: u8,
    info: u8,
    xid: u64,
    data: Vec<u8>,
) -> Result<Lsn> {
    let timeline = modification.tline;
    let start = modification.get_lsn();
    let mut decoder = WalStreamDecoder::new(start, VERSION);
    let raw = Record {
        rmid,
        info,
        data: data.into(),
    }
    .encode_with_xid(start, WalXid::try_from(xid)?);
    decoder.feed_bytes(&raw);
    let (end, record) = decoder.poll_decode()?.unwrap();
    let shard = timeline.get_shard_identity();
    let mut rec = InterpretedWalRecord::from_bytes_filtered(record, &[*shard], end, VERSION)?
        .remove(shard)
        .unwrap();
    for format in [InterpretedFormat::Protobuf, InterpretedFormat::Bincode] {
        let batch = InterpretedWalRecords {
            records: vec![rec],
            next_record_lsn: end,
            raw_wal_start_lsn: Some(start),
        };
        let wire = batch.to_wire(format, None, VERSION).await?;
        rec = InterpretedWalRecords::from_wire(&wire, format, None, VERSION)
            .await?
            .records
            .pop()
            .unwrap();
        assert_eq!(wal_xid_value(rec.xid), xid);
    }
    let span = tracing::info_span!(parent: None, "test",
        tenant_id=%timeline.tenant_shard_id.tenant_id,
        shard_id=%timeline.tenant_shard_id.shard_slug(),
        timeline_id=%timeline.timeline_id);
    wal.ingest_record(rec, modification, ctx)
        .instrument(span)
        .await?;
    Ok(end)
}

fn prepare_with_subtransaction() -> Vec<u8> {
    let mut prepare = vec![0; size_of::<xl_xact_prepare>() + 8];
    (&mut prepare[std::mem::offset_of!(xl_xact_prepare, xid)..]).put_u64_le(XID);
    (&mut prepare[std::mem::offset_of!(xl_xact_prepare, nsubxacts)..]).put_u32_le(1);
    (&mut prepare[std::mem::offset_of!(xl_xact_prepare, gidlen)..]).put_u16_le(4);
    prepare.put_u64_le(XID + 1);
    prepare
}

fn clog_truncate(xid: u64, db: u32) -> Vec<u8> {
    let mut rec = Vec::new();
    rec.put_u64_le(xid / u64::from(CLOG_XACTS_PER_PAGE));
    rec.put_u64_le(xid);
    rec.put_u32_le(db);
    rec.put_u32_le(0);
    rec
}

#[tokio::test]
async fn wide_checkpoint_oldest_xid_database() -> Result<()> {
    if !has_wide_xids(VERSION) {
        return Ok(());
    }
    let harness = TenantHarness::create("csn_checkpoint_oldest_db").await?;
    let (tenant, ctx) = harness.load().await;
    let tline = tenant
        .create_test_timeline(TIMELINE_ID, Lsn(8), VERSION, &ctx)
        .await?;
    let start = Lsn(0x1000);
    let stale = XID - (1 << 32);
    let mut cp = pg::CheckPoint::decode(&pg::ZERO_CHECKPOINT)?;
    cp.nextXid.value = XID + 3;
    cp.oldestXid = WalXid::try_from(stale)?;
    cp.oldestXidDB = 1;
    let mut m = tline.begin_modification(start);
    m.put_checkpoint(cp.encode()?)?;
    m.commit(&ctx).await?;
    let mut wal = WalIngest::new(&tline, start, &ctx).await?;
    ingest(
        &tline,
        &mut wal,
        &ctx,
        RM_CLOG_ID,
        CLOG_TRUNCATE,
        0,
        clog_truncate(XID, 2),
    )
    .await?;

    // The stale checkpoint and the truncation have identical low 32 bits.
    // At an equal full XID a different database can hold the minimum.
    for (info, oldest, db, expected) in [
        (XLOG_CHECKPOINT_ONLINE, stale, 1, (XID, 2)),
        (XLOG_CHECKPOINT_SHUTDOWN, stale, 1, (XID, 2)),
        (XLOG_CHECKPOINT_ONLINE, XID, 3, (XID, 3)),
        (XLOG_CHECKPOINT_SHUTDOWN, XID, 4, (XID, 4)),
        (XLOG_CHECKPOINT_ONLINE, XID + 1, 5, (XID + 1, 5)),
        (XLOG_CHECKPOINT_SHUTDOWN, XID + 2, 6, (XID + 2, 6)),
    ] {
        cp.oldestXid = WalXid::try_from(oldest)?;
        cp.oldestXidDB = db;
        let payload = cp.encode()?.to_vec();
        let end = ingest(&tline, &mut wal, &ctx, RM_XLOG_ID, info, 0, payload).await?;
        let stored = pg::CheckPoint::decode(&tline.get_checkpoint(end, &ctx).await?)?;
        assert_eq!(
            (wal_xid_value(stored.oldestXid), stored.oldestXidDB),
            expected
        );
    }
    Ok(())
}

#[tokio::test]
async fn shutdown_observes_uncommitted_wal_batch() -> Result<()> {
    if !has_wide_xids(VERSION) {
        return Ok(());
    }
    let harness = TenantHarness::create("csn_prepare_shutdown").await?;
    let (tenant, ctx) = harness.load().await;
    let tline = tenant
        .create_test_timeline(TIMELINE_ID, Lsn(8), VERSION, &ctx)
        .await?;
    let start = Lsn(0x1000);
    let mut m = tline.begin_modification(start);
    m.put_checkpoint(pg::ZERO_CHECKPOINT.clone())?;
    m.commit(&ctx).await?;
    let mut wal = WalIngest::new(&tline, start, &ctx).await?;
    let mut batch = tline.begin_modification(start);
    ingest_pending(
        &mut batch,
        &mut wal,
        &ctx,
        RM_XACT_ID,
        XLOG_XACT_PREPARE,
        XID,
        prepare_with_subtransaction(),
    )
    .await?;
    let mut cp = pg::CheckPoint::decode(&pg::ZERO_CHECKPOINT)?;
    cp.nextXid.value = XID + 2;
    let shutdown = ingest_pending(
        &mut batch,
        &mut wal,
        &ctx,
        RM_XLOG_ID,
        XLOG_CHECKPOINT_SHUTDOWN,
        0,
        cp.encode()?.to_vec(),
    )
    .await?;
    assert_eq!(tline.get_last_record_lsn(), start);
    batch.commit(&ctx).await?;
    let restored = pg::CheckPoint::decode(&tline.get_checkpoint(shutdown, &ctx).await?)?;
    assert_eq!(wal_xid_value(restored.oldestActiveXid), XID);
    assert!(restored.nextXid.value > XID);
    Ok(())
}

#[tokio::test]
async fn wal_tar_stops_at_manifest_end() -> Result<()> {
    use crate::import_datadir::import_wal_from_tar;
    use pg::wal_generator::WalGenerator;
    use postgres_ffi::{WAL_SEGMENT_SIZE, XLogFileName};

    let harness = TenantHarness::create("wal_tar_end").await?;
    let (tenant, ctx) = harness.load().await;
    let plain = Lsn(0x1000);
    for (start, append_commit, adjustment) in [
        (plain, false, 0),
        (plain, true, 0),
        (plain, true, 8),
        (Lsn(WAL_SEGMENT_SIZE as u64 - 16), true, 0),
    ] {
        let timeline = tenant
            .create_test_timeline(utils::id::TimelineId::generate(), Lsn(8), VERSION, &ctx)
            .await?;
        let mut initial = timeline.begin_modification(start);
        initial.put_checkpoint(pg::ZERO_CHECKPOINT.clone())?;
        initial.commit(&ctx).await?;
        let record = Record {
            rmid: RM_XLOG_ID,
            info: XLOG_NEXTOID,
            data: 4242u32.to_le_bytes().to_vec().into(),
        };
        let mut generator = WalGenerator::new(std::iter::once(record), start);
        let (_, first) = generator.next().unwrap();
        let end = generator.lsn;
        let mut data = vec![0u8; start.segment_offset(WAL_SEGMENT_SIZE)];
        data.extend_from_slice(&first);
        if append_commit {
            let commit = Record {
                rmid: RM_XACT_ID,
                info: XLOG_XACT_COMMIT,
                data: 100i64.to_le_bytes().to_vec().into(),
            };
            data.extend_from_slice(&commit.encode_with_xid(start, 100));
            data.resize(data.len().next_multiple_of(8), 0);
        }
        let mut archive = tokio_tar::Builder::new(Vec::new());
        for (index, bytes) in data.chunks(WAL_SEGMENT_SIZE).enumerate() {
            let mut header = tokio_tar::Header::new_gnu();
            header.set_size(bytes.len() as u64);
            header.set_path(XLogFileName(1, index as u64, WAL_SEGMENT_SIZE))?;
            header.set_cksum();
            archive.append(&header, bytes).await?;
        }
        let archive = archive.into_inner().await?;
        let span = tracing::info_span!(parent: None, "test",
            tenant_id=%timeline.tenant_shard_id.tenant_id,
            shard_id=%timeline.tenant_shard_id.shard_slug(),
            timeline_id=%timeline.timeline_id);
        import_wal_from_tar(&timeline, &mut &archive[..], start, start, &ctx)
            .instrument(span.clone())
            .await?;
        assert_eq!(timeline.get_last_record_lsn(), start);
        let result = import_wal_from_tar(
            &timeline,
            &mut &archive[..],
            start,
            Lsn(end.0 - adjustment),
            &ctx,
        )
        .instrument(span)
        .await;
        if adjustment > 0 {
            assert!(result.unwrap_err().to_string().contains("inside record"));
            assert_eq!(timeline.get_last_record_lsn(), start);
        } else {
            result?;
            assert_eq!(timeline.get_last_record_lsn(), end);
            let cp = pg::CheckPoint::decode(&timeline.get_checkpoint(end, &ctx).await?)?;
            assert_eq!(cp.nextOid, 4242);
            assert_eq!(cp.redo_csn(), Lsn::INVALID);
        }
    }
    Ok(())
}

#[tokio::test]
async fn backup_preloads_only_writable_wide_slru_segments() -> Result<()> {
    use std::collections::BTreeSet;
    let mut harness = TenantHarness::create("slru_lazy_boundary").await?;
    harness.tenant_conf.lazy_slru_download = Some(true);
    let (tenant, ctx) = harness.load().await;
    let tline = tenant
        .create_test_timeline(TIMELINE_ID, Lsn(8), VERSION, &ctx)
        .await?;
    let wide = has_wide_xids(VERSION);
    let active = if wide { XID } else { 1234 };
    let mut seed = tline.begin_modification(Lsn(0x1000));
    seed.put_control_file(
        pg::ControlFileData {
            pg_control_version: PG_CONTROL_VERSION,
            catalog_version_no: CATALOG_VERSION_NO,
            ..Default::default()
        }
        .encode(),
    )?;
    let mut all = BTreeSet::new();
    let mut writable = BTreeSet::new();
    let mut last = BTreeSet::new();
    for (kind, current) in [
        (SlruKind::Clog, active / u64::from(CLOG_XACTS_PER_PAGE) / 32),
        (SlruKind::CsnLog, active / CSN_XACTS_PER_PAGE / 32),
        (SlruKind::MultiXactMembers, 1),
        (SlruKind::MultiXactOffsets, 1),
    ] {
        if kind == SlruKind::CsnLog && !wide {
            continue;
        }
        let monotonic = matches!(kind, SlruKind::Clog | SlruKind::CsnLog);
        let width = if wide && monotonic { 15 } else { 4 };
        for segment in current.saturating_sub(1)..=current + 1 {
            seed.put_slru_segment_creation(kind, segment, 1, &ctx)
                .await?;
            seed.put_slru_page_image_zero(kind, segment, 0)?;
            let name = format!("{kind}/{segment:0width$X}");
            all.insert(name.clone());
            if wide && (!monotonic || segment >= current) {
                writable.insert(name.clone());
            }
            if wide && (!monotonic || segment == current + 1) {
                last.insert(name);
            }
        }
    }
    seed.commit(&ctx).await?;
    let deferred = BTreeSet::new();
    let next = active + 4_194_304;
    for (oldest, full, expected) in [
        (active, false, &writable),
        (next, false, &last),
        (0, false, if wide { &all } else { &deferred }),
        (next + 1, false, if wide { &all } else { &deferred }),
        (active, true, &all),
    ] {
        let at = tline.get_last_record_lsn() + 8;
        let mut cp = pg::CheckPoint::decode(&pg::ZERO_CHECKPOINT)?;
        cp.oldestActiveXid = WalXid::try_from(oldest)?;
        cp.nextXid.value = next;
        let mut m = tline.begin_modification(at);
        m.put_checkpoint(cp.encode()?)?;
        m.commit(&ctx).await?;
        let mut backup = Vec::new();
        crate::basebackup::send_basebackup_tarball(
            &mut backup,
            &tline,
            Some(at),
            None,
            full,
            false,
            None,
            &ctx,
        )
        .await?;
        let mut entries = tokio_tar::Archive::new(&backup[..]).entries()?;
        let mut found = BTreeSet::new();
        while let Some(file) = entries.next().await {
            let file = file?;
            let path = file.path()?.to_string_lossy().into_owned();
            if all.contains(&path) {
                found.insert(path);
            }
        }
        assert_eq!(&found, expected, "oldest={oldest} full={full}");
    }
    Ok(())
}

#[tokio::test]
async fn csn_lease_boundary_and_expiry() -> Result<()> {
    if !has_wide_xids(VERSION) {
        return Ok(());
    }
    let mut harness = TenantHarness::create("csn_lease").await?;
    harness.tenant_conf.lsn_lease_length = Some(std::time::Duration::from_secs(60));
    let (tenant, ctx) = harness.load().await;
    let tline = tenant
        .create_test_timeline(TIMELINE_ID, Lsn(8), VERSION, &ctx)
        .await?;
    let boundary = Lsn(0x2000);
    let mut m = tline.begin_modification(Lsn(0x3000));
    m.put_checkpoint(pg::ZERO_CHECKPOINT.clone())?;
    m.commit(&ctx).await?;
    for invalid in [Lsn::INVALID, Lsn(0x2001), Lsn(0x3008), Lsn::MAX] {
        assert!(tline.init_csn_lease(invalid, false).is_err());
    }
    let lease = tline.init_csn_lease(boundary, false)?;
    {
        let mut gc = tline.gc_info.write().unwrap();
        assert_eq!(gc.leases.keys().copied().collect::<Vec<_>>(), [boundary]);
        assert_eq!(gc.oldest_csn_lease(), Some(boundary));
        gc.cutoffs.time = Some(Lsn(0x2800));
    }
    // A retained exact version can be renewed. A new request behind PITR,
    // or even a matching stale entry left over from the last GC, cannot.
    assert!(tline.init_csn_lease(boundary, false)?.valid_until >= lease.valid_until);
    assert!(tline.init_csn_lease(Lsn(0x2008), false).is_err());
    {
        let mut gc = tline.gc_info.write().unwrap();
        let entry = gc.leases.get_mut(&boundary).unwrap();
        entry.lease.valid_until = std::time::UNIX_EPOCH;
        entry.csn_valid_until = Some(std::time::UNIX_EPOCH);
        assert_eq!(gc.oldest_csn_lease(), None);
    }
    assert!(tline.init_csn_lease(boundary, false).is_err());
    assert!(tline.init_csn_lease(boundary, true).is_err());
    Ok(())
}

#[tokio::test]
async fn csn_lease_shared_lsn_independent_expiry() -> Result<()> {
    if !has_wide_xids(VERSION) {
        return Ok(());
    }
    let length = std::time::Duration::from_secs(60);
    let mut harness = TenantHarness::create("csn_shared_lease").await?;
    harness.tenant_conf.lsn_lease_length = Some(length);
    let (tenant, ctx) = harness.load().await;
    let tline = tenant
        .create_test_timeline(TIMELINE_ID, Lsn(8), VERSION, &ctx)
        .await?;
    let mut m = tline.begin_modification(Lsn(0x3000));
    m.put_checkpoint(pg::ZERO_CHECKPOINT.clone())?;
    m.commit(&ctx).await?;

    let exact_first = Lsn(0x1000);
    let ordinary_first = Lsn(0x1800);
    let original = tline.init_csn_lease(exact_first, false)?;
    {
        let mut gc = tline.gc_info.write().unwrap();
        gc.cutoffs.space = Lsn(0x2800);
        gc.cutoffs.time = Some(Lsn(0x2800));
    }

    // An ordinary renewal after attach must leave room for an exact
    // renewal, without admitting a new snapshot behind the planned cutoff.
    assert!(tline.is_gc_blocked_by_lsn_lease_deadline());
    let ordinary = tline.renew_lsn_lease(ordinary_first, length * 2, &ctx)?;
    assert!(tline.init_csn_lease(ordinary_first, false).is_err());
    let exact = tline.init_csn_lease(ordinary_first, true)?;
    assert!(exact.valid_until < ordinary.valid_until);

    // The reverse order must extend layer retention only. Simulate the
    // shorter CSN deadline passing without sleeping or changing the clock.
    let extended = tline.renew_lsn_lease(exact_first, length * 2, &ctx)?;
    {
        let mut gc = tline.gc_info.write().unwrap();
        assert_eq!(gc.oldest_csn_lease(), Some(exact_first));
        assert_eq!(
            gc.leases[&ordinary_first].lease.valid_until,
            ordinary.valid_until
        );
        assert_eq!(
            gc.leases[&ordinary_first].csn_valid_until,
            Some(exact.valid_until)
        );
        let entry = gc.leases.get_mut(&exact_first).unwrap();
        assert_eq!(entry.lease.valid_until, extended.valid_until);
        assert_eq!(entry.csn_valid_until, Some(original.valid_until));
        entry.csn_valid_until = Some(std::time::UNIX_EPOCH);
        assert_eq!(gc.oldest_csn_lease(), Some(ordinary_first));
    }
    let renewed = tline.renew_lsn_lease(exact_first, length * 3, &ctx)?;
    assert!(renewed.valid_until > extended.valid_until);
    assert!(tline.init_csn_lease(exact_first, true).is_err());
    assert!(tline.init_csn_lease(exact_first, false).is_err());
    assert_eq!(
        tline.gc_info.read().unwrap().oldest_csn_lease(),
        Some(ordinary_first)
    );
    Ok(())
}

#[tokio::test]
async fn wide_commit_publish_branch_and_truncate() -> Result<()> {
    if !has_wide_xids(VERSION) {
        return Ok(());
    }

    let mut harness = TenantHarness::create("csn_branch").await?;
    harness.tenant_conf.lsn_lease_length = Some(std::time::Duration::from_secs(60));
    harness.tenant_conf.lazy_slru_download = Some(true);
    let (tenant, ctx) = harness.load().await;
    let tline = tenant
        .create_test_timeline(TIMELINE_ID, Lsn(8), VERSION, &ctx)
        .await?;
    let control = pg::ControlFileData {
        pg_control_version: PG_CONTROL_VERSION,
        catalog_version_no: CATALOG_VERSION_NO,
        ..Default::default()
    };
    let start = Lsn(0x1000);
    let mut m = tline.begin_modification(start);
    m.put_control_file(control.encode())?;
    m.put_checkpoint(pg::ZERO_CHECKPOINT.clone())?;
    m.commit(&ctx).await?;
    let mut wal = WalIngest::new(&tline, start, &ctx).await?;
    macro_rules! emit {
        ($rmid:expr, $info:expr, $xid:expr, $data:expr) => {
            ingest(&tline, &mut wal, &ctx, $rmid, $info, $xid, $data).await?
        };
    }

    let clog = XID / u64::from(CLOG_XACTS_PER_PAGE);
    let csn = XID / CSN_XACTS_PER_PAGE;
    let csn_seg = csn / 32;
    for (op, page) in [
        (CLOG_ZEROPAGE, clog),
        (CLOG_ZEROPAGE, clog + 1),
        (CLOG_CSN_ZERO, csn),
        (CLOG_CSN_ZERO, csn + 1),
    ] {
        emit!(RM_CLOG_ID, op, 0, page.to_le_bytes().to_vec());
    }

    // The preparation is present on disk before COMMIT PREPARED, including
    // when a subtransaction has never appeared in an earlier WAL record.
    let prepare = prepare_with_subtransaction();
    let prepared = emit!(RM_XACT_ID, XLOG_XACT_PREPARE, XID, prepare.clone());
    assert!(
        tline
            .list_twophase_files(Version::at(prepared), &ctx)
            .await?
            .contains(&XID)
    );

    let mut commit = Vec::new();
    commit.put_i64_le(100);
    commit.put_u32_le(XACT_XINFO_HAS_SUBXACTS | XACT_XINFO_HAS_TWOPHASE);
    commit.put_u32_le(0);
    commit.put_u32_le(1);
    commit.put_u32_le(0);
    commit.put_u64_le(XID + 1);
    commit.put_u64_le(XID);
    let committed = emit!(
        RM_XACT_ID,
        XLOG_XACT_COMMIT_PREPARED | XLOG_XACT_HAS_INFO,
        0,
        commit
    );
    assert!(
        tline
            .list_twophase_files(Version::at(committed), &ctx)
            .await?
            .is_empty()
    );
    let cp = pg::CheckPoint::decode(&tline.get_checkpoint(committed, &ctx).await?)?;
    assert_eq!(cp.redo_csn(), committed);
    assert_eq!(cp.published_csn(), Lsn::INVALID);
    assert!(cp.nextXid.value > XID + 1);

    let resolve = |upper, xids| tline.resolve_csn(CsnResolveRequest { upper, xids }, &ctx);
    assert!(resolve(committed, vec![]).await.is_err());

    let published = emit!(
        RM_CLOG_ID,
        CLOG_CSN_PUBLISH,
        0,
        committed.0.to_le_bytes().to_vec()
    );
    let cp = pg::CheckPoint::decode(&tline.get_checkpoint(published, &ctx).await?)?;
    assert_eq!(cp.published_csn(), committed);

    let snapshot = resolve(published, vec![]).await?;
    assert_eq!(snapshot.csn, committed);
    assert_eq!(snapshot.published_csn, committed);
    assert!(snapshot.csns.is_empty());
    assert!(resolve(prepared, vec![]).await.is_err());
    assert!(resolve(published, vec![XID]).await.is_err());
    let batch = resolve(committed, vec![XID + 1, 0, XID, XID + 1, XID + 2, u64::MAX]).await?;
    assert_eq!(
        batch.csns,
        [
            Some(committed),
            None,
            Some(committed),
            Some(committed),
            None,
            None
        ]
    );

    // A well-formed checkpoint (or announcement) cannot manufacture an
    // unobserved COMMIT between the most recent COMMIT and its publication.
    let mut future = cp;
    assert!(future.advance_redo_csn(published));
    for (rmid, info, payload) in [
        (
            RM_XLOG_ID,
            XLOG_CHECKPOINT_ONLINE,
            future.encode()?.to_vec(),
        ),
        (
            RM_CLOG_ID,
            CLOG_CSN_PUBLISH,
            published.0.to_le_bytes().to_vec(),
        ),
        (RM_CLOG_ID, CLOG_CSN_ZERO, u64::MAX.to_le_bytes().to_vec()),
    ] {
        assert!(
            ingest(&tline, &mut wal, &ctx, rmid, info, 0, payload)
                .await
                .is_err()
        );
        assert_eq!(tline.get_last_record_lsn(), published);
    }

    let aborted = emit!(
        RM_XACT_ID,
        XLOG_XACT_ABORT,
        XID + 2,
        200_i64.to_le_bytes().to_vec()
    );
    tline.freeze_and_flush().await?;
    let branch = tenant
        .branch_timeline_test_with_layers(
            &tline,
            NEW_TIMELINE_ID,
            Some(aborted),
            &ctx,
            vec![],
            vec![],
            aborted,
        )
        .await?;
    let parent = branch
        .get_slru_segment(SlruKind::CsnLog, csn_seg, aborted, &ctx)
        .await?;
    let child = branch
        .get_slru_segment(SlruKind::CsnLog, csn_seg + 1, aborted, &ctx)
        .await?;
    assert_eq!(&parent[parent.len() - 8..], committed.0.to_le_bytes());
    assert_eq!(&child[..8], committed.0.to_le_bytes());
    assert_eq!(&child[8..16], &[0; 8]);
    let statuses = branch
        .get_slru_segment(SlruKind::Clog, clog / 32, aborted, &ctx)
        .await?;
    assert_eq!(statuses[8191] >> 6, TRANSACTION_STATUS_COMMITTED);
    assert_eq!(
        statuses[8192] & 15,
        TRANSACTION_STATUS_COMMITTED | TRANSACTION_STATUS_ABORTED << 2
    );

    // Backup from the historical PREPARE cut contains a single valid file CRC
    // and long SLRU filenames. No future commit may appear at this cut.
    let mut bytes = Vec::new();
    crate::basebackup::send_basebackup_tarball(
        &mut bytes,
        &tline,
        Some(prepared),
        None,
        true,
        false,
        None,
        &ctx,
    )
    .await?;
    let mut entries = tokio_tar::Archive::new(&bytes[..]).entries()?;
    let mut seen = 0;
    while let Some(file) = entries.next().await {
        let mut file = file?;
        let name = file.path()?.to_string_lossy().into_owned();
        if name == format!("pg_twophase/{XID:016X}") {
            let mut image = Vec::new();
            file.read_to_end(&mut image).await?;
            let (xid, raw) = crate::import_datadir::decode_twophase_file(
                name.strip_prefix("pg_twophase/").unwrap(),
                image.into(),
                VERSION,
            )?;
            assert_eq!(xid, XID);
            assert_eq!(raw.as_ref(), &prepare);
            seen |= 1;
        } else if name == format!("pg_csnlog/{csn_seg:015X}") {
            let mut data = Vec::new();
            file.read_to_end(&mut data).await?;
            assert!(data.iter().all(|v| *v == 0));
            seen |= 2;
        } else if name == format!("pg_xact/{:015X}", clog / 32) {
            seen |= 4;
        }
    }
    assert_eq!(seen, 7);

    // Reimport a post-publication basebackup. Neon deliberately clears
    // pg_control.checkPoint, so the REDO and requested base LSN are the
    // valid bounds for the CSN prefix when restoring this archive.
    // A regular compute backup must still contain the active segment,
    // even when the tenant requests lazy downloads.
    assert!(branch.get_lazy_slru_download());
    let mut image = Vec::new();
    crate::basebackup::send_basebackup_tarball(
        &mut image,
        &branch,
        Some(aborted),
        None,
        false,
        false,
        None,
        &ctx,
    )
    .await?;
    let restored = tenant
        .create_test_timeline(utils::id::TimelineId::generate(), Lsn(8), VERSION, &ctx)
        .await?;
    let span = tracing::info_span!(parent: None, "test",
        tenant_id=%restored.tenant_shard_id.tenant_id,
        shard_id=%restored.tenant_shard_id.shard_slug(),
        timeline_id=%restored.timeline_id);
    crate::import_datadir::import_basebackup_from_tar(&restored, &mut &image[..], aborted, &ctx)
        .instrument(span)
        .await?;
    let restored_cp = pg::CheckPoint::decode(&restored.get_checkpoint(aborted, &ctx).await?)?;
    assert_eq!(restored_cp.redo_csn(), committed);
    assert_eq!(restored_cp.published_csn(), committed);
    assert_eq!(
        restored
            .get_slru_segment(SlruKind::CsnLog, csn_seg + 1, aborted, &ctx)
            .await?,
        child
    );

    let mut truncate = Vec::new();
    truncate.put_u64_le(clog + 1);
    truncate.put_u64_le(XID + 1);
    truncate.put_u32_le(1);
    truncate.put_u32_le(0);
    let cut = emit!(RM_CLOG_ID, CLOG_TRUNCATE, 0, truncate);
    assert!(
        !tline
            .get_slru_segment_exists(SlruKind::CsnLog, csn_seg, Version::at(cut), &ctx)
            .await?
    );
    assert!(
        tline
            .get_slru_segment_exists(SlruKind::Clog, clog / 32, Version::at(cut), &ctx)
            .await?
    );
    assert!(
        branch
            .get_slru_segment_exists(SlruKind::CsnLog, csn_seg, Version::at(aborted), &ctx)
            .await?
    );

    // Truncation on the parent must not change previously leased answers.
    assert_eq!(resolve(committed, vec![XID]).await?.csns, [Some(committed)]);
    assert!(
        branch
            .resolve_csn(
                CsnResolveRequest {
                    upper: committed,
                    xids: vec![]
                },
                &ctx
            )
            .await
            .is_err()
    );

    // One CLOG segment holds 32 CSNLOG segments. Exercise the shared
    // boundary where both directories must discard the preceding segment.
    let boundary = (1_u64 << 54) + u64::from(CLOG_XACTS_PER_PAGE * SLRU_PAGES_PER_SEGMENT);
    let pages = [
        (
            SlruKind::Clog,
            CLOG_ZEROPAGE,
            boundary / u64::from(CLOG_XACTS_PER_PAGE),
        ),
        (
            SlruKind::CsnLog,
            CLOG_CSN_ZERO,
            boundary / CSN_XACTS_PER_PAGE,
        ),
    ];
    for (_, opcode, page) in pages {
        for p in [page - 1, page] {
            emit!(RM_CLOG_ID, opcode, 0, p.to_le_bytes().to_vec());
        }
    }
    let mut commit = Vec::new();
    commit.put_i64_le(300);
    commit.put_u32_le(XACT_XINFO_HAS_SUBXACTS);
    commit.put_u32_le(0);
    commit.put_u32_le(1);
    commit.put_u32_le(0);
    commit.put_u64_le(boundary);
    let end = emit!(
        RM_XACT_ID,
        XLOG_XACT_COMMIT | XLOG_XACT_HAS_INFO,
        boundary - 1,
        commit
    );
    // A future horizon must fail without changing the checkpoint or dropping pages.
    assert!(
        ingest(
            &tline,
            &mut wal,
            &ctx,
            RM_CLOG_ID,
            CLOG_TRUNCATE,
            0,
            clog_truncate(boundary + 65536, 2)
        )
        .await
        .is_err()
    );
    let until = emit!(RM_CLOG_ID, CLOG_TRUNCATE, 0, clog_truncate(boundary, 2));
    for (kind, _, p) in pages {
        let seg = p / u64::from(SLRU_PAGES_PER_SEGMENT);
        assert!(seg > u64::from(u32::MAX));
        assert!(
            tline
                .get_slru_segment_exists(kind, seg - 1, Version::at(end), &ctx)
                .await?
        );
        assert!(
            !tline
                .get_slru_segment_exists(kind, seg - 1, Version::at(until), &ctx)
                .await?
        );
        let next = tline.get_slru_segment(kind, seg, until, &ctx).await?;
        if kind == SlruKind::Clog {
            assert_eq!(next[0] & 3, TRANSACTION_STATUS_COMMITTED);
        } else {
            assert_eq!(&next[..8], end.0.to_le_bytes());
        }
    }
    let replayed = emit!(RM_CLOG_ID, CLOG_TRUNCATE, 0, clog_truncate(XID + 1, 2));
    let cp = pg::CheckPoint::decode(&tline.get_checkpoint(replayed, &ctx).await?)?;
    assert_eq!(wal_xid_value(cp.oldestXid), boundary);
    assert_eq!(cp.redo_csn(), end);
    assert_eq!(cp.published_csn(), committed);
    emit!(
        RM_CLOG_ID,
        CLOG_CSN_PUBLISH,
        0,
        end.0.to_le_bytes().to_vec()
    );
    // The upper bound here is an ABORT, not a COMMIT. Snapshot resolution
    // rounds down, whereas a lookup must preserve the cut exactly.
    assert_eq!(resolve(aborted, vec![]).await?.csn, committed);
    assert!(resolve(aborted, vec![XID]).await.is_err());
    assert_eq!(
        resolve(end, vec![XID, XID + 1, XID + 2, boundary])
            .await?
            .csns,
        [None, Some(committed), None, Some(end)]
    );
    Ok(())
}

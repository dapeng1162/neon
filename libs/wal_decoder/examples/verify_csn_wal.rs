//! Cross-check Rust WAL interpretation against the SLRUs of a cleanly
//! stopped PG17 CSN cluster. Run with PGDATA, start LSN and end LSN as args.
//! Use a recent window whose CLOG and CSNLOG have not been truncated.

use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, ensure};
use bytes::Buf;
use pageserver_api::shard::ShardIdentity;
use postgres_ffi::pg_constants::*;
use postgres_ffi::v17::{self as pg, bindings::CSN_XACTS_PER_PAGE};
use postgres_ffi::waldecoder::WalStreamDecoder;
use postgres_ffi::{
    BLCKSZ, PgMajorVersion, WAL_SEGMENT_SIZE, XLogFileName, has_wide_xids, wal_xid_value,
};
use utils::lsn::Lsn;
use wal_decoder::models::{
    ClogRecord, InterpretedWalRecord, MetadataRecord, MultiXactRecord, XactRecord,
};

fn page(root: &Path, dir: &str, number: u64, width: usize) -> Result<Vec<u8>> {
    let segno = number / u64::from(SLRU_PAGES_PER_SEGMENT);
    let offset = (number % u64::from(SLRU_PAGES_PER_SEGMENT)) as usize * usize::from(BLCKSZ);
    let path = root.join(dir).join(format!("{segno:0width$X}"));
    let segment = fs::read(&path).with_context(|| format!("reading {}", path.display()))?;
    Ok(segment
        .get(offset..offset + usize::from(BLCKSZ))
        .context("short SLRU segment")?
        .to_vec())
}

fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let root = PathBuf::from(args.next().context("missing PGDATA")?);
    let start: Lsn = args.next().context("missing start LSN")?.parse()?;
    let stop: Lsn = args.next().context("missing end LSN")?.parse()?;
    let version = PgMajorVersion::PG17;
    ensure!(
        start < stop && has_wide_xids(version),
        "expected PG17 CSN headers and a valid LSN range"
    );
    let control = pg::ControlFileData::decode(&fs::read(root.join("global/pg_control"))?)?;
    let cp = control.checkPointCopy;
    cp.validate_csn(Lsn(control.checkPoint))?;

    let mut decoder = WalStreamDecoder::new(start, version);
    let shard = ShardIdentity::unsharded();
    let (mut records, mut committed, mut aborted, mut prepares, mut members, mut publishes) =
        (0, 0, 0, 0, 0, 0);
    let mut max_xid = 0;
    let mut last_commit = Lsn::INVALID;
    let mut end = start;
    for segno in start.segment_number(WAL_SEGMENT_SIZE)..=stop.segment_number(WAL_SEGMENT_SIZE) {
        if end == stop {
            break;
        }
        let wal = fs::read(
            root.join("pg_wal")
                .join(XLogFileName(1, segno, WAL_SEGMENT_SIZE)),
        )?;
        let offset = if segno == start.segment_number(WAL_SEGMENT_SIZE) {
            start.segment_offset(WAL_SEGMENT_SIZE)
        } else {
            0
        };
        decoder.feed_bytes(&wal[offset..]);
        while end < stop {
            let Some((next, raw)) = decoder.poll_decode()? else {
                break;
            };
            let mut decoded =
                InterpretedWalRecord::from_bytes_filtered(raw, &[shard], next, version)
                    .with_context(|| format!("decoding WAL at {end}"))?;
            let rec = decoded.remove(&shard).unwrap();
            records += 1;
            max_xid = max_xid.max(wal_xid_value(rec.xid));
            match rec.metadata_record {
                Some(MetadataRecord::Xact(xact)) => {
                    let (common, commit) = match xact {
                        XactRecord::Commit(c) | XactRecord::CommitPrepared(c) => (c, true),
                        XactRecord::Abort(c) | XactRecord::AbortPrepared(c) => (c, false),
                        XactRecord::Prepare(p) => {
                            postgres_ffi::walrecord::prepared_max_xid(&p.data, p.xl_xid)?;
                            prepares += 1;
                            end = next;
                            continue;
                        }
                        XactRecord::Assignment { max_xid: high } => {
                            max_xid = max_xid.max(wal_xid_value(high));
                            end = next;
                            continue;
                        }
                    };
                    let xact = common.parsed;
                    for xid in std::iter::once(xact.xid)
                        .chain(xact.subxacts)
                        .map(wal_xid_value)
                    {
                        if xid < u64::from(FIRST_NORMAL_TRANSACTION_ID) {
                            continue;
                        }
                        max_xid = max_xid.max(xid);
                        let clog =
                            page(&root, "pg_xact", xid / u64::from(CLOG_XACTS_PER_PAGE), 15)?;
                        let index = (xid % u64::from(CLOG_XACTS_PER_PAGE)) as u32;
                        let status = pg::nonrelfile_utils::transaction_id_get_status(index, &clog);
                        let csns = page(&root, "pg_csnlog", xid / CSN_XACTS_PER_PAGE, 15)?;
                        let csn =
                            Lsn((&csns[(xid % CSN_XACTS_PER_PAGE) as usize * 8..]).get_u64_le());
                        if commit {
                            ensure!(
                                status == TRANSACTION_STATUS_COMMITTED && csn == next,
                                "XID {xid} at {next}: CLOG {status}, CSN {csn}"
                            );
                            committed += 1;
                            last_commit = next;
                        } else {
                            ensure!(
                                status == TRANSACTION_STATUS_ABORTED && !csn.is_valid(),
                                "XID {xid} at {next}: CLOG {status}, CSN {csn}"
                            );
                            aborted += 1;
                        }
                    }
                }
                Some(MetadataRecord::Clog(ClogRecord::CsnPublish(value))) => {
                    ensure!(
                        value <= last_commit || value <= start,
                        "announcement beyond replay"
                    );
                    publishes += 1;
                }
                Some(MetadataRecord::MultiXact(MultiXactRecord::Create(mx))) => {
                    use pg::nonrelfile_utils::*;
                    for (i, member) in mx.members.iter().enumerate() {
                        let offset = mx.moff.wrapping_add(i as u32);
                        let image = page(
                            &root,
                            "pg_multixact/members",
                            u64::from(offset / MEMBERS_PER_PAGE),
                            4,
                        )?;
                        let start = mx_offset_to_member_offset(offset);
                        ensure!(
                            (&image[start..]).get_u64_le() == wal_xid_value(member.xid),
                            "wrong member at offset {offset}"
                        );
                        let flags = mx_offset_to_flags_offset(offset)
                            + usize::from(mx_offset_to_flags_bitshift(offset) / 8);
                        ensure!(
                            u32::from(image[flags]) == member.status,
                            "wrong member flags at offset {offset}"
                        );
                        members += 1;
                    }
                }
                _ => {}
            }
            end = next;
        }
    }
    ensure!(end == stop, "decoded up to {end}, expected {stop}");
    ensure!(cp.redo_csn() >= last_commit, "checkpoint missing a commit");
    ensure!(max_xid < cp.nextXid.value, "checkpoint reuses XID");
    println!(
        "WAL {start}..{end}, {records} records, max_xid={max_xid} committed={committed} aborted={aborted} prepared={prepares} members={members} announcements={publishes}"
    );
    Ok(())
}

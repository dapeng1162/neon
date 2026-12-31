//! Read a bounded, committed PG17 interval from an isolated test Safekeeper.
//! No publication state is written here. Only a catalog commit can advance it.

use std::collections::{BTreeMap, BTreeSet};
use std::pin::pin;
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use futures::StreamExt;
use postgres_ffi::pg_constants::*;
use postgres_ffi::v17::xlog_utils::normalize_lsn;
use postgres_ffi::waldecoder::WalStreamDecoder;
use postgres_ffi::walrecord::{
    DecodedWALRecord, RelFileNode, XlLogicalMessage, XlSmgrCreate, XlSmgrTruncate,
    XlXactParsedRecord, decode_wal_record,
};
use postgres_ffi::{PgMajorVersion, WAL_SEGMENT_SIZE};
use postgres_protocol::message::backend::ReplicationMessage;
use serde::{Deserialize, Serialize};
use tokio_postgres::config::ReplicationMode;
use tokio_postgres::replication::ReplicationStream;
use tokio_postgres::{Config, NoTls, SimpleQueryMessage};
use utils::id::{TenantId, TimelineId};
use utils::lsn::Lsn;

type Pending = BTreeMap<u64, BTreeSet<u32>>;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    port: u16,
    tenant: TenantId,
    timeline: TimelineId,
    system_id: u64,
    database: u32,
    relfilenode: u32,
    start: u64,
    end: u64,
    // Primary xmin before registration and the static checkpoint upper bound.
    // Rebuild before there can be two plausible epochs for the same low bits.
    oldest: u64,
    next: u64,
    marker: Option<(u64, String)>,
    pending: Pending,
}

#[derive(Default, Serialize)]
struct Changes {
    modified: BTreeSet<u32>,
    candidates: BTreeSet<u32>,
    pending: Pending,
    records: u64,
    wal_bytes: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    prev_lsn: Option<u64>,
}

fn full_xid(xid: u32, oldest: u64, next: u64) -> Result<u64> {
    ensure!(
        xid >= 3 && next >= oldest && next - oldest < (1 << 31),
        "ambiguous XID window"
    );
    let distance = xid.wrapping_sub(oldest as u32);
    ensure!(
        u64::from(distance) < next - oldest,
        "XID outside registration window"
    );
    Ok(oldest + u64::from(distance))
}

impl Changes {
    fn new(pending: Pending) -> Self {
        // Capture the union *before* resolving any transactions. The interval
        // may contain only COMMIT with no heap block references at all.
        Self {
            candidates: pending.values().flatten().copied().collect(),
            pending,
            ..Self::default()
        }
    }

    fn visit(&mut self, xid: Option<u64>, block: u32) {
        self.modified.insert(block);
        self.candidates.insert(block);
        if let Some(xid) = xid {
            self.pending.entry(xid).or_default().insert(block);
        }
    }

    fn resolve(&mut self, xid: u32, oldest: u64, next: u64) {
        // Commits from other tables can predate registration.
        if let Ok(full) = full_xid(xid, oldest, next) {
            self.pending.remove(&full);
        }
    }

    fn apply(
        leaves: &mut BTreeMap<u32, Self>,
        req: &Request,
        record: DecodedWALRecord,
    ) -> Result<()> {
        let matches = |r: &RelFileNode| {
            r.spcnode == 1663 && r.dbnode == req.database && leaves.contains_key(&r.relnode)
        };
        let mut data = record.record.slice(record.main_data_offset..);
        let op = record.xl_info & XLR_RMGR_INFO_MASK;
        match record.xl_rmid {
            RM_XACT_ID => match op & XLOG_XACT_OPMASK {
                XLOG_XACT_COMMIT
                | XLOG_XACT_ABORT
                | XLOG_XACT_COMMIT_PREPARED
                | XLOG_XACT_ABORT_PREPARED => {
                    let parsed =
                        XlXactParsedRecord::decode(&mut data, record.xl_xid, record.xl_info);
                    ensure!(
                        !parsed.xnodes.iter().any(matches),
                        "registered file removed"
                    );
                    // The record header can describe the finishing transaction
                    // instead of the prepared transaction. Use the parsed XID.
                    for xid in std::iter::once(parsed.xid).chain(parsed.subxacts) {
                        for changes in leaves.values_mut() {
                            changes.resolve(xid, req.oldest, req.next);
                        }
                    }
                }
                XLOG_XACT_PREPARE | 0x50 | 0x60 => {} // assignment and invalidations
                _ => bail!("unknown PG17 transaction record"),
            },
            RM_SMGR_ID => match op {
                XLOG_SMGR_TRUNCATE => {
                    let trunc = XlSmgrTruncate::decode(&mut data);
                    ensure!(
                        trunc.flags & SMGR_TRUNCATE_HEAP == 0 || !matches(&trunc.rnode),
                        "heap truncated"
                    );
                }
                XLOG_SMGR_CREATE => {
                    let create = XlSmgrCreate::decode(&mut data);
                    ensure!(
                        create.forknum != 0 || !matches(&create.rnode),
                        "heap recreated"
                    );
                }
                _ => bail!("unknown PG17 storage record"),
            },
            _ => {}
        }
        for b in record.blocks {
            if b.rnode_spcnode != 1663 || b.rnode_dbnode != req.database || b.forknum != 0 {
                continue;
            }
            let Some(changes) = leaves.get_mut(&b.rnode_relnode) else {
                continue;
            };
            let dml = match (record.xl_rmid, op & XLOG_HEAP_OPMASK) {
                (
                    RM_NEON_ID,
                    XLOG_NEON_HEAP_INSERT
                    | XLOG_NEON_HEAP_DELETE
                    | XLOG_NEON_HEAP_UPDATE
                    | XLOG_NEON_HEAP_HOT_UPDATE
                    | XLOG_NEON_HEAP_MULTI_INSERT,
                )
                | (
                    RM_HEAP_ID,
                    XLOG_HEAP_INSERT | XLOG_HEAP_DELETE | XLOG_HEAP_UPDATE | XLOG_HEAP_HOT_UPDATE
                    | 0x50,
                )
                | (RM_HEAP2_ID, XLOG_HEAP2_MULTI_INSERT) => true,
                (RM_NEON_ID, XLOG_NEON_HEAP_LOCK)
                | (RM_HEAP_ID, XLOG_HEAP_LOCK)
                | (
                    RM_HEAP2_ID,
                    0x10 | 0x20 | 0x30 | XLOG_HEAP2_VISIBLE | XLOG_HEAP2_LOCK_UPDATED,
                ) => false,
                (RM_XLOG_ID, _) if matches!(op, XLOG_FPI | XLOG_FPI_FOR_HINT) => false,
                _ => bail!("unsupported record references registered heap"),
            };
            let xid = dml
                .then(|| full_xid(record.xl_xid, req.oldest, req.next))
                .transpose()?;
            changes.visit(xid, b.blkno);
        }
        Ok(())
    }
}

fn check_marker(record: DecodedWALRecord, db: u32, nonce: &str) -> Result<()> {
    ensure!(
        record.xl_rmid == RM_LOGICALMSG_ID
            && record.xl_info & XLR_RMGR_INFO_MASK == XLOG_LOGICAL_MESSAGE,
        "expected registration message"
    );
    let mut data = record.record.slice(record.main_data_offset..);
    // PG stores a one-byte bool followed by three unspecified padding bytes.
    // The shared decoder consumes the entire word for alignment.
    ensure!(
        data.len() >= 24 && data[4] == 0,
        "invalid registration header"
    );
    let header = XlLogicalMessage::decode(&mut data);
    let prefix = b"ltap.init\0";
    ensure!(
        header.db_id == db
            && header.prefix_size == prefix.len()
            && header.message_size == nonce.len()
            && data.strip_prefix(prefix) == Some(nonce.as_bytes()),
        "wrong registration marker"
    );
    Ok(())
}

/// Accept only the next contiguous prefix of the registered interval.
/// A stream may supply some bytes beyond T, but cannot silently skip even
/// a complete page or present an uncommitted part of the interval.
fn chunk_len(expected: u64, end: u64, start: u64, committed: u64, len: usize) -> Result<usize> {
    ensure!(
        start == expected && start < end && committed >= end,
        "discontinuous WAL"
    );
    ensure!(len > 0, "empty WAL message");
    Ok(len.min((end - start) as usize))
}

fn validate(req: &Request) -> Result<()> {
    ensure!(
        req.start > 0
            && req.start < req.end
            && req.end - req.start <= 256 * 1024 * 1024
            && req.start % 8 == 0
            && req.end % 8 == 0,
        "invalid or excessive interval"
    );
    ensure!(
        req.oldest >= 3 && req.next >= req.oldest && req.next - req.oldest < (1 << 31),
        "invalid epoch anchor"
    );
    for (&xid, pages) in &req.pending {
        ensure!(
            full_xid(xid as u32, req.oldest, req.next)? == xid && !pages.is_empty(),
            "invalid pending state"
        );
    }
    if let Some((pos, _)) = req.marker {
        ensure!(
            req.pending.is_empty() && req.start < pos && pos <= req.end,
            "invalid bootstrap"
        );
    }
    Ok(())
}

async fn read(mut requests: Vec<Request>, batch: bool) -> Result<BTreeMap<u32, Changes>> {
    ensure!((1..=4).contains(&requests.len()), "invalid batch size");
    let mut leaves = BTreeMap::new();
    let req = &requests[0];
    for leaf in &requests {
        ensure!(
            leaf.port == req.port
                && leaf.tenant == req.tenant
                && leaf.timeline == req.timeline
                && leaf.system_id == req.system_id
                && leaf.database == req.database
                && leaf.start == req.start
                && leaf.end == req.end
                && leaf.oldest == req.oldest
                && leaf.next == req.next
                && leaf.marker == req.marker,
            "inconsistent batch"
        );
        validate(leaf)?;
    }
    for leaf in &mut requests {
        ensure!(
            leaf.relfilenode != 0
                && leaves
                    .insert(
                        leaf.relfilenode,
                        Changes::new(std::mem::take(&mut leaf.pending))
                    )
                    .is_none(),
            "invalid or duplicate heap"
        );
    }
    let req = &mut requests[0];
    let (client, connection) = Config::new()
        .host("127.0.0.1")
        .user("ltap")
        .port(req.port)
        .application_name("ltap_wal")
        .options(&format!(
            "-c tenant_id={} -c timeline_id={}",
            req.tenant, req.timeline
        ))
        .replication_mode(ReplicationMode::Physical)
        .connect(NoTls)
        .await?;
    let _driver = tokio::spawn(connection);
    let response = client.simple_query("IDENTIFY_SYSTEM").await?;
    let Some(SimpleQueryMessage::Row(row)) = response.first() else {
        bail!("missing system identity");
    };
    let system_id: u64 = row.get(0).context("system ID")?.parse()?;
    let committed: Lsn = row.get(2).context("committed LSN")?.parse()?;
    ensure!(
        system_id != 0 && system_id == req.system_id && committed.0 >= req.end,
        "wrong or lagging Safekeeper"
    );

    let start = normalize_lsn(Lsn(req.start), WAL_SEGMENT_SIZE);
    ensure!(start.0 < req.end, "empty WAL range");
    let raw = client
        .copy_both_simple(&format!("START_REPLICATION PHYSICAL {start}"))
        .await?;
    let mut stream = pin!(ReplicationStream::new(raw));
    let mut decoder = WalStreamDecoder::new(start, PgMajorVersion::PG17);
    let mut wal_bytes = 0;
    let mut records = 0;
    let mut end = req.start;
    let mut prev_lsn = req.start;
    while decoder.available().0 < req.end {
        let packet = stream.next().await.context("premature end of WAL")??;
        let chunk = match packet {
            ReplicationMessage::XLogData(chunk) => chunk,
            ReplicationMessage::PrimaryKeepAlive(_) => continue,
            _ => bail!("expected physical WAL"),
        };
        let len = chunk_len(
            decoder.available().0,
            req.end,
            chunk.wal_start(),
            chunk.wal_end(),
            chunk.data().len(),
        )?;
        decoder.feed_bytes(&chunk.data()[..len]);
        wal_bytes += len as u64;
        while let Some((pos, bytes)) = decoder.poll_decode()? {
            ensure!(end < pos.0 && pos.0 <= req.end, "cut splits a record");
            // Preserve the preceding end even at page and segment boundaries.
            // Normalization skips page headers only for START_REPLICATION.
            prev_lsn = end;
            end = pos.0;
            records += 1;
            if req.marker.as_ref().is_some_and(|(lsn, _)| end < *lsn) {
                continue;
            }
            let mut record = DecodedWALRecord::default();
            decode_wal_record(bytes, &mut record, PgMajorVersion::PG17)?;
            if let Some((lsn, nonce)) = req.marker.take() {
                ensure!(lsn == end, "registration boundary missing");
                check_marker(record, req.database, &nonce)?;
            } else {
                Changes::apply(&mut leaves, req, record)?;
            }
        }
    }
    ensure!(
        end == req.end && req.marker.is_none(),
        "incomplete WAL interval"
    );
    // Each per-leaf response describes the same interval. Account for its
    // cost only once when consuming a batch.
    for changes in leaves.values_mut() {
        changes.records = records;
        changes.wal_bytes = wal_bytes;
        changes.prev_lsn = batch.then_some(prev_lsn);
    }
    Ok(leaves)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let batch = match (args.next().as_deref(), args.next()) {
        (None, None) => false,
        (Some("--batch"), None) => true,
        _ => bail!("usage: ltap_wal [--batch]"),
    };
    let requests = if batch {
        serde_json::from_reader(std::io::stdin().lock())?
    } else {
        vec![serde_json::from_reader(std::io::stdin().lock())?]
    };
    let leaves = tokio::time::timeout(Duration::from_secs(10), read(requests, batch)).await??;
    if batch {
        serde_json::to_writer(std::io::stdout().lock(), &leaves)?;
    } else {
        let result = leaves.into_values().next().context("missing heap")?;
        serde_json::to_writer(std::io::stdout().lock(), &result)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reject_a_gap_even_at_a_valid_page_boundary() {
        let page = 8192u64;
        let end = 3 * page;
        assert_eq!(chunk_len(page, end, page, end, 32_768).unwrap(), 16_384);
        assert!(chunk_len(page, end, 2 * page, end, 8192).is_err());
        assert!(chunk_len(page, end, page, end - 8, 8192).is_err());
        assert!(chunk_len(page, end, page, end, 0).is_err());
        assert!(chunk_len(page, end, page - 8, end, 8192).is_err());
    }

    #[test]
    fn pending_survives_another_writer_on_the_same_page() {
        let mut first = Changes::default();
        first.visit(Some(42), 8);
        first.visit(Some(42), 9);
        first.visit(Some(43), 9);
        let mut next = Changes::new(first.pending);
        next.resolve(42, 40, 50);
        assert_eq!(next.candidates, BTreeSet::from([8, 9]));
        assert!(next.modified.is_empty());
        assert_eq!(next.pending, BTreeMap::from([(43, BTreeSet::from([9]))]));
        let mut last = Changes::new(next.pending);
        last.resolve(43, 40, 51);
        assert_eq!(last.candidates, BTreeSet::from([9]));
        assert!(last.pending.is_empty());
    }

    #[test]
    fn marker_ignores_padding_but_checks_transactional_flag() {
        let marker = |flag| {
            let mut bytes = 5u32.to_le_bytes().to_vec();
            bytes.extend_from_slice(&[flag, 0xab, 0xcd, 0xef]);
            bytes.extend_from_slice(&10u64.to_le_bytes());
            bytes.extend_from_slice(&3u64.to_le_bytes());
            bytes.extend_from_slice(b"ltap.init\0abc");
            DecodedWALRecord {
                xl_rmid: RM_LOGICALMSG_ID,
                record: bytes.into(),
                ..Default::default()
            }
        };
        check_marker(marker(0), 5, "abc").unwrap();
        assert!(check_marker(marker(1), 5, "abc").is_err());
        assert!(check_marker(marker(0), 6, "abc").is_err());
        assert!(check_marker(marker(0), 5, "abc!").is_err());
    }

    #[test]
    fn wrap_requires_a_unique_epoch() {
        let wrap = 1u64 << 32;
        assert_eq!(full_xid(3, wrap - 10, wrap + 5).unwrap(), wrap + 3);
        assert!(full_xid(1, wrap - 10, wrap + 5).is_err());
        assert!(full_xid(4, wrap - 10, wrap + 4).is_err());
        assert!(full_xid(3, 3, wrap + 4).is_err());
        assert!(full_xid(10, 11, 12).is_err());
    }
}

//! Preserve the exact existing PG14–16 bincode schema in a build whose
//! native PG17 transaction IDs are 64 bits. Both interpreted formats contain
//! bincode metadata. Move image data through untouched and check every
//! narrowing conversion, including subtransactions and MultiXact members.

use crate::models::*;
use postgres_ffi::walrecord::{MultiXactMember, XlMultiXactCreate, XlXactParsedRecord};

pub(super) fn convert<X, Y: TryFrom<X>>(
    batch: InterpretedWalRecords<X>,
) -> Result<InterpretedWalRecords<Y>, ()> {
    let records = batch
        .records
        .into_iter()
        .map(|r| {
            Ok(InterpretedWalRecord {
                metadata_record: r.metadata_record.map(convert_metadata).transpose()?,
                xid: convert_xid(r.xid)?,
                batch: r.batch,
                next_record_lsn: r.next_record_lsn,
                flush_uncommitted: r.flush_uncommitted,
            })
        })
        .collect::<Result<_, ()>>()?;
    Ok(InterpretedWalRecords {
        records,
        next_record_lsn: batch.next_record_lsn,
        raw_wal_start_lsn: batch.raw_wal_start_lsn,
    })
}

fn convert_xid<X, Y: TryFrom<X>>(xid: X) -> Result<Y, ()> {
    Y::try_from(xid).map_err(|_| ())
}

fn convert_metadata<X, Y: TryFrom<X>>(meta: MetadataRecord<X>) -> Result<MetadataRecord<Y>, ()> {
    use MetadataRecord::*;
    Ok(match meta {
        Heapam(r) => Heapam(r),
        Neonrmgr(r) => Neonrmgr(r),
        Smgr(r) => Smgr(r),
        Dbase(r) => Dbase(r),
        Relmap(r) => Relmap(r),
        Xlog(r) => Xlog(r),
        LogicalMessage(r) => LogicalMessage(r),
        Replorigin(r) => Replorigin(r),
        Clog(r) => Clog(match r {
            ClogRecord::ZeroPage(page) => ClogRecord::ZeroPage(ClogZeroPage {
                segno: convert_xid(page.segno)?,
                rpageno: page.rpageno,
            }),
            ClogRecord::Truncate(t) => ClogRecord::Truncate(ClogTruncate {
                pageno: convert_xid(t.pageno)?,
                oldest_xid: convert_xid(t.oldest_xid)?,
                oldest_xid_db: t.oldest_xid_db,
            }),
            ClogRecord::CsnZeroPage(_) | ClogRecord::CsnPublish(_) => return Err(()),
        }),
        Xact(r) => Xact(match r {
            XactRecord::Commit(x) => XactRecord::Commit(convert_xact(x)?),
            XactRecord::Abort(x) => XactRecord::Abort(convert_xact(x)?),
            XactRecord::CommitPrepared(x) => XactRecord::CommitPrepared(convert_xact(x)?),
            XactRecord::AbortPrepared(x) => XactRecord::AbortPrepared(convert_xact(x)?),
            XactRecord::Prepare(x) => XactRecord::Prepare(XactPrepare {
                xl_xid: convert_xid(x.xl_xid)?,
                data: x.data,
            }),
            XactRecord::Assignment { .. } => return Err(()),
        }),
        MultiXact(r) => MultiXact(match r {
            MultiXactRecord::ZeroPage(z) => MultiXactRecord::ZeroPage(z),
            MultiXactRecord::Truncate(t) => MultiXactRecord::Truncate(t),
            MultiXactRecord::Create(c) => MultiXactRecord::Create(XlMultiXactCreate {
                mid: c.mid,
                moff: c.moff,
                nmembers: c.nmembers,
                members: c
                    .members
                    .into_iter()
                    .map(|m| {
                        Ok(MultiXactMember {
                            xid: convert_xid(m.xid)?,
                            status: m.status,
                        })
                    })
                    .collect::<Result<_, ()>>()?,
            }),
        }),
        Standby(StandbyRecord::RunningXacts(r)) => {
            Standby(StandbyRecord::RunningXacts(StandbyRunningXacts {
                oldest_running_xid: convert_xid(r.oldest_running_xid)?,
            }))
        }
        Standby(StandbyRecord::RunningXacts64 { .. }) => return Err(()),
    })
}

fn convert_xact<X, Y: TryFrom<X>>(x: XactCommon<X>) -> Result<XactCommon<Y>, ()> {
    let p = x.parsed;
    Ok(XactCommon {
        xl_xid: convert_xid(x.xl_xid)?,
        origin_id: x.origin_id,
        lsn: x.lsn,
        parsed: XlXactParsedRecord {
            xid: convert_xid(p.xid)?,
            subxacts: p
                .subxacts
                .into_iter()
                .map(convert_xid)
                .collect::<Result<_, ()>>()?,
            info: p.info,
            xact_time: p.xact_time,
            xinfo: p.xinfo,
            db_id: p.db_id,
            ts_id: p.ts_id,
            xnodes: p.xnodes,
            origin_lsn: p.origin_lsn,
        },
    })
}

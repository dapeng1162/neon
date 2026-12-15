//! Resolve primary announcements to historical COMMIT ends on shard zero.
//! Only the storage controller can determine the common bound of all shards.

use std::collections::BTreeMap;
use std::time::SystemTime;

use anyhow::{Context, ensure};
use http_utils::error::ApiError;
use pageserver_api::key::slru_block_to_key;
use pageserver_api::models::{CsnResolution, CsnResolveRequest, LsnLease, MAX_CSN_LOOKUP_XIDS};
use pageserver_api::reltag::SlruKind;
use postgres_ffi::pg_constants::{FIRST_NORMAL_TRANSACTION_ID, SLRU_PAGES_PER_SEGMENT};
use postgres_ffi::v17::CheckPoint;
use postgres_ffi::v17::bindings::CSN_XACTS_PER_PAGE;
use postgres_ffi::{BLCKSZ, has_wide_xids, wal_xid_value};
use utils::lsn::Lsn;

use crate::context::RequestContext;
use crate::pgdatadir_mapping::Version;
use crate::tenant::Timeline;
use crate::tenant::timeline::TimelineLease;

impl Timeline {
    /// Use the ordinary lease map and GC interlock, but preserve a COMMIT
    /// ending exactly on a WAL page boundary. normalize_lsn would advance it
    /// to the start of the next record, which is not the protected version.
    pub(crate) fn init_csn_lease(&self, csn: Lsn, renew: bool) -> anyhow::Result<LsnLease> {
        ensure!(has_wide_xids(self.pg_version), "CSN requires wide PG17");
        ensure!(self.is_archived() != Some(true), "timeline is archived");
        ensure!(
            csn.is_valid()
                && csn.is_aligned()
                && csn >= self.initdb_lsn.max(self.get_ancestor_lsn())
                && csn <= self.get_last_record_lsn(),
            "CSN outside timeline"
        );
        let length = self.get_lsn_lease_length();
        ensure!(!length.is_zero(), "LSN leases are disabled");
        let mut gc = self.gc_info.write().unwrap();
        let now = SystemTime::now();
        // Never use a volatile lease to bypass a persisted GC cutoff. A
        // live exact lease pins the cutoff itself, including through GC
        // compaction. The grace window only permits an exact renewal.
        ensure!(
            csn >= *self.get_applied_gc_cutoff_lsn(),
            "CSN is below the GC cutoff"
        );
        // An ordinary lease at this LSN might have been restored first.
        // Only a previous CSN deadline can prove this exact lease expired.
        let previous = gc.leases.get(&csn).and_then(|entry| entry.csn_valid_until);
        let live = previous.is_some_and(|until| until > now);
        let reattach = renew && previous.is_none() && self.is_gc_blocked_by_lsn_lease_deadline();
        ensure!(
            live || reattach
                || (csn >= gc.min_cutoff() && gc.cutoffs.time.is_none_or(|lsn| csn >= lsn)),
            "CSN is no longer retained"
        );
        let valid_until = (now + length).max(previous.unwrap_or(now));
        let entry = gc.leases.entry(csn).or_insert(TimelineLease {
            lease: LsnLease { valid_until },
            csn_valid_until: None,
        });
        entry.lease.valid_until = entry.lease.valid_until.max(valid_until);
        entry.csn_valid_until = Some(valid_until);
        Ok(LsnLease { valid_until })
    }

    async fn csn_checkpoint(&self, at: Lsn, ctx: &RequestContext) -> anyhow::Result<CheckPoint> {
        let cp = CheckPoint::decode(&self.get_checkpoint(at, ctx).await?)?;
        cp.validate_csn(at)?;
        Ok(cp)
    }

    pub(crate) async fn resolve_csn(
        &self,
        req: CsnResolveRequest,
        ctx: &RequestContext,
    ) -> Result<CsnResolution, ApiError> {
        if !self.tenant_shard_id.is_shard_zero() || !has_wide_xids(self.pg_version) {
            return Err(ApiError::Conflict(
                "CSN requires wide PG17 shard zero".into(),
            ));
        }
        if req.xids.len() > MAX_CSN_LOOKUP_XIDS {
            return Err(ApiError::BadRequest(anyhow::anyhow!("too many XIDs")));
        }
        let _guard = self.gate.enter().map_err(|_| ApiError::Cancelled)?;
        let cutoff = self.get_applied_gc_cutoff_lsn();
        let latest = self.get_last_record_lsn();
        // The publication record necessarily follows its COMMIT. Reading the
        // announcement at the requested cut would lose that very commit.
        let published_csn = self
            .csn_checkpoint(latest, ctx)
            .await
            .map_err(ApiError::InternalServerError)?
            .published_csn();
        let upper = req.upper.min(published_csn);
        if !upper.is_valid() || upper < self.initdb_lsn.max(self.get_ancestor_lsn()) {
            return Err(ApiError::ResourceUnavailable(
                "no published commit in range".into(),
            ));
        }
        if !req.xids.is_empty() && upper != req.upper {
            return Err(ApiError::Conflict("CSN has not been published".into()));
        }
        if upper < *cutoff {
            return Err(ApiError::Conflict("CSN is below the GC cutoff".into()));
        }
        // There may be an arbitrary number of non-COMMIT records between
        // the common shard bound and the last complete transaction.
        let cp = self
            .csn_checkpoint(upper, ctx)
            .await
            .map_err(ApiError::InternalServerError)?;
        let csn = cp.redo_csn();
        if !csn.is_valid() || csn < self.initdb_lsn.max(self.get_ancestor_lsn()) {
            return Err(ApiError::ResourceUnavailable(
                "no readable commit in range".into(),
            ));
        }
        if !req.xids.is_empty() && csn != req.upper {
            return Err(ApiError::Conflict(
                "lookup requires an exact COMMIT end".into(),
            ));
        }
        self.init_csn_lease(csn, !req.xids.is_empty())
            .map_err(|e| ApiError::Conflict(e.to_string()))?;
        let csns = if req.xids.is_empty() {
            Vec::new()
        } else {
            self.lookup_csns(csn, &cp, &req.xids, ctx)
                .await
                .map_err(ApiError::InternalServerError)?
        };
        // A large batch can outlive a short lease. Protect its historical
        // page versions until all of the reads have completed.
        drop(cutoff);
        Ok(CsnResolution {
            csn,
            published_csn,
            csns,
        })
    }

    async fn lookup_csns(
        &self,
        csn: Lsn,
        cp: &CheckPoint,
        xids: &[u64],
        ctx: &RequestContext,
    ) -> anyhow::Result<Vec<Option<Lsn>>> {
        let kind = SlruKind::CsnLog;
        let mut result = vec![None; xids.len()];
        let oldest = wal_xid_value(cp.oldestXid).max(u64::from(FIRST_NORMAL_TRANSACTION_ID));
        let per_seg = u64::from(SLRU_PAGES_PER_SEGMENT);
        let mut pages = BTreeMap::new();
        for (i, xid) in xids.iter().copied().enumerate() {
            if (oldest..cp.nextXid.value).contains(&xid) {
                pages
                    .entry(xid / CSN_XACTS_PER_PAGE)
                    .or_insert_with(Vec::new)
                    .push((i, (xid % CSN_XACTS_PER_PAGE) as usize));
            }
        }
        if pages.is_empty() {
            return Ok(result);
        }
        let segments = self.list_slru_segments(kind, Version::at(csn), ctx).await?;
        let mut last_segment = None;
        for (page, slots) in pages {
            let seg = page / per_seg;
            let blk = (page % per_seg) as u32;
            if !segments.contains(&seg) {
                // Offline XID jumps can skip entire segments.
                continue;
            }
            let nblocks = match last_segment {
                Some((s, n)) if s == seg => n,
                _ => {
                    let n = self
                        .get_slru_segment_size(kind, seg, Version::at(csn), ctx)
                        .await?;
                    ensure!(n <= SLRU_PAGES_PER_SEGMENT, "invalid CSNLOG segment size");
                    last_segment = Some((seg, n));
                    n
                }
            };
            if blk >= nblocks {
                continue;
            }
            let buf = self
                .get(slru_block_to_key(kind, seg, blk), csn, ctx)
                .await
                .with_context(|| format!("reading CSNLOG page {page} at {csn}"))?;
            ensure!(
                buf.len() == usize::from(BLCKSZ),
                "invalid CSNLOG page length"
            );
            for (i, slot) in slots {
                let bytes = &buf[slot * 8..(slot + 1) * 8];
                let end = Lsn(u64::from_le_bytes(bytes.try_into()?));
                ensure!(
                    end <= csn && end.is_aligned(),
                    "invalid CSNLOG entry at {csn}"
                );
                if end.is_valid() {
                    result[i] = Some(end);
                }
            }
        }
        Ok(result)
    }
}

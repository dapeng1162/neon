//! A CSN in one WAL stream may be ahead of a lagging shard. Sample every
//! attachment, resolve the common bound on shard zero and protect that exact
//! COMMIT on every shard before exposing it to a reader.
use std::time::SystemTime;

use http_utils::error::ApiError;
use pageserver_api::models::{CsnLeaseRequest, CsnResolveRequest, CsnSnapshot, TimelineState};
use utils::id::{TenantId, TimelineId};
use utils::lsn::Lsn;

use super::{SHORT_RECONCILE_TIMEOUT, Service, TenantOperations, trace_shared_lock};

impl Service {
    pub(crate) async fn tenant_timeline_csn(
        &self,
        tenant_id: TenantId,
        timeline_id: TimelineId,
        bound: Option<Lsn>,
        xids: Vec<u64>,
    ) -> Result<CsnSnapshot, ApiError> {
        let _tenant_lock = trace_shared_lock(
            &self.tenant_op_locks,
            tenant_id,
            TenantOperations::TimelineCsn,
        )
        .await;

        // The generation check in tenant_remote_mutation covers all three
        // calls. Do not reacquire the tenant lock between selection and lease.
        let snapshot = self
            .tenant_remote_mutation(tenant_id, |locations| async move {
                let shards: Vec<_> = locations
                    .0
                    .into_iter()
                    .map(|(id, location)| (id, location.latest.node))
                    .collect();
                let Some((zero, node)) = shards.first() else {
                    return Err(ApiError::NotFound(
                        anyhow::anyhow!("Tenant not found").into(),
                    ));
                };
                if usize::from(zero.shard_count.count()) != shards.len()
                    || shards.iter().enumerate().any(|(i, (id, _))| {
                        id.shard_count != zero.shard_count || usize::from(id.shard_number.0) != i
                    })
                {
                    return Err(ApiError::ResourceUnavailable("incomplete shard set".into()));
                }

                let details = self
                    .tenant_for_shards_api(
                        shards.clone(),
                        |id, client| async move { client.timeline_detail(id, timeline_id).await },
                        1,
                        1,
                        SHORT_RECONCILE_TIMEOUT,
                        &self.cancel,
                    )
                    .await;
                let details = self.process_result_and_passthrough_errors(tenant_id, details)?;
                let mut readable_lsn = Lsn::MAX;
                let mut start = Lsn::INVALID;
                for ((id, _), (_, info)) in shards.iter().zip(details) {
                    if info.tenant_id != *id
                        || info.timeline_id != timeline_id
                        || !matches!(info.state, TimelineState::Active)
                        || info.is_archived == Some(true)
                    {
                        return Err(ApiError::ResourceUnavailable(
                            "inactive or mismatched shard".into(),
                        ));
                    }
                    if !info.pg17_xid64 {
                        return Err(ApiError::Conflict(
                            "CSN requires a dedicated PG17 timeline".into(),
                        ));
                    }
                    readable_lsn = readable_lsn.min(info.last_record_lsn);
                    start = start
                        .max(info.initdb_lsn)
                        .max(info.ancestor_lsn.unwrap_or_default());
                }

                let upper = readable_lsn.min(bound.unwrap_or(Lsn::MAX));
                if !xids.is_empty() && Some(upper) != bound {
                    return Err(ApiError::Conflict(
                        "requested CSN is ahead of a shard".into(),
                    ));
                }
                if upper < start || !upper.is_valid() {
                    return Err(ApiError::ResourceUnavailable(
                        "no common readable history".into(),
                    ));
                }
                let req = &CsnResolveRequest { upper, xids };
                let resolved = self
                    .tenant_for_shards_api(
                        vec![(*zero, node.clone())],
                        |id, client| async move {
                            client.timeline_csn_resolve(id, timeline_id, req).await
                        },
                        1,
                        1,
                        SHORT_RECONCILE_TIMEOUT,
                        &self.cancel,
                    )
                    .await;
                let (_, resolution) = self
                    .process_result_and_passthrough_errors(tenant_id, resolved)?
                    .pop()
                    .expect("requested shard zero");
                let csn = resolution.csn;
                if !csn.is_valid()
                    || !csn.is_aligned()
                    || csn < start
                    || csn > upper
                    || csn > resolution.published_csn
                    || (!req.xids.is_empty() && csn != upper)
                    || resolution.csns.len() != req.xids.len()
                    || resolution.csns.iter().flatten().any(|lsn| *lsn > csn)
                {
                    return Err(ApiError::Conflict(
                        "inconsistent CSN response from shard zero".into(),
                    ));
                }
                // A race with GC fails the request. A partial set of leases is
                // harmless and expires normally, but cannot authorize a snapshot.
                let lease_req = CsnLeaseRequest {
                    lsn: csn,
                    renew: !req.xids.is_empty(),
                };
                let leases = self
                    .tenant_for_shards_api(
                        shards,
                        |id, client| async move {
                            client.timeline_csn_lease(id, timeline_id, lease_req).await
                        },
                        1,
                        1,
                        SHORT_RECONCILE_TIMEOUT,
                        &self.cancel,
                    )
                    .await;
                let lease = self
                    .process_result_and_passthrough_errors(tenant_id, leases)?
                    .into_iter()
                    .map(|(_, lease)| lease)
                    .min_by_key(|lease| lease.valid_until)
                    .expect("nonempty shard set");
                Ok(CsnSnapshot {
                    resolution,
                    readable_lsn,
                    lease,
                })
            })
            .await??;
        if snapshot.lease.valid_until <= SystemTime::now() {
            return Err(ApiError::ResourceUnavailable(
                "CSN lease expired during acquisition".into(),
            ));
        }
        Ok(snapshot)
    }
}

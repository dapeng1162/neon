use std::str::FromStr;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, SystemTime};

use anyhow::{Context, Result, bail, ensure};
use compute_api::spec::{ComputeMode, PageserverConnectionInfo, PageserverProtocol};
use futures::StreamExt;
use pageserver_page_api as page_api;
use tokio_postgres::{NoTls, SimpleQueryMessage};
use tonic::transport::Endpoint;
use tracing::{info, warn};
use utils::id::{TenantId, TimelineId};
use utils::lsn::Lsn;
use utils::shard::{ShardNumber, TenantShardId};

use crate::compute::{ComputeNode, ComputeState};

// Bound the whole attempt, including all shards and connection handshakes.
const LEASE_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
// A short lease can expire before that deadline if a former pageserver hangs.
// Check only while a request is in flight. Idle waits use state_changed.
const LEASE_CONFIG_CHECK_INTERVAL: Duration = Duration::from_millis(100);
const MAX_CONCURRENT_LEASES: usize = 16;

fn spawn_lease_thread(task: impl FnOnce() + Send + 'static) -> thread::JoinHandle<()> {
    let runtime = tokio::runtime::Handle::current();
    thread::spawn(move || {
        let _guard = runtime.enter();
        task();
    })
}

/// Spawns a background thread to periodically renew LSN leases for static compute.
/// Do nothing if the compute is not in static mode.
pub fn launch_lsn_lease_bg_task_for_static(compute: &Arc<ComputeNode>) {
    let (tenant_id, timeline_id, lsn) = {
        let state = compute.state.lock().unwrap();
        let spec = state.pspec.as_ref().expect("Spec must be set");
        match spec.spec.mode {
            ComputeMode::Static(lsn) => (spec.tenant_id, spec.timeline_id, lsn),
            _ => return,
        }
    };
    let compute = compute.clone();

    let span = tracing::info_span!("lsn_lease_bg_task", %tenant_id, %timeline_id, %lsn);
    spawn_lease_thread(move || {
        let _entered = span.entered();
        if let Err(e) = lsn_lease_bg_task(compute, tenant_id, timeline_id, lsn) {
            // TODO: might need stronger error feedback than logging an warning.
            warn!("Exited with error: {e}");
        }
    });
}

/// Renew 60 seconds early, or halfway through the remaining lease for short leases.
/// An expired lease (including a zero-length lease) or a delay rounded down to
/// zero leaves no time for renewal. Back off as for a failed request.
fn renewal_delay(valid_until: SystemTime, now: SystemTime) -> Option<Duration> {
    let remaining = valid_until.duration_since(now).ok()?;
    let delay = remaining
        .saturating_sub(Duration::from_secs(60))
        .max(remaining / 2);
    (!delay.is_zero()).then_some(delay)
}

fn retry_delay(previous: Duration) -> Duration {
    previous
        .saturating_add(previous / 2)
        .clamp(Duration::from_millis(500), Duration::from_secs(60))
}

/// Renews lsn lease periodically so static compute are not affected by GC.
fn lsn_lease_bg_task(
    compute: Arc<ComputeNode>,
    tenant_id: TenantId,
    timeline_id: TimelineId,
    lsn: Lsn,
) -> Result<()> {
    let mut attempts = 0usize;
    let mut backoff = Duration::ZERO;

    loop {
        // Note: List of pageservers is dynamic, need to re-read configs before each attempt.
        let (conninfo, auth) = {
            let state = compute.state.lock().unwrap();
            let spec = state.pspec.as_ref().expect("spec must be set");
            (
                spec.pageserver_conninfo.clone(),
                spec.storage_auth_token.clone(),
            )
        };

        // Use the same snapshot during the request, when accepting its
        // response, and while sleeping. A switch can invalidate a grant
        // or a permanent refusal from the previous pageserver.
        let unchanged = |s: &ComputeState| {
            let spec = s.pspec.as_ref().expect("spec must be set");
            spec.pageserver_conninfo == conninfo && spec.storage_auth_token == auth
        };
        let attempt = try_acquire_lsn_lease(
            &conninfo,
            auth.as_deref(),
            tenant_id,
            timeline_id,
            lsn,
            LEASE_REQUEST_TIMEOUT,
            || unchanged(&compute.state.lock().unwrap()),
        );
        let state = compute.state.lock().unwrap();
        let result = match attempt {
            LeaseAttempt::Completed(result) if unchanged(&state) => result,
            stale => {
                drop(state);
                if matches!(stale, LeaseAttempt::Completed(Ok(None))) {
                    info!("Previous pageserver refused LSN lease");
                }
                info!("Pageserver config changed during LSN lease request, retrying");
                attempts = 0;
                backoff = Duration::ZERO;
                continue;
            }
        };

        let delay = match result {
            Ok(Some(valid_until)) => {
                if let Some(delay) = renewal_delay(valid_until, SystemTime::now()) {
                    attempts = 0;
                    backoff = Duration::ZERO;
                    info!("Request succeeded, sleeping for {delay:?}");
                    delay
                } else {
                    // Zero-length leases are permitted by the tenant configuration.
                    backoff = retry_delay(backoff);
                    info!("No usable LSN lease for GC protection, retrying in {backoff:?}");
                    backoff
                }
            }
            Ok(None) => {
                bail!("Permanent error: lease could not be obtained, LSN is behind the GC cutoff");
            }
            Err(e) => {
                attempts += 1;
                backoff = retry_delay(backoff);
                warn!(
                    "Failed to acquire lsn lease: {e} (attempt {attempts}), retrying in {backoff:?}"
                );
                backoff
            }
        };

        let timeout = compute
            .state_changed
            .wait_timeout_while(state, delay, |s| unchanged(s))
            .unwrap()
            .1;
        if !timeout.timed_out() {
            info!("Pageserver config changed");
            attempts = 0;
            backoff = Duration::ZERO;
        }
    }
}

#[derive(Debug)]
enum LeaseAttempt {
    Completed(Result<Option<SystemTime>>),
    ConfigChanged,
}

/// Tries to acquire LSN leases on all Pageserver shards.
fn try_acquire_lsn_lease(
    conninfo: &PageserverConnectionInfo,
    auth: Option<&str>,
    tenant_id: TenantId,
    timeline_id: TimelineId,
    lsn: Lsn,
    timeout: Duration,
    unchanged: impl Fn() -> bool,
) -> LeaseAttempt {
    tokio::runtime::Handle::current().block_on(async {
        // Keep one deadline and one set of connections across all checks.
        // Dropping the request cancels pending handshakes and shard queries.
        let request = async {
            let leases = acquire_shard_leases(conninfo, auth, tenant_id, timeline_id, lsn);
            tokio::time::timeout(timeout, leases)
                .await
                .context("timed out acquiring LSN lease")?
        };
        let config_changed = async {
            loop {
                tokio::time::sleep(LEASE_CONFIG_CHECK_INTERVAL).await;
                if !unchanged() {
                    break;
                }
            }
        };
        tokio::select! {
            result = request => LeaseAttempt::Completed(result),
            () = config_changed => LeaseAttempt::ConfigChanged,
        }
    })
}

enum LeaseEndpoint {
    Grpc(Endpoint),
    Libpq(tokio_postgres::Config),
}

/// Check the entire shard map before opening any connections. Looking up each
/// expected key also checks the literal shard count (0 and 1 are distinct).
fn lease_targets(
    conninfo: &PageserverConnectionInfo,
    tenant_id: TenantId,
) -> Result<Vec<(TenantShardId, LeaseEndpoint)>> {
    let expected = usize::from(conninfo.shard_count.count());
    ensure!(
        conninfo.shards.len() == expected,
        "expected {expected} pageserver shards, got {}",
        conninfo.shards.len()
    );
    let mut targets = Vec::with_capacity(expected);
    for number in 0..conninfo.shard_count.count() {
        let tenant_shard_id = TenantShardId {
            tenant_id,
            shard_number: ShardNumber(number),
            shard_count: conninfo.shard_count,
        };
        let shard = conninfo
            .shards
            .get(&tenant_shard_id.to_index())
            .with_context(|| format!("missing shard {tenant_shard_id}"))?;

        // Require a lease on every pageserver for each shard.
        ensure!(
            !shard.pageservers.is_empty(),
            "no pageserver for {tenant_shard_id}"
        );
        for pageserver in &shard.pageservers {
            let url = match conninfo.prefer_protocol {
                PageserverProtocol::Grpc => pageserver.grpc_url.as_deref(),
                PageserverProtocol::Libpq => pageserver.libpq_url.as_deref(),
            }
            .filter(|url| !url.trim().is_empty())
            .with_context(|| {
                format!(
                    "missing {:?} URL for {tenant_shard_id}",
                    conninfo.prefer_protocol
                )
            })?;
            let endpoint = match conninfo.prefer_protocol {
                PageserverProtocol::Grpc => {
                    LeaseEndpoint::Grpc(Endpoint::from_shared(url.to_owned())?)
                }
                PageserverProtocol::Libpq => {
                    LeaseEndpoint::Libpq(tokio_postgres::Config::from_str(url)?)
                }
            };
            targets.push((tenant_shard_id, endpoint));
        }
    }
    Ok(targets)
}

async fn acquire_shard_leases(
    conninfo: &PageserverConnectionInfo,
    auth: Option<&str>,
    tenant_id: TenantId,
    timeline_id: TimelineId,
    lsn: Lsn,
) -> Result<Option<SystemTime>> {
    let targets = lease_targets(conninfo, tenant_id)?;
    let requests = targets.into_iter().map(|(shard, endpoint)| async move {
        match endpoint {
            LeaseEndpoint::Grpc(endpoint) => {
                acquire_lsn_lease_grpc(endpoint, auth, shard, timeline_id, lsn).await
            }
            LeaseEndpoint::Libpq(config) => {
                acquire_lsn_lease_libpq(config, auth, shard, timeline_id, lsn).await
            }
        }
    });
    collect_leases(requests).await
}

async fn collect_leases<F>(requests: impl IntoIterator<Item = F>) -> Result<Option<SystemTime>>
where
    F: Future<Output = Result<Option<SystemTime>>>,
{
    let mut pending = futures::stream::iter(requests).buffer_unordered(MAX_CONCURRENT_LEASES);
    let mut earliest: Option<SystemTime> = None;
    let mut failure = None;
    while let Some(result) = pending.next().await {
        match result {
            Ok(Some(end)) => earliest = Some(earliest.map_or(end, |old| old.min(end))),
            // A permanent refusal takes priority over any transient errors.
            Ok(None) => return Ok(None),
            Err(err) => failure = Some(err),
        }
    }
    if let Some(err) = failure {
        return Err(err);
    }
    Ok(Some(earliest.context("no LSN lease targets")?))
}

/// Acquires an LSN lease on a single shard using the libpq API.
async fn acquire_lsn_lease_libpq(
    mut config: tokio_postgres::Config,
    auth: Option<&str>,
    tenant_shard_id: TenantShardId,
    timeline_id: TimelineId,
    lsn: Lsn,
) -> Result<Option<SystemTime>> {
    if let Some(auth) = auth {
        config.password(auth);
    }
    let (client, connection) = config.connect(NoTls).await?;
    let cmd = format!("lease lsn {tenant_shard_id} {timeline_id} {lsn} ");
    // Drive the connection here so cancellation drops the socket as well as
    // the query, without leaving a detached connection task behind.
    let res = tokio::select! {
        response = client.simple_query(&cmd) => response?,
        closed = connection => {
            closed?;
            bail!("pageserver closed connection before returning LSN lease");
        }
    };
    let row = res
        .iter()
        .find_map(|msg| match msg {
            SimpleQueryMessage::Row(row) => Some(row),
            _ => None,
        })
        .context("missing LSN lease response row")?;
    parse_valid_until(row.try_get("valid_until")?)
}

fn parse_valid_until(value: Option<&str>) -> Result<Option<SystemTime>> {
    // Only SQL NULL indicates a permanent refusal.
    let Some(value) = value else {
        return Ok(None);
    };
    let millis = value
        .parse::<u64>()
        .context("invalid LSN lease valid_until")?;
    let expires = SystemTime::UNIX_EPOCH
        .checked_add(Duration::from_millis(millis))
        .context("LSN lease valid_until out of range")?;
    Ok(Some(expires))
}

/// Acquires an LSN lease on a single shard using the gRPC API.
async fn acquire_lsn_lease_grpc(
    endpoint: Endpoint,
    auth: Option<&str>,
    tenant_shard_id: TenantShardId,
    timeline_id: TimelineId,
    lsn: Lsn,
) -> Result<Option<SystemTime>> {
    let mut client = page_api::Client::connect(
        endpoint,
        tenant_shard_id.tenant_id,
        timeline_id,
        tenant_shard_id.to_index(),
        auth.map(String::from),
        None,
    )
    .await?;

    let req = page_api::LeaseLsnRequest { lsn };
    match client.lease_lsn(req).await {
        Ok(expires) => Ok(Some(expires)),
        // Lease couldn't be acquired because the LSN has been garbage collected.
        Err(err) if err.code() == tonic::Code::FailedPrecondition => Ok(None),
        Err(err) => Err(err.into()),
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::io::Read;
    use std::net::{SocketAddr, TcpListener};
    use std::sync::mpsc;

    use super::*;
    use utils::shard::{ShardCount, ShardIndex, ShardStripeSize};

    #[test]
    fn lease_targets_require_a_complete_consistent_shard_map() {
        let tenant = TenantId::generate();
        let mut config =
            PageserverConnectionInfo::from_connstr("postgresql://127.0.0.1", None).unwrap();
        let shard = config.shards[&ShardIndex::unsharded()].clone();
        for count in [ShardCount(0), ShardCount(1), ShardCount(4)] {
            config.shard_count = count;
            config.stripe_size = (!count.is_unsharded()).then_some(ShardStripeSize(1024));
            config.shards = (0..count.count())
                .map(|i| (ShardIndex::new(ShardNumber(i), count), shard.clone()))
                .collect();
            let targets = lease_targets(&config, tenant).unwrap();
            assert_eq!(targets.len(), usize::from(count.count()));
            assert!(targets.iter().all(|(id, _)| id.shard_count == count));
        }

        let last = ShardIndex::new(ShardNumber(3), ShardCount(4));
        config.shards.remove(&last).unwrap();
        assert!(lease_targets(&config, tenant).is_err());
        for invalid in [
            ShardIndex::new(ShardNumber(4), ShardCount(4)),
            ShardIndex::new(ShardNumber(3), ShardCount(8)),
        ] {
            config.shards.insert(invalid, shard.clone());
            assert!(lease_targets(&config, tenant).is_err());
            config.shards.remove(&invalid);
        }
        config.shards.insert(last, shard);
        config.shards.get_mut(&last).unwrap().pageservers.clear();
        assert!(lease_targets(&config, tenant).is_err());
    }

    #[tokio::test]
    async fn concurrent_leases_use_earliest_expiration() {
        let running = &Cell::new(0);
        let peak = &Cell::new(0);
        let completed = &Cell::new(0);
        let requests = (0..128).map(|i| async move {
            running.set(running.get() + 1);
            peak.set(peak.get().max(running.get()));
            // The earliest lease takes longer to return than its peers.
            tokio::time::sleep(Duration::from_millis(if i == 0 { 10 } else { 1 })).await;
            running.set(running.get() - 1);
            completed.set(completed.get() + 1);
            Ok(Some(SystemTime::UNIX_EPOCH + Duration::from_secs(i)))
        });
        let earliest = collect_leases(requests).await.unwrap();
        assert_eq!(earliest, Some(SystemTime::UNIX_EPOCH));
        assert_eq!(completed.get(), 128);
        assert!((2..=MAX_CONCURRENT_LEASES).contains(&peak.get()));
    }

    #[tokio::test]
    async fn explicit_refusal_wins_over_transient_failure_and_stalled_peer() {
        let requests = (0..3).map(|i| async move {
            match i {
                0 => bail!("transient failure"),
                1 => {
                    tokio::task::yield_now().await;
                    Ok(None)
                }
                _ => std::future::pending().await,
            }
        });
        let result = tokio::time::timeout(Duration::from_secs(1), collect_leases(requests))
            .await
            .unwrap();
        assert_eq!(result.unwrap(), None);
    }

    #[test]
    fn libpq_expiration_distinguishes_refusal_from_invalid_data() {
        assert_eq!(parse_valid_until(None).unwrap(), None);
        assert_eq!(
            parse_valid_until(Some("1234")).unwrap(),
            Some(SystemTime::UNIX_EPOCH + Duration::from_millis(1234))
        );
        for value in ["", "invalid", "-1", "18446744073709551616"] {
            assert!(parse_valid_until(Some(value)).is_err(), "{value}");
        }
    }

    #[tokio::test]
    async fn missing_preferred_url_is_retryable() {
        let mut config =
            PageserverConnectionInfo::from_connstr("postgresql://127.0.0.1", None).unwrap();
        let shard = config.shards.values_mut().next().unwrap();
        shard.pageservers[0].libpq_url = None;
        for protocol in [PageserverProtocol::Libpq, PageserverProtocol::Grpc] {
            config.prefer_protocol = protocol;
            let err = acquire_shard_leases(
                &config,
                None,
                TenantId::generate(),
                TimelineId::generate(),
                Lsn(1),
            )
            .await
            .unwrap_err();
            assert!(err.to_string().contains("missing"), "{err:#}");
        }
    }

    fn stalled_peer_config(
        addr: SocketAddr,
        protocol: PageserverProtocol,
    ) -> PageserverConnectionInfo {
        let mut config = PageserverConnectionInfo::from_connstr(
            &format!("postgresql://postgres@{addr}/postgres?sslmode=disable"),
            None,
        )
        .unwrap();
        config.prefer_protocol = protocol;
        let shard = config.shards.values_mut().next().unwrap();
        shard.pageservers[0].grpc_url = Some(format!("http://{addr}"));
        config
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn lease_thread_times_out_and_drops_stalled_connections() {
        for protocol in [PageserverProtocol::Libpq, PageserverProtocol::Grpc] {
            // The kernel completes the TCP handshake, but the peer never replies.
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            listener.set_nonblocking(true).unwrap();
            let config = stalled_peer_config(listener.local_addr().unwrap(), protocol);

            // Exercise the same runtime handoff and deadline as the renewal loop.
            let (tx, rx) = mpsc::channel();
            let worker = spawn_lease_thread(move || {
                let result = try_acquire_lsn_lease(
                    &config,
                    None,
                    TenantId::generate(),
                    TimelineId::generate(),
                    Lsn(1),
                    Duration::from_millis(500),
                    || true,
                );
                tx.send(result).unwrap();
            });
            let attempt = rx.recv_timeout(Duration::from_secs(5)).unwrap();
            let LeaseAttempt::Completed(Err(err)) = attempt else {
                panic!("unexpected result: {attempt:?}");
            };
            worker.join().unwrap();
            assert!(
                err.is::<tokio::time::error::Elapsed>(),
                "{protocol:?}: {err:#}"
            );

            // Check EOF while the runtime is still alive. A leaked connection
            // task could otherwise outlive the timed-out request.
            let (mut socket, _) = listener.accept().unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(2)))
                .unwrap();
            let mut bytes = Vec::new();
            socket.read_to_end(&mut bytes).unwrap();
            assert!(!bytes.is_empty(), "{protocol:?}");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn lease_thread_cancels_stalled_request_on_config_change() {
        use tokio::io::AsyncReadExt;
        use tokio::time::timeout;

        // A four-second lease renews halfway through. Switching after the
        // old peer has received bytes must leave time to retry before expiry.
        let remaining = Duration::from_secs(2);
        for protocol in [PageserverProtocol::Libpq, PageserverProtocol::Grpc] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let config = stalled_peer_config(listener.local_addr().unwrap(), protocol);

            let (change_tx, change_rx) = mpsc::channel();
            let (tx, rx) = mpsc::channel();
            let worker = spawn_lease_thread(move || {
                let result = try_acquire_lsn_lease(
                    &config,
                    None,
                    TenantId::generate(),
                    TimelineId::generate(),
                    Lsn(1),
                    LEASE_REQUEST_TIMEOUT,
                    || change_rx.try_recv().is_err(),
                );
                tx.send(result).unwrap();
            });

            let (mut socket, _) = timeout(remaining, listener.accept())
                .await
                .unwrap()
                .unwrap();
            timeout(remaining, socket.read_exact(&mut [0]))
                .await
                .unwrap()
                .unwrap();
            change_tx.send(()).unwrap();
            let attempt = rx.recv_timeout(remaining).unwrap();
            assert!(
                matches!(attempt, LeaseAttempt::ConfigChanged),
                "{attempt:?}"
            );
            worker.join().unwrap();
            timeout(remaining, socket.read_to_end(&mut Vec::new()))
                .await
                .unwrap()
                .unwrap();
        }
    }

    #[test]
    fn unusable_leases_need_backoff() {
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1);
        assert_eq!(renewal_delay(now - Duration::from_millis(1), now), None);
        assert_eq!(renewal_delay(now, now), None);
        assert_eq!(renewal_delay(now + Duration::from_nanos(1), now), None);
    }

    #[test]
    fn retry_delay_is_bounded() {
        let first = retry_delay(Duration::ZERO);
        assert_eq!(first, Duration::from_millis(500));
        assert_eq!(retry_delay(first), Duration::from_millis(750));
        assert_eq!(
            retry_delay(Duration::from_secs(45)),
            Duration::from_secs(60)
        );
        assert_eq!(
            retry_delay(Duration::from_secs(60)),
            Duration::from_secs(60)
        );
    }

    #[test]
    fn valid_leases_renew_before_expiry() {
        let now = SystemTime::UNIX_EPOCH;
        for (remaining, delay) in [
            (Duration::from_millis(1), Duration::from_micros(500)),
            (Duration::from_secs(14), Duration::from_secs(7)),
            (Duration::from_secs(120), Duration::from_secs(60)),
            (Duration::from_secs(600), Duration::from_secs(540)),
        ] {
            assert_eq!(renewal_delay(now + remaining, now), Some(delay));
        }
    }
}

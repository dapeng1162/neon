-- Prometheus samples are approximate. Use pg_csn_stats() for exact XIDs and LSNs.
SELECT xid64_current::pg_catalog.text::pg_catalog.float8 AS xid64_current,
       heap_xid_base_shift_total,
       heap_xid_base_shift_seconds,
       heap_xid_base_freeze_total,
       heap_xid_base_failure_total,
       (csn_safe_lsn - '0/0')::pg_catalog.float8 AS csn_safe_lsn,
       (csn_max_published_lsn - '0/0')::pg_catalog.float8 AS csn_max_published_lsn,
       csn_inflight_count,
       csn_hole_count,
       csn_oldest_hole_seconds,
       csn_safe_lag_seconds,
       csn_safe_lag_bytes,
       csn_visibility_mismatch_total,
       csnlog_remote_reads_total,
       csn_visibility_checks_total,
       (csn_durable_lsn - '0/0')::pg_catalog.float8 AS csn_durable_lsn
FROM pg_catalog.pg_csn_stats();

// Sample once per scrape so that the prefix, exceptions and lag agree.
local metric(name, kind, description) = {
  metric_name: name,
  type: kind,
  help: description,
  values: [name],
  query_ref: 'csn_stats',
};
{
  query: {
    query_name: 'csn_stats',
    query: importstr 'sql_exporter/csn_stats.sql',
  },
  metrics: [
    metric('xid64_current', 'gauge', 'Last allocated 64-bit transaction ID'),
    metric('heap_xid_base_shift_total', 'counter', 'Heap page XID base shifts'),
    metric('heap_xid_base_shift_seconds', 'counter', 'Cumulative time spent shifting heap XID bases'),
    metric('heap_xid_base_freeze_total', 'counter', 'Freezes triggered by heap page XID pressure'),
    metric('heap_xid_base_failure_total', 'counter', 'Failures to encode a heap page XID'),
    metric('csn_safe_lsn', 'gauge', 'End of the contiguous locally completed commit prefix'),
    metric('csn_max_published_lsn', 'gauge', 'Highest locally completed commit end, possibly beyond a hole'),
    metric('csn_inflight_count', 'gauge', 'Commit records reserved but not yet retired'),
    metric('csn_hole_count', 'gauge', 'In-flight commits overtaken by completed commits'),
    metric('csn_oldest_hole_seconds', 'gauge', 'Age of the oldest outstanding commit reservation'),
    metric('csn_safe_lag_seconds', 'gauge', 'Age of the oldest reservation blocking a completed commit'),
    metric('csn_safe_lag_bytes', 'gauge', 'WAL byte distance from the safe prefix to the highest completed commit'),
    metric('csn_visibility_mismatch_total', 'counter', 'CSN and native visibility disagreements'),
    metric('csnlog_remote_reads_total', 'counter', 'Remote CSNLOG reads'),
    metric('csn_visibility_checks_total', 'counter', 'CSN and native visibility comparisons'),
    metric('csn_durable_lsn', 'gauge', 'Durably announced commit prefix'),
  ],
}

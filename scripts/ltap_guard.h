/* Private PG17.5 pg_duckdb build only. */
#pragma once

#include "postgres.h"
#include "executor/executor.h"
#include "nodes/extensible.h"

extern bool ltap_binding;
extern bool ltap_replica_reports;
extern bool ltap_fail_after_row;
extern bool ltap_pause_after_scan;

extern const CustomScanMethods ltap_report_methods;
extern void ltap_report_init(void);
extern int ltap_requested_mode(bool duck_only);
extern bool ltap_report_allowed(Oid role);
extern Oid ltap_replica_role(const char *name);

extern void ltap_init(void);
extern Query *ltap_candidate(Query *query, int options);
#ifdef LTAP_DEFERRED
extern void ltap_require_shape(CustomScan *scan);
#endif
extern PlannedStmt *ltap_wrap(PlannedStmt *native, Query *candidate);
extern bool ltap_wrapped(QueryDesc *desc);
extern void ltap_choose(QueryDesc *desc, int flags, bool allowed, Oid role,
                        const CustomScanMethods *methods);
extern void ltap_recheck(CustomScanState *state, bool allowed);
extern void ltap_release(PlannedStmt *stmt, const CustomScanMethods *methods);

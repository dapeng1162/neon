/*
 * Private pg_duckdb adapter for one family of bounded reports on PG17.
 * The cached object is always a PG plan with the original dependencies.
 * Only the execution's private copy can become a guarded scan.
 */
#include "ltap_guard.h"

#include "access/table.h"
#include "access/xact.h"
#include "access/xlog.h"
#include "catalog/pg_am_d.h"
#include "catalog/pg_authid.h"
#include "catalog/pg_constraint.h"
#include "catalog/pg_namespace_d.h"
#include "catalog/pg_operator_d.h"
#include "catalog/pg_type_d.h"
#include "commands/extension.h"
#include "foreign/foreign.h"
#include "miscadmin.h"
#include "nodes/makefuncs.h"
#include "storage/lock.h"
#include "storage/proc.h"
#include "tcop/pquery.h"
#include "utils/acl.h"
#include "utils/builtins.h"
#include "utils/fmgroids.h"
#include "utils/fmgrprotos.h"
#include "utils/guc.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"
#include "utils/snapmgr.h"
#include "utils/syscache.h"

#if PG_VERSION_NUM != 170005
#error Review cached plan and permission handling before changing PG
#endif

static char *tenant;
static char *timeline;
static int slots;
static bool verify;
static bool pause_before_choice;
bool ltap_binding;
bool ltap_replica_reports;
bool ltap_fail_after_row;
bool ltap_pause_after_scan;

static Node *
unreachable_scan(CustomScan *scan)
{
    (void) scan;
    elog(ERROR, "LTAP candidate reached executor without routing");
    return NULL;
}

static const CustomScanMethods candidate_methods = {"LTAPCandidate", unreachable_scan};

void
ltap_init(void)
{
    RegisterCustomScanMethods(&candidate_methods);
    ltap_report_init();
    DefineCustomBoolVariable("ltap.replica_reports", "Enable replica-only Arrow reports", NULL,
                             &ltap_replica_reports, false, PGC_POSTMASTER, 0, NULL, NULL, NULL);
    DefineCustomStringVariable("ltap.tenant_id", "Expected Neon tenant", NULL,
                               &tenant, "", PGC_POSTMASTER, 0, NULL, NULL, NULL);
    DefineCustomStringVariable("ltap.timeline_id", "Expected Neon timeline", NULL,
                               &timeline, "", PGC_POSTMASTER, 0, NULL, NULL, NULL);
    DefineCustomIntVariable("ltap.slots", "Concurrent guarded reports per instance", NULL,
                            &slots, 1, 1, 4, PGC_POSTMASTER, 0, NULL, NULL, NULL);

    /* Only the isolated test driver sets these switches. */
    DefineCustomBoolVariable("ltap.verify", "Run native reference under the query snapshot", NULL,
                             &verify, false, PGC_SUSET, 0, NULL, NULL, NULL);
    DefineCustomBoolVariable("ltap.pause_before_choice", "Test barrier after snapshot acquisition", NULL,
                             &pause_before_choice, false, PGC_SUSET, 0, NULL, NULL, NULL);
    DefineCustomBoolVariable("ltap.fail_after_row", "Inject an error after one row", NULL,
                             &ltap_fail_after_row, false, PGC_SUSET, 0, NULL, NULL, NULL);
    DefineCustomBoolVariable("ltap.pause_after_scan", "Test cancellation after scan startup", NULL,
                             &ltap_pause_after_scan, false, PGC_SUSET, 0, NULL, NULL, NULL);
#ifndef LTAP_DEFERRED
    /* Never silently accept a replica reservation as an inert PG placeholder.
     * Leave all unrelated adapter settings alone. */
    static int no_shared_groups;
    const char *configured = GetConfigOption("ltap.shared_groups", true, false);
    int value;
    if (configured && (!parse_int(configured, &value, 0, NULL) || value != 0))
        elog(ERROR, "ltap.shared_groups requires ltap_replica");
    DefineCustomIntVariable("ltap.shared_groups", "Shared Arrow is unavailable in this adapter",
                            NULL, &no_shared_groups, 0, 0, 0, PGC_POSTMASTER, 0, NULL, NULL, NULL);
#endif
}

/* The standalone route has no pg_duckdb SQL objects or user metadata.
 * Check the live catalogs even when a cached plan or cursor predates DDL.
 * A missing group cannot confer privileges, even on a superuser. */
Oid
ltap_replica_role(const char *name)
{
    if (!ltap_replica_reports || !name || strcmp(name, "ltap_analytics") ||
        OidIsValid(get_extension_oid("pg_duckdb", true)) ||
        OidIsValid(get_foreign_data_wrapper_oid("duckdb", true)))
        return InvalidOid;

    HeapTuple tuple = SearchSysCache1(AUTHNAME, CStringGetDatum(name));
    if (!HeapTupleIsValid(tuple))
        return InvalidOid;
    Form_pg_authid group = (Form_pg_authid) GETSTRUCT(tuple);
    Oid role = group->rolcanlogin ? InvalidOid : group->oid;
    ReleaseSysCache(tuple);
    return OidIsValid(role) && has_privs_of_role(GetUserId(), role) ? role : InvalidOid;
}

static bool
replica(void)
{
    /* No registration on the primary. A promoted endpoint must fail closed. */
    if (!*tenant && !*timeline)
        return false;
    if (!*tenant || !*timeline || !RecoveryInProgress() || !XactReadOnly ||
        strcmp("replica", GetConfigOption("neon.compute_mode", false, false)) ||
        strcmp(tenant, GetConfigOption("neon.tenant_id", false, false)) ||
        strcmp(timeline, GetConfigOption("neon.timeline_id", false, false)))
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("invalid LTAP read endpoint")));
    return true;
}

static bool
column(Node *node, int relation, AttrNumber att)
{
    if (!IsA(node, Var))
        return false;
    Var *v = (Var *) node;
    return v->varno == relation && v->varattno == att &&
        v->vartype == INT4OID && v->varlevelsup == 0 && !v->varnullingrels;
}

/* Only built-in binary operators, including when opfuncid isn't filled yet. */
static OpExpr *
operation(Node *node, Oid function)
{
    if (!IsA(node, OpExpr))
        return NULL;
    OpExpr *op = (OpExpr *) node;
    if (op->opno >= FirstNormalObjectId || get_opcode(op->opno) != function ||
        op->opretset || list_length(op->args) != 2)
        return NULL;
    return op;
}

static bool
bound(Node *node, AttrNumber att, Oid function, int32 n)
{
    OpExpr *op = operation(node, function);
    if (!op || !column(linitial(op->args), 1, att) || !IsA(lsecond(op->args), Const))
        return false;
    Const *c = lsecond_node(Const, op->args);
    return c->consttype == INT4OID && !c->constisnull && DatumGetInt32(c->constvalue) == n;
}

static bool
bounded(TupleConstr *constraints, AttrNumber att, int32 lo, int32 hi)
{
    if (constraints)
        for (int i = 0; i < constraints->num_check; i++)
        {
            ConstrCheck *check = &constraints->check[i];
            if (!check->ccvalid)
                continue;
            Node *node = stringToNode(check->ccbin);
            if (!IsA(node, BoolExpr))
                continue;
            BoolExpr *expr = (BoolExpr *) node;
            if (expr->boolop == AND_EXPR && list_length(expr->args) == 2 &&
                bound(linitial(expr->args), att, F_INT4GE, lo) &&
                bound(lsecond(expr->args), att, F_INT4LE, hi))
                return true;
        }
    return false;
}

static bool
report_table(RangeTblEntry *rte, bool fact)
{
    static const char *const facts[] = {"id", "bucket", "amount"};
    static const char *const weights[] = {"bucket", "weight"};
    if (rte->rtekind != RTE_RELATION || rte->relkind != RELKIND_RELATION ||
        rte->securityQuals || rte->tablesample || rte->alias || !rte->perminfoindex)
        return false;

    /* Parse/cached-plan locks cover both checks, including DDL invalidation. */
    Relation rel = table_open(rte->relid, NoLock);
    Form_pg_class c = rel->rd_rel;
    TupleDesc desc = RelationGetDescr(rel);
    bool ok = c->relam == HEAP_TABLE_AM_OID && c->relpersistence == RELPERSISTENCE_PERMANENT &&
        !c->relrowsecurity && !c->relhassubclass && !c->relispartition &&
        c->relnamespace == PG_PUBLIC_NAMESPACE &&
        strcmp(RelationGetRelationName(rel), fact ? "fact" : "weights") == 0 &&
        desc->natts == (fact ? 3 : 2);

    for (int i = 0; ok && i < desc->natts; i++)
    {
        Form_pg_attribute a = TupleDescAttr(desc, i);
        ok = !a->attisdropped && a->attnotnull && a->atttypid == INT4OID &&
            !a->attgenerated && strcmp(NameStr(a->attname), (fact ? facts : weights)[i]) == 0;
    }
    if (ok)
    {
        Oid pkey;
        Bitmapset *key = get_primary_key_attnos(rte->relid, false, &pkey);
        int first = 1 - FirstLowInvalidHeapAttributeNumber;
        ok = bms_num_members(key) == (fact ? 1 : 2) && bms_is_member(first, key) &&
            (fact || bms_is_member(first + 1, key));
        bms_free(key);
    }
    if (ok && fact)
        ok = (bounded(desc->constr, 1, 1, 65536) || bounded(desc->constr, 1, 1, 4194304)) &&
            bounded(desc->constr, 3, 0, 96);
    if (ok && !fact)
        ok = bounded(desc->constr, 2, 1, 32);
    table_close(rel, NoLock);
    return ok;
}

/* Allow an optional fact.bucket >= integer or one bound int4 parameter. */
static bool
valid_filter(Node *expr)
{
    if (!expr)
        return true;
    OpExpr *op = operation(expr, F_INT4GE);
    if (!op || !column(linitial(op->args), 1, 2))
        return false;
    Node *value = lsecond(op->args);
    if (IsA(value, Const))
        return ((Const *) value)->consttype == INT4OID;
    if (!IsA(value, Param))
        return false;
    Param *p = (Param *) value;
    return p->paramkind == PARAM_EXTERN && p->paramid == 1 && p->paramtype == INT4OID;
}

static bool
valid_report(Query *q)
{
    if (q->commandType != CMD_SELECT || q->querySource != QSRC_ORIGINAL ||
        q->utilityStmt || q->hasRowSecurity || q->hasSubLinks || q->hasTargetSRFs ||
        q->rowMarks || q->cteList || q->setOperations || q->windowClause ||
        q->havingQual || q->distinctClause || q->groupingSets || q->limitOffset ||
        q->limitCount || !q->hasAggs || !q->jointree ||
        list_length(q->jointree->fromlist) != 1 || !IsA(linitial(q->jointree->fromlist), JoinExpr) ||
        list_length(q->rtable) != 3 || list_length(q->rteperminfos) != 2 ||
        list_length(q->targetList) != 2 || list_length(q->groupClause) != 1 ||
        list_length(q->sortClause) != 1 || !valid_filter(q->jointree->quals))
        return false;

    JoinExpr *join = linitial_node(JoinExpr, q->jointree->fromlist);
    if (join->jointype != JOIN_INNER || join->isNatural || join->alias || join->join_using_alias ||
        join->rtindex != 3 || !IsA(join->larg, RangeTblRef) || !IsA(join->rarg, RangeTblRef) ||
        ((RangeTblRef *) join->larg)->rtindex != 1 || ((RangeTblRef *) join->rarg)->rtindex != 2 ||
        !join->quals)
        return false;
    OpExpr *eq = operation(join->quals, F_INT4EQ);
    if (!eq || !column(linitial(eq->args), 1, 2) || !column(lsecond(eq->args), 2, 1))
        return false;

    TargetEntry *key = linitial_node(TargetEntry, q->targetList);
    TargetEntry *value = lsecond_node(TargetEntry, q->targetList);
    SortGroupClause *group = linitial_node(SortGroupClause, q->groupClause);
    SortGroupClause *sort = linitial_node(SortGroupClause, q->sortClause);
    if (key->resjunk || value->resjunk || !column((Node *) key->expr, 1, 2) ||
        !IsA(value->expr, Aggref) || group->eqop != Int4EqualOperator ||
        sort->sortop != Int4LessOperator || sort->tleSortGroupRef != key->ressortgroupref ||
        group->tleSortGroupRef != key->ressortgroupref)
        return false;

    Aggref *sum = (Aggref *) value->expr;
    if (sum->aggfnoid != F_SUM_INT4 || sum->aggfilter || sum->aggdistinct ||
        sum->aggorder || sum->aggdirectargs || list_length(sum->args) != 1)
        return false;
    OpExpr *mul = operation((Node *) linitial_node(TargetEntry, sum->args)->expr, F_INT4MUL);
    return mul && column(linitial(mul->args), 1, 3) && column(lsecond(mul->args), 2, 2) &&
        report_table(linitial_node(RangeTblEntry, q->rtable), true) &&
        report_table(lsecond_node(RangeTblEntry, q->rtable), false);
}

#ifdef LTAP_DEFERRED
void
ltap_require_shape(CustomScan *scan)
{
    if (!valid_report(linitial_node(Query, scan->custom_private)))
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("invalid LTAP report shape")));
}
#endif

Query *
ltap_candidate(Query *query, int options)
{
    if (query->commandType != CMD_SELECT || (!*tenant && !*timeline) ||
        (options & (CURSOR_OPT_SCROLL | CURSOR_OPT_HOLD)) ||
        !valid_report(query) || !replica())
        return NULL;
    /* standard_planner mutates its input. */
    return copyObject(query);
}

PlannedStmt *
ltap_wrap(PlannedStmt *native, Query *candidate)
{
    if (!candidate || native->subplans || native->rowMarks || !native->permInfos)
        return native;
    CustomScan *wrapper = makeNode(CustomScan);
    Plan *root = native->planTree;
    wrapper->methods = &candidate_methods;
    wrapper->custom_private = list_make1(candidate);
    wrapper->custom_plans = list_make1(root);
    wrapper->scan.plan.targetlist = root->targetlist;
    wrapper->scan.plan.startup_cost = root->startup_cost;
    wrapper->scan.plan.total_cost = root->total_cost;
    wrapper->scan.plan.plan_rows = root->plan_rows;
    wrapper->scan.plan.plan_width = root->plan_width;
    native->planTree = &wrapper->scan.plan;
    return native;
}

/* The only accepted projection is (int4, sum(int4)). DuckDB returns
 * HUGEINT for the latter, mapped to numeric. The validated facts, join
 * fanout and operands bound the total by 4194304 * 32 * 96 * 32.
 * Describe this shape without contacting DuckDB before InitPlan's ACL
 * check. BeginCustomScan verifies DuckDB's prepared result types.
 * The local report provider produces int8 directly. */
static void
use_scan(PlannedStmt *plan, Query *query, const CustomScanMethods *methods,
         int slot, int mode, Oid role)
{
    bool local = mode != 0;
    CustomScan *scan = makeNode(CustomScan);
    RangeTblEntry *rte = makeNode(RangeTblEntry);
    List *names = NIL;
    int varno = list_length(plan->rtable) + 1;
    scan->methods = local ? &ltap_report_methods : methods;
    /* This is the private plan of this execution. A valid role identifies
     * the standalone authority. InvalidOid denotes the registered adapter. */
    scan->custom_private = list_make5(query, makeInteger(slot), makeInteger((int) GetUserId()),
                                     makeInteger(mode), makeInteger((int) role));
    for (int i = 1; i <= 2; i++)
    {
        TargetEntry *output = copyObject(list_nth_node(TargetEntry, query->targetList, i - 1));
        Oid type = i == 1 ? INT4OID : (local ? INT8OID : NUMERICOID);
        Var *v = makeVar(varno, i, type, -1, InvalidOid, 0);
        TargetEntry *raw = makeTargetEntry((Expr *) v, i, output->resname, false);
        scan->custom_scan_tlist = lappend(scan->custom_scan_tlist, raw);
        names = lappend(names, makeString(output->resname));
        v = copyObject(v);
        v->varno = INDEX_VAR;
        output->expr = (i == 1 || local) ? (Expr *) v :
            (Expr *) makeFuncExpr(F_INT8_NUMERIC, INT8OID, list_make1(v),
                                  InvalidOid, InvalidOid, COERCE_IMPLICIT_CAST);
        scan->scan.plan.targetlist = lappend(scan->scan.plan.targetlist, output);
    }
    rte->rtekind = RTE_NAMEDTUPLESTORE;
    rte->eref = makeAlias(local ? "ltap_report" : "duckdb_scan", names);
    rte->inFromCl = true;
    plan->rtable = lappend(plan->rtable, rte);
    plan->planTree = &scan->scan.plan;
    plan->parallelModeNeeded = false;
    plan->jitFlags = 0;
}

/* Test-only receiver. Report tuples to the harness without writing them
 * to the portal's row stream or starting a second SQL statement. */
static bool
capture(TupleTableSlot *row, DestReceiver *receiver)
{
    bool a, b;
    Datum key = slot_getattr(row, 1, &a);
    Datum total = slot_getattr(row, 2, &b);

    (void) receiver;
    if (a || b)
        elog(ERROR, "unexpected NULL in LTAP reference");
    elog(NOTICE, "LTAP reference %d " INT64_FORMAT, DatumGetInt32(key), DatumGetInt64(total));
    return true;
}

static void
reference(QueryDesc *desc)
{
    DestReceiver dest = *None_Receiver;
    dest.receiveSlot = capture;
    QueryDesc *native = CreateQueryDesc(copyObject(desc->plannedstmt), desc->sourceText,
                                         desc->snapshot, desc->crosscheck_snapshot, &dest,
                                         desc->params, desc->queryEnv, 0);
    ExecutorStart(native, 0);
    if (native->estate->es_snapshot != desc->snapshot)
        elog(ERROR, "LTAP reference lost the execution snapshot");
    ExecutorRun(native, ForwardScanDirection, 0, true);
    ExecutorFinish(native);
    ExecutorEnd(native);
    FreeQueryDesc(native);
}

static LOCKTAG
admission_tag(int index)
{
    LOCKTAG tag;
    /* Cluster-wide advisory tag. SQL advisory locks use subkeys 1 and 2. */
    SET_LOCKTAG_ADVISORY(tag, InvalidOid, 0x4c544150, index, 3);
    return tag;
}

bool
ltap_wrapped(QueryDesc *desc)
{
    Plan *root = desc->plannedstmt->planTree;
    return root && IsA(root, CustomScan) && ((CustomScan *) root)->methods == &candidate_methods;
}

void
ltap_choose(QueryDesc *desc, int flags, bool allowed, Oid role, const CustomScanMethods *methods)
{
    if (!ltap_wrapped(desc))
        return;

    if (!replica() || GetActiveSnapshot() != desc->snapshot)
        elog(ERROR, "LTAP lost the read endpoint or execution snapshot");

    PlannedStmt *plan = copyObject(desc->plannedstmt);
    CustomScan *wrapper = (CustomScan *) plan->planTree;
    Query *query = linitial_node(Query, wrapper->custom_private);
    plan->planTree = linitial(wrapper->custom_plans);
    desc->plannedstmt = plan;

    if (pause_before_choice)
        DirectFunctionCall1(pg_advisory_xact_lock_int8, Int64GetDatum(331101));

    ParamListInfo params = desc->params;
    int mode = ltap_requested_mode(ltap_replica_reports);
    if (!allowed || mode < 0 || XactIsoLevel != XACT_READ_COMMITTED || IsSubTransaction() ||
        (flags & (EXEC_FLAG_BACKWARD | EXEC_FLAG_MARK)) ||
        (params && (params->paramFetch || params->numParams != 1 || params->params[0].ptype != INT4OID)) ||
        !valid_report(query) || StatementTimeout <= 0 || StatementTimeout > 60000)
    {
        elog(DEBUG1, "LTAP selected native execution");
        return;
    }

    for (int i = 0; i < slots; i++)
    {
        LOCKTAG tag = admission_tag(i);
        if (LockAcquire(&tag, ExclusiveLock, false, true) == LOCKACQUIRE_NOT_AVAIL)
            continue;
        if (verify && !(flags & EXEC_FLAG_EXPLAIN_ONLY))
            reference(desc);
        use_scan(plan, query, methods, i, mode, role);
        return;
    }
    elog(NOTICE, "LTAP native fallback: no available slot");
}

/* DECLARE can be separated from FETCH by SET ROLE or SET. Recheck before
 * the engine starts and before returning any further rows from a portal.
 * Once BeginCustomScan has run, even a policy change is a hard error. */
void
ltap_recheck(CustomScanState *state, bool allowed)
{
    CustomScan *scan = castNode(CustomScan, state->ss.ps.plan);
    Oid user = (Oid) intVal(lthird(scan->custom_private));

    if (GetUserId() != user || !allowed)
        ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
                        errmsg("LTAP execution role changed")));
    if (!replica() || StatementTimeout <= 0 || StatementTimeout > 60000 ||
        GetActiveSnapshot() != state->ss.ps.state->es_snapshot)
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("invalid LTAP execution context")));
}

/* Release on normal completion, including a portal close. The lock is
 * transaction-owned, so ERROR and backend exit also release it. */
void
ltap_release(PlannedStmt *stmt, const CustomScanMethods *methods)
{
    Plan *plan = stmt->planTree;
    if (plan && IsA(plan, CustomScan) &&
        (((CustomScan *) plan)->methods == methods ||
         ((CustomScan *) plan)->methods == &ltap_report_methods))
    {
        CustomScan *scan = (CustomScan *) plan;
        LOCKTAG tag = admission_tag(intVal(lsecond(scan->custom_private)));
        LockRelease(&tag, ExclusiveLock, false);
    }
}

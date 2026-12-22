/* Execution of the integer join admitted by ltap_guard.c, private PG17.5 only. */
#include "ltap_guard.h"
#include "ltap_cache.h"
#include "ltap_engine.h"

#include "access/table.h"
#include "access/tableam.h"
#include "access/xact.h"
#include "common/hashfn.h"
#include "miscadmin.h"
#include "storage/ipc.h"
#include "utils/fmgrprotos.h"
#include "utils/guc.h"
#include "utils/memutils.h"

enum ReportMode
{
    GUARD = 0,
    ROW_JOIN,
    PREAGG,
    ARROW,
    DELTA,
    DUCK_JOIN,
    DUCK_PREAGG,
    DUCK_DELTA,
    DUCK_REUSE
};

static int report_mode;
static bool pause_after_submit;
static const struct config_enum_entry modes[] = {
    {"guard", GUARD, false},
    {"join", ROW_JOIN, false},
    {"preagg", PREAGG, false},
    {"arrow", ARROW, false},
    {"delta", DELTA, false},
    {"duck_join", DUCK_JOIN, false},
    {"duck_preagg", DUCK_PREAGG, false},
    {"duck_delta", DUCK_DELTA, false},
    {"duck_reuse", DUCK_REUSE, false},
    {NULL, 0, false}
};

/* A weight is in [1,32] and unique per bucket, so its bit identifies
 * exactly one matching row. Zero amounts must still produce a group. */
typedef struct Bucket
{
    int64 sum;
    int32 key;
    uint32 mask;
    int32 weight_sum;
    bool matched;
    uint8 status;
} Bucket;

/* Bound the table to 2^20 slots, including when simplehash wants to
 * expand early due to clustering. Reject the first excess distinct key. */
#define MAX_GROUPS 524288
#define SH_PREFIX buckets
#define SH_ELEMENT_TYPE Bucket
#define SH_KEY_TYPE int32
#define SH_KEY key
#define SH_HASH_KEY(tb, key) murmurhash32((uint32) (key))
#define SH_EQUAL(tb, a, b) ((a) == (b))
#define SH_GROW_MIN_FILLFACTOR 0.6
#define SH_SCOPE static inline
#define SH_DECLARE
#define SH_DEFINE
#include "lib/simplehash.h"

typedef struct Accumulator
{
    buckets_hash *groups;
    int32 lower;
    bool empty;
    bool row_join;
    int facts;
    int products;
} Accumulator;

typedef struct ReportState
{
    CustomScanState css;
    enum ReportMode mode;
    Oid role;
    ReportRow *rows;
    int count;
    int pos;
} ReportState;

/* Resolve the threshold in the executing portal, never a shared plan. */
static void
read_filter(Accumulator *acc, Query *query, ParamListInfo params)
{
    Node *expr = query->jointree->quals;
    acc->lower = PG_INT32_MIN;
    if (!expr)
        return;
    Node *value = lsecond(castNode(OpExpr, expr)->args);
    if (IsA(value, Const))
    {
        Const *c = (Const *) value;
        acc->empty = c->constisnull;
        acc->lower = DatumGetInt32(c->constvalue);
    }
    else
    {
        if (!params || params->numParams != 1 || params->paramFetch ||
            params->params[0].ptype != INT4OID)
            elog(ERROR, "missing LTAP int4 parameter");
        acc->empty = params->params[0].isnull;
        acc->lower = DatumGetInt32(params->params[0].value);
    }
}

static inline void
add_weight(Accumulator *acc, int32 key, int32 weight)
{
    bool found;
    Bucket *group = buckets_insert(acc->groups, key, &found);
    if (!found)
    {
        if (acc->groups->members > MAX_GROUPS)
            ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                            errmsg("LTAP weight group limit exceeded")));
        group->mask = 0;
        group->weight_sum = 0;
        group->sum = 0;
        group->matched = false;
    }
    if (weight < 1 || weight > 32)
        elog(ERROR, "unexpected LTAP weight");
    uint32 bit = ((uint32) 1) << (weight - 1);
    if (group->mask & bit)
        elog(ERROR, "duplicate LTAP weight");
    group->mask |= bit;
    group->weight_sum += weight;
}

static inline void
add_fact(Accumulator *acc, int32 key, int32 amount)
{
    if ((acc->facts++ & 4095) == 0)
        CHECK_FOR_INTERRUPTS();
    if (acc->empty || key < acc->lower)
        return;
    Bucket *group = buckets_lookup(acc->groups, key);
    if (!group)
        return;

    group->matched = true;
    if (acc->row_join)
    {
        /* Paired control, evaluating every matching product. */
        for (uint32 bits = group->mask; bits; bits &= bits - 1)
        {
            group->sum += amount * (1 + pg_rightmost_one_pos32(bits));
            acc->products++;
        }
    }
    else
        group->sum += amount;
}

static void
consume_batch(void *arg, const int32 *keys, const int32 *amounts, int count)
{
    for (int i = 0; i < count; i++)
        add_fact(arg, keys[i], amounts[i]);
}

/* Both validated tables end in two non-null int4 inputs. */
static void
stream(Accumulator *acc, Relation rel, Snapshot snapshot, bool fact)
{
    TableScanDesc scan = table_beginscan(rel, snapshot, 0, NULL);
    TupleTableSlot *slot = table_slot_create(rel, NULL);
    int first = fact ? 1 : 0;
    while (table_scan_getnextslot(scan, ForwardScanDirection, slot))
    {
        slot_getallattrs(slot);
        if (slot->tts_isnull[first] || slot->tts_isnull[first + 1])
            elog(ERROR, "unexpected NULL in LTAP input");
        int32 key = DatumGetInt32(slot->tts_values[first]);
        int32 value = DatumGetInt32(slot->tts_values[first + 1]);
        if (fact)
            add_fact(acc, key, value);
        else
            add_weight(acc, key, value);
    }
    ExecDropSingleTupleTableSlot(slot);
    table_endscan(scan);
}

static int
by_bucket(const void *a, const void *b, void *arg)
{
    int32 ka = ((const ReportRow *) a)->key;
    int32 kb = ((const ReportRow *) b)->key;
    (void) arg;
    return (ka > kb) - (ka < kb);
}

/* Cached batches retain their original size. A private scan on a cache
 * miss packs up to 32K rows at a time. No pointers escape this report. */
#define PRIVATE_BATCH_ROWS 32768
#define MAX_FACT_ROWS 4194304

typedef struct EngineInput
{
    LtapColumns *first;
    LtapColumns *last;
    int rows;
    int limit;
} EngineInput;

static void
collect_batch(void *arg, const int32 *keys, const int32 *values, int count)
{
    EngineInput *input = arg;
    if (count == 0)
        return;
    if (count < 0 || count > input->limit - input->rows)
        ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                        errmsg("LTAP DuckDB input row limit exceeded")));
    LtapColumns *batch = palloc(sizeof(*batch));
    *batch = (LtapColumns) {keys, values, count, NULL};
    if (input->last)
        input->last->next = batch;
    else
        input->first = batch;
    input->last = batch;
    input->rows += count;
}

static void
collect_heap(EngineInput *input, Relation rel, Snapshot snapshot, int first)
{
    TableScanDesc scan = table_beginscan(rel, snapshot, 0, NULL);
    TupleTableSlot *slot = table_slot_create(rel, NULL);
    int32 *keys = NULL;
    int32 *values = NULL;
    int count = 0;
    while (table_scan_getnextslot(scan, ForwardScanDirection, slot))
    {
        if (count == 0)
        {
            CHECK_FOR_INTERRUPTS();
            if (input->rows == input->limit)
                ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                                errmsg("LTAP DuckDB input row limit exceeded")));
            keys = palloc_array(int32, PRIVATE_BATCH_ROWS);
            values = palloc_array(int32, PRIVATE_BATCH_ROWS);
        }
        slot_getallattrs(slot);
        if (slot->tts_isnull[first] || slot->tts_isnull[first + 1])
            elog(ERROR, "unexpected NULL in LTAP DuckDB input");
        keys[count] = DatumGetInt32(slot->tts_values[first]);
        values[count] = DatumGetInt32(slot->tts_values[first + 1]);
        if (++count == PRIVATE_BATCH_ROWS)
        {
            collect_batch(input, keys, values, count);
            count = 0;
        }
    }
    collect_batch(input, keys, values, count);
    ExecDropSingleTupleTableSlot(slot);
    table_endscan(scan);
}

/* The postmaster only registers GUCs. Arm the teardown callbacks in a
 * reporting backend before it can retain its first DuckDB instance. */
static void
engine_exit(int code, Datum arg)
{
    (void) code;
    (void) arg;
    ltap_engine_discard();
}

static void
engine_xact(XactEvent event, void *arg)
{
    (void) arg;
    if (event == XACT_EVENT_ABORT)
        ltap_engine_discard();
}

static void
engine_subxact(SubXactEvent event, SubTransactionId subid, SubTransactionId parent, void *arg)
{
    (void) subid;
    (void) parent;
    (void) arg;
    if (event == SUBXACT_EVENT_ABORT_SUB)
        ltap_engine_discard();
}

static void
register_cleanup(void)
{
    static bool registered;
    if (registered)
        return;
    before_shmem_exit(engine_exit, (Datum) 0);
    RegisterXactCallback(engine_xact, NULL);
    RegisterSubXactCallback(engine_subxact, NULL);
    registered = true;
}

static void
run_engine(ReportState *state, Query *query, Snapshot snapshot, Accumulator *acc,
           LtapStats *stats, bool trace)
{
    EngineInput weights = {.limit = MAX_GROUPS};
    EngineInput facts = {.limit = MAX_FACT_ROWS};
    bool reuse = state->mode == DUCK_REUSE;
    bool partial = state->mode == DUCK_DELTA || reuse;
    LtapResult result = {0};
#ifdef LTAP_DEFERRED
    /* A startup-wide reservation must not accumulate idle per-session
     * engines, even for a previously prepared duck_reuse portal. */
    if (ltap_shared_enabled())
        reuse = false;
#endif
    if (reuse)
        register_cleanup();
    MemoryContext portal = CurrentMemoryContext;
    MemoryContext inputs = AllocSetContextCreate(portal, "LTAP DuckDB inputs",
                                                 ALLOCSET_DEFAULT_SIZES);
    MemoryContextSwitchTo(inputs);
    Relation rel = table_open(lsecond_node(RangeTblEntry, query->rtable)->relid, NoLock);
    collect_heap(&weights, rel, snapshot, 0);
    table_close(rel, NoLock);
    rel = table_open(linitial_node(RangeTblEntry, query->rtable)->relid, NoLock);
    if (!ltap_cached_scan(rel, snapshot, state->role, partial, partial,
                          collect_batch, &facts, stats))
        collect_heap(&facts, rel, snapshot, 1);
    table_close(rel, NoLock);

    /* Only result rows survive into the next FETCH. The group count is
     * bounded by both the fact count and the number of weight rows. */
    MemoryContextSwitchTo(portal);
    result.capacity = Min(weights.rows, facts.rows);
    result.rows = palloc_array(ReportRow, Max(result.capacity, 1));
    CHECK_FOR_INTERRUPTS();
    LtapRequest request = {
        .facts = facts.first,
        .weights = weights.first,
        .lower = acc->lower,
        .empty = acc->empty,
        .preaggregate = state->mode != DUCK_JOIN,
        .reuse = reuse,
        .user = GetUserId(),
        .authority = state->role,
        .pause_after_submit = pause_after_submit,
    };
    int ok = ltap_engine_run(&request, &result);
    MemoryContextDelete(inputs);
    if (pause_after_submit && result.interrupted)
        elog(NOTICE, "LTAP interrupted DuckDB after submit");
    CHECK_FOR_INTERRUPTS();
    if (!ok)
        elog(ERROR, "LTAP DuckDB failed: %s", result.error);
    state->rows = result.rows;
    state->count = result.count;
    acc->facts = facts.rows;
    acc->products = result.join_rows;
    if (trace)
    {
        elog(NOTICE, "LTAP instance reused=%d kept=%d init_ns=" INT64_FORMAT
             " idle_bytes=" INT64_FORMAT,
             result.reused, result.kept, result.init_ns, result.idle_bytes);
        elog(NOTICE, "LTAP DuckDB mode=%s fact_rows=%d fact_batches=%d "
             "weight_rows=%d weight_batches=%d join_rows=%d",
             modes[state->mode].name, result.fact_rows, result.fact_batches,
             result.weight_rows, result.weight_batches, result.join_rows);
    }
}

static void
run_control(ReportState *state, Query *query, Snapshot snapshot,
            Accumulator *acc, LtapStats *stats)
{
    buckets_iterator iter;
    Bucket *group;

    acc->groups = buckets_create(CurrentMemoryContext, 128, NULL);
    /* PG holds the original relation locks and InitPlan checked the ACLs. */
    Relation weights = table_open(lsecond_node(RangeTblEntry, query->rtable)->relid, NoLock);
    stream(acc, weights, snapshot, false);
    table_close(weights, NoLock);

    Relation fact = table_open(linitial_node(RangeTblEntry, query->rtable)->relid, NoLock);
    bool cached = state->mode == ARROW || state->mode == DELTA;
    if (!cached || !ltap_cached_scan(fact, snapshot, state->role, state->mode == DELTA, false,
                                     consume_batch, acc, stats))
    {
        if (cached)
            stats->action = "bypass";
        stream(acc, fact, snapshot, true);
    }
    table_close(fact, NoLock);

    /* Only copied, sorted results survive across FETCH. The largest sum is
     * 4194304 * 96 * (1 + ... + 32), well within signed int8. */
    state->rows = palloc_array(ReportRow, Max(acc->groups->members, 1));
    buckets_start_iterate(acc->groups, &iter);
    while ((group = buckets_iterate(acc->groups, &iter)) != NULL)
    {
        CHECK_FOR_INTERRUPTS();
        if (!group->matched)
            continue;
        ReportRow *row = &state->rows[state->count++];
        row->key = group->key;
        row->total = group->sum;
        if (!acc->row_join)
        {
            row->total *= group->weight_sum;
            acc->products++;
        }
    }
    buckets_destroy(acc->groups);
    qsort_interruptible(state->rows, state->count, sizeof(ReportRow), by_bucket, NULL);
}

static void
run_report(ReportState *state)
{
    CustomScan *scan = castNode(CustomScan, state->css.ss.ps.plan);
    Query *query = linitial_node(Query, scan->custom_private);
    EState *estate = state->css.ss.ps.state;
    LtapStats stats = {.action = "stream"};
    Accumulator acc = {.row_join = state->mode == ROW_JOIN};
    bool trace = strcmp(GetConfigOption("duckdb.log_pg_explain", false, false), "on") == 0;

    read_filter(&acc, query, estate->es_param_list_info);
    if (state->mode >= DUCK_JOIN)
        run_engine(state, query, estate->es_snapshot, &acc, &stats, trace);
    else
        run_control(state, query, estate->es_snapshot, &acc, &stats);
    if (ltap_pause_after_scan)
        DirectFunctionCall1(pg_advisory_xact_lock_int8, Int64GetDatum(331102));
#ifdef LTAP_DEFERRED
    if (trace && ltap_shared_enabled())
        elog(NOTICE, "LTAP shared generation=" UINT64_FORMAT " saved=%d evicted=%d",
             stats.generation, stats.saved, stats.evicted);
#endif
    if (trace)
        elog(NOTICE, "LTAP report mode=%s action=%s groups=%d refreshed=%d batches=%d "
             "max_batch=%d events=%d facts=%d products=%d",
             modes[state->mode].name, stats.action, stats.groups, stats.refreshed,
             stats.batches, stats.max_batch, stats.events, acc.facts, acc.products);
}

static void
begin_report(CustomScanState *node, EState *estate, int flags)
{
    (void) estate;
    (void) flags;
    CustomScan *scan = castNode(CustomScan, node->ss.ps.plan);
    ReportState *state = (ReportState *) node;
    state->mode = intVal(lfourth(scan->custom_private));
    state->role = (Oid) intVal(llast(scan->custom_private));
}

static TupleTableSlot *
next_report(CustomScanState *node)
{
    ReportState *state = (ReportState *) node;
    TupleTableSlot *slot = ExecClearTuple(node->ss.ss_ScanTupleSlot);
    ltap_recheck(node, ltap_report_allowed(state->role));
    if (!state->rows)
    {
        MemoryContext old = MemoryContextSwitchTo(node->ss.ps.state->es_query_cxt);
        run_report(state);
        MemoryContextSwitchTo(old);
    }
    if (state->pos == 1 && ltap_fail_after_row)
        elog(ERROR, "LTAP injected error after one row");
    if (state->pos == state->count)
        return slot;
    ReportRow *row = &state->rows[state->pos++];
    slot->tts_values[0] = Int32GetDatum(row->key);
    slot->tts_values[1] = Int64GetDatum(row->total);
    slot->tts_isnull[0] = slot->tts_isnull[1] = false;
    return ExecStoreVirtualTuple(slot);
}

static void
end_report(CustomScanState *node)
{
    ExecClearTuple(node->ss.ss_ScanTupleSlot);
}

static void
rescan_report(CustomScanState *node)
{
    (void) node;
    elog(ERROR, "unexpected rescan of top-level LTAP report");
}

static const CustomExecMethods exec_methods = {
    .CustomName = "LTAPReport",
    .BeginCustomScan = begin_report,
    .ExecCustomScan = next_report,
    .EndCustomScan = end_report,
    .ReScanCustomScan = rescan_report,
};

static Node *
create_report(CustomScan *scan)
{
    (void) scan;
    ReportState *state = palloc0(sizeof(ReportState));
    NodeSetTag(&state->css, T_CustomScanState);
    state->css.methods = &exec_methods;
    return (Node *) state;
}

const CustomScanMethods ltap_report_methods = {"LTAPReport", create_report};

void
ltap_report_init(void)
{
    RegisterCustomScanMethods(&ltap_report_methods);
    DefineCustomEnumVariable("ltap.report_mode", "Guarded report execution strategy", NULL,
                             &report_mode, GUARD, modes, PGC_USERSET, 0, NULL, NULL, NULL);
    DefineCustomBoolVariable("ltap.pause_after_submit", "Wait for cancellation inside DuckDB", NULL,
                             &pause_after_submit, false, PGC_SUSET, 0, NULL, NULL, NULL);
    ltap_cache_init();
}

/* Negative means native PG. Only the registered adapter can select the
 * general DuckDBScan (zero) or the C controls. */
int
ltap_requested_mode(bool duck_only)
{
    if (report_mode != DUCK_REUSE)
        ltap_engine_discard();
    if (duck_only && report_mode != DUCK_JOIN && report_mode != DUCK_PREAGG &&
        report_mode != DUCK_DELTA && report_mode != DUCK_REUSE)
        return -1;
    return report_mode;
}

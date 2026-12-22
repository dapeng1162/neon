/* Execution of the integer join admitted by ltap_guard.c, private PG17.5 only. */
#include "ltap_guard.h"
#include "ltap_cache.h"

#include "access/table.h"
#include "access/tableam.h"
#include "common/hashfn.h"
#include "miscadmin.h"
#include "utils/fmgrprotos.h"
#include "utils/guc.h"

enum ReportMode
{
    GUARD,
    ROW_JOIN,
    PREAGG,
    ARROW,
    DELTA
};

static int report_mode;
static const struct config_enum_entry modes[] = {
    {"guard", GUARD, false},
    {"join", ROW_JOIN, false},
    {"preagg", PREAGG, false},
    {"arrow", ARROW, false},
    {"delta", DELTA, false},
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

typedef struct ReportRow
{
    int32 key;
    int64 total;
} ReportRow;

typedef struct ReportState
{
    CustomScanState css;
    enum ReportMode mode;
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

static void
run_report(ReportState *state)
{
    CustomScan *scan = castNode(CustomScan, state->css.ss.ps.plan);
    Query *query = linitial_node(Query, scan->custom_private);
    EState *estate = state->css.ss.ps.state;
    Snapshot snapshot = estate->es_snapshot;
    LtapStats stats = {.action = "stream"};
    Accumulator acc = {.row_join = state->mode == ROW_JOIN};
    buckets_iterator iter;
    Bucket *group;

    read_filter(&acc, query, estate->es_param_list_info);
    acc.groups = buckets_create(CurrentMemoryContext, 128, NULL);
    /* PG holds the original relation locks and InitPlan checked the ACLs. */
    Relation weights = table_open(lsecond_node(RangeTblEntry, query->rtable)->relid, NoLock);
    stream(&acc, weights, snapshot, false);
    table_close(weights, NoLock);

    Relation fact = table_open(linitial_node(RangeTblEntry, query->rtable)->relid, NoLock);
    bool cached = state->mode == ARROW || state->mode == DELTA;
    if (!cached || !ltap_cached_scan(fact, snapshot, state->mode == DELTA,
                                     consume_batch, &acc, &stats))
    {
        if (cached)
            stats.action = "bypass";
        stream(&acc, fact, snapshot, true);
    }
    table_close(fact, NoLock);
    if (ltap_pause_after_scan)
        DirectFunctionCall1(pg_advisory_xact_lock_int8, Int64GetDatum(331102));

    /* Only copied, sorted results survive across FETCH. The largest sum is
     * 4194304 * 96 * (1 + ... + 32), well within signed int8. */
    state->rows = palloc_array(ReportRow, Max(acc.groups->members, 1));
    buckets_start_iterate(acc.groups, &iter);
    while ((group = buckets_iterate(acc.groups, &iter)) != NULL)
    {
        CHECK_FOR_INTERRUPTS();
        if (!group->matched)
            continue;
        ReportRow *row = &state->rows[state->count++];
        row->key = group->key;
        row->total = group->sum;
        if (!acc.row_join)
        {
            row->total *= group->weight_sum;
            acc.products++;
        }
    }
    buckets_destroy(acc.groups);
    qsort_interruptible(state->rows, state->count, sizeof(ReportRow), by_bucket, NULL);

    if (strcmp(GetConfigOption("duckdb.log_pg_explain", false, false), "on") == 0)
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
    /* Freeze the chosen mode at ExecutorStart, including for DECLARE. */
    ((ReportState *) node)->mode = report_mode;
}

static TupleTableSlot *
next_report(CustomScanState *node)
{
    ReportState *state = (ReportState *) node;
    TupleTableSlot *slot = ExecClearTuple(node->ss.ss_ScanTupleSlot);
    ltap_recheck(node, ltap_report_allowed());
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
    ltap_cache_init();
}

bool
ltap_report_enabled(void)
{
    return report_mode != GUARD;
}

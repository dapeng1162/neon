/* PG17.5 replica-local Arrow batches for the guarded fact heap. */
#include "ltap_cache.h"

#include "access/heapam.h"
#include "access/tableam.h"
#include "access/transam.h"
#include "access/xlogutils.h"
#include "miscadmin.h"
#include "storage/ipc.h"
#include "storage/lwlock.h"
#include "storage/shmem.h"
#include "storage/spin.h"
#include "utils/fmgrprotos.h"
#include "utils/guc.h"
#include "utils/inval.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/syscache.h"

#if PG_VERSION_NUM != 170005 || BLCKSZ != 8192
#error Review heap redo coverage and cache bounds before changing PG
#endif

/* Up to 256 MiB of heap, under 74 MiB of int32 buffers per backend. */
#define GROUP_BLOCKS 128
#define GROUP_CAPACITY (GROUP_BLOCKS * MaxHeapTuplesPerPage)
#define MAX_CACHE_GROUPS 256

/* A position ahead of the clean fence always includes every group
 * touched since that fence, even after a commit with no heap WAL. */
typedef struct PageCursor
{
    RelFileLocator locator;
    BlockNumber blocks;
    FullTransactionId next;
    uint64 position;
    bool pending[MAX_CACHE_GROUPS];
} PageCursor;

#ifdef LTAP_DEFERRED
#define SHARED_NAME "LTAP shared Arrow"

typedef struct CatalogVersion
{
    TransactionId xmin;
    ItemPointerData tid;
} CatalogVersion;

typedef struct SharedKey
{
    char tenant[33];
    char timeline[33];
    Oid database;
    Oid user;
    Oid authority;
    Oid relation;
    CatalogVersion catalog[4]; /* pg_class and the three pg_attribute rows */
} SharedKey;

typedef struct SharedHeader
{
    uint64 generation; /* zero at restart, never allowed to wrap */
    SharedKey key;
    PageCursor cursor;
    uint16 counts[LTAP_MAX_SHARED_GROUPS];
} SharedHeader;

typedef struct SharedGroup
{
    int32 buckets[GROUP_CAPACITY];
    int32 amounts[GROUP_CAPACITY];
} SharedGroup;

/* Only scalar metadata, counts and fixed-width Arrow buffers are shared.
 * All Arrow descriptors, callbacks and engine inputs are backend-owned. */
typedef struct SharedImage
{
    SharedHeader header;
    SharedGroup groups[FLEXIBLE_ARRAY_MEMBER];
} SharedImage;

StaticAssertDecl(LTAP_MAX_SHARED_GROUPS <= MAX_CACHE_GROUPS, "shared pending array too small");
StaticAssertDecl(GROUP_CAPACITY <= PG_UINT16_MAX, "shared group count too small");
StaticAssertDecl(sizeof(SharedGroup) == 297984, "review LTAP shared memory limits");
StaticAssertDecl(offsetof(SharedImage, groups) <= 1024, "review LTAP metadata size");

static int shared_groups;
static bool pause_before_copy;
static bool pause_before_publish;
static SharedImage *shared;
static LWLock *image_lock;

bool
ltap_shared_enabled(void)
{
    return shared_groups > 0;
}

static Size
shared_size(void)
{
    return offsetof(SharedImage, groups) + shared_groups * sizeof(SharedGroup);
}
#endif

typedef struct PageChange
{
    RelFileLocator locator;
    BlockNumber block;
} PageChange;

/* Only startup appends. Each cache image tracks its first unread position. */
typedef struct PageRing
{
    slock_t lock;
    uint64 head;
    PageChange changes[FLEXIBLE_ARRAY_MEMBER];
} PageRing;

static PageRing *ring;
static int page_slots;
static bool track_pages;
static bool fail_refresh;
static shmem_request_hook_type previous_request;
static shmem_startup_hook_type previous_startup;
static bool (*previous_filter)(XLogReaderState *, uint8);

static Size
ring_size(void)
{
    return offsetof(PageRing, changes) + page_slots * sizeof(PageChange);
}

static void
request_ring(void)
{
    if (previous_request)
        previous_request();
    RequestAddinShmemSpace(ring_size());
#ifdef LTAP_DEFERRED
    if (ltap_shared_enabled())
    {
        RequestAddinShmemSpace(shared_size());
        RequestNamedLWLockTranche(SHARED_NAME, 1);
    }
#endif
}

static void
start_ring(void)
{
    bool found;
    if (previous_startup)
        previous_startup();
    LWLockAcquire(AddinShmemInitLock, LW_EXCLUSIVE);
    ring = ShmemInitStruct("LTAP replay pages", ring_size(), &found);
    if (!found)
    {
        SpinLockInit(&ring->lock);
        ring->head = 0;
    }
#ifdef LTAP_DEFERRED
    if (ltap_shared_enabled())
    {
        shared = ShmemInitStruct(SHARED_NAME, shared_size(), &found);
        if (!found)
            memset(&shared->header, 0, sizeof(shared->header));
        image_lock = &GetNamedLWLockTranche(SHARED_NAME)[0].lock;
    }
#endif
    LWLockRelease(AddinShmemInitLock);
}

/* Neon installs its filter later in smgrinit(), calling this one before
 * its shared-buffer and LFC shortcuts. Never change the redo decision. */
static bool
record_page(XLogReaderState *record, uint8 block_id)
{
    PageChange change;
    ForkNumber forknum;
    XLogRecGetBlockTag(record, block_id, &change.locator, &forknum, &change.block);
    if (forknum == MAIN_FORKNUM && AmStartupProcess())
    {
        SpinLockAcquire(&ring->lock);
        if (ring->head != PG_UINT64_MAX)
        {
            ring->changes[ring->head % page_slots] = change;
            ring->head++;
        }
        SpinLockRelease(&ring->lock);
    }
    return previous_filter && previous_filter(record, block_id);
}

void
ltap_cache_init(void)
{
    DefineCustomBoolVariable("ltap.track_pages", "Track replay pages on this replica", NULL,
                             &track_pages, false, PGC_POSTMASTER, 0, NULL, NULL, NULL);
    DefineCustomIntVariable("ltap.page_slots", "Capacity of the replay page ring", NULL,
                            &page_slots, 65536, 16, 65536, PGC_POSTMASTER, 0, NULL, NULL, NULL);
    DefineCustomBoolVariable("ltap.fail_refresh", "Fail while rebuilding a cache group", NULL,
                             &fail_refresh, false, PGC_SUSET, 0, NULL, NULL, NULL);
#ifdef LTAP_DEFERRED
    DefineCustomIntVariable("ltap.shared_groups", "Replica-wide capacity in Arrow groups", NULL,
                            &shared_groups, 0, 0, LTAP_MAX_SHARED_GROUPS,
                            PGC_POSTMASTER, 0, NULL, NULL, NULL);
    DefineCustomBoolVariable("ltap.pause_before_copy", "Test barrier before shared payload reads",
                             NULL, &pause_before_copy, false, PGC_SUSET, 0, NULL, NULL, NULL);
    DefineCustomBoolVariable("ltap.pause_before_publish", "Test barrier before shared publication",
                             NULL, &pause_before_publish, false, PGC_SUSET, 0, NULL, NULL, NULL);
    if (ltap_shared_enabled() && !track_pages)
        elog(ERROR, "ltap.shared_groups requires ltap.track_pages");
#endif
    if (track_pages)
    {
        previous_request = shmem_request_hook;
        shmem_request_hook = request_ring;
        previous_startup = shmem_startup_hook;
        shmem_startup_hook = start_ring;
        previous_filter = redo_read_buffer_filter;
        redo_read_buffer_filter = record_page;
    }
}

/* Reject an uncertain statement before consuming or retiring any events.
 * PG17 ApplyWalRecord advances nextXid past the record XID before redo.
 * Reading nextXid AFTER the ring head covers every XID in that prefix.
 * A clean snapshot at this exact frontier includes all resolved changes
 * through the prefix. Every later reference stays in the ring, even if
 * replay advances during a scan. A delayed FETCH cannot move the fence. */
static bool
capture_prefix(Snapshot snapshot, uint64 *head, FullTransactionId *next)
{
    if (!ring || snapshot->snapshot_type != SNAPSHOT_MVCC || !snapshot->takenDuringRecovery ||
        snapshot->suboverflowed || snapshot->xcnt ||
        !TransactionIdIsNormal(snapshot->xmin) || !TransactionIdIsNormal(snapshot->xmax))
        return false;

    /* The other overflow policies can omit outstanding XIDs on startup. */
    const char *policy = GetConfigOption("neon.running_xacts_overflow_policy", true, false);
    if (!policy || strcmp(policy, "wait"))
        return false;

    SpinLockAcquire(&ring->lock);
    *head = ring->head;
    SpinLockRelease(&ring->lock);
    *next = ReadNextFullTransactionId();
    return *head != 0 && *head != PG_UINT64_MAX;
}

/* Only this condition permits publication. During recovery PG places
 * outstanding XIDs below xmax in subxip, including top-level transactions. */
static bool
clean_prefix(Snapshot snapshot, FullTransactionId next)
{
    return !snapshot->subxcnt && snapshot->xmin == snapshot->xmax &&
        snapshot->xmax == XidFromFullTransactionId(next);
}

/* The database is part of the locator. The guard fixes the endpoint and
 * validates the schema and access to both columns on every execution. */
static struct
{
    MemoryContext context;
    bool valid;
    bool invalidated;
    Oid role;
    Oid relation;
    PageCursor cursor;
    LtapBatch *groups[MAX_CACHE_GROUPS];
} image;

static void
invalidate_image(Datum arg, Oid relation)
{
    (void) arg;
    if (!OidIsValid(relation) || relation == image.relation)
        image.invalidated = true;
}

/* Copy a bounded, contiguous slice at a time. Check the live head under
 * the same lock as each copy in case startup has lapped this reader. */
static bool
changed_groups(const PageCursor *cursor, uint64 head, bool *dirty, int *events)
{
    uint64 pos = cursor->position;
    while (pos < head)
    {
        PageChange slice[8];
        int start = pos % page_slots;
        int count = Min(head - pos, lengthof(slice));
        count = Min(count, page_slots - start);
        CHECK_FOR_INTERRUPTS();
        SpinLockAcquire(&ring->lock);
        if (ring->head - pos > (uint64) page_slots)
        {
            SpinLockRelease(&ring->lock);
            *events = 0;
            return false;
        }
        memcpy(slice, &ring->changes[start], count * sizeof(PageChange));
        SpinLockRelease(&ring->lock);

        for (int i = 0; i < count; i++)
        {
            if (RelFileLocatorEquals(slice[i].locator, cursor->locator))
            {
                (*events)++;
                /* Newly allocated blocks are covered by the growth check. */
                if (slice[i].block < cursor->blocks)
                    dirty[slice[i].block / GROUP_BLOCKS] = true;
            }
        }
        pos += count;
    }
    return true;
}

static void
fill_group(Relation fact, Snapshot snapshot, int group, BlockNumber blocks, LtapBatch *batch)
{
    BlockNumber first = group * GROUP_BLOCKS;
    int count = 0;
    int32 *buckets;
    int32 *amounts;
    ltap_batch_write(batch, &buckets, &amounts);

    TableScanDesc scan = table_beginscan_strat(fact, snapshot, 0, NULL, true, false);
    heap_setscanlimits(scan, first, Min(blocks - first, GROUP_BLOCKS));
    TupleTableSlot *slot = table_slot_create(fact, NULL);
    while (table_scan_getnextslot(scan, ForwardScanDirection, slot))
    {
        slot_getallattrs(slot);
        if (count >= GROUP_CAPACITY || slot->tts_isnull[1] || slot->tts_isnull[2])
            elog(ERROR, "unexpected LTAP Arrow input");
        buckets[count] = DatumGetInt32(slot->tts_values[1]);
        amounts[count] = DatumGetInt32(slot->tts_values[2]);
        count++;
    }
    ExecDropSingleTupleTableSlot(slot);
    table_endscan(scan);
    ltap_batch_seal(batch, count);
}

typedef struct GroupScan
{
    uint64 head;
    FullTransactionId next;
    BlockNumber blocks;
    bool clean;
    bool all;
    bool dirty[MAX_CACHE_GROUPS];
} GroupScan;

static void
advance_cursor(PageCursor *cursor, const GroupScan *scan)
{
    if (scan->clean)
    {
        cursor->blocks = scan->blocks;
        cursor->next = scan->next;
        memset(cursor->pending, 0, sizeof(cursor->pending));
    }
    else
        memcpy(cursor->pending, scan->dirty, sizeof(cursor->pending));
    cursor->position = scan->head;
}

#ifdef LTAP_DEFERRED
static bool
shared_key(Relation fact, Oid authority, SharedKey *key)
{
    const char *tenant = GetConfigOption("neon.tenant_id", false, false);
    const char *timeline = GetConfigOption("neon.timeline_id", false, false);
    if (strlen(tenant) != 32 || strlen(timeline) != 32 || !OidIsValid(authority))
        return false;
    memcpy(key->tenant, tenant, sizeof(key->tenant));
    memcpy(key->timeline, timeline, sizeof(key->timeline));
    key->database = MyDatabaseId;
    key->user = GetUserId();
    key->authority = authority;
    key->relation = RelationGetRelid(fact);

    /* A new backend has no local invalidation history. Bind the shared
     * image to the actual catalog tuple versions under our relation locks. */
    for (size_t i = 0; i < lengthof(key->catalog); i++)
    {
        HeapTuple tuple = i == 0 ?
            SearchSysCache1(RELOID, ObjectIdGetDatum(key->relation)) :
            SearchSysCache2(ATTNUM, ObjectIdGetDatum(key->relation), Int16GetDatum(i));
        if (!HeapTupleIsValid(tuple))
            return false;
        CatalogVersion *version = &key->catalog[i];
        version->xmin = HeapTupleHeaderGetRawXmin(tuple->t_data);
        version->tid = tuple->t_self;
        ReleaseSysCache(tuple);
        if (!TransactionIdIsValid(version->xmin) || !ItemPointerIsValid(&version->tid))
            return false;
    }
    return true;
}

static bool
same_key(SharedKey *a, SharedKey *b)
{
    if (a->database != b->database || a->user != b->user ||
        a->authority != b->authority || a->relation != b->relation ||
        strcmp(a->tenant, b->tenant) || strcmp(a->timeline, b->timeline))
        return false;
    for (size_t i = 0; i < lengthof(a->catalog); i++)
        if (a->catalog[i].xmin != b->catalog[i].xmin ||
            !ItemPointerEquals(&a->catalog[i].tid, &b->catalog[i].tid))
            return false;
    return true;
}

typedef struct LocalGroup
{
    LtapBatch *batch;
    int32 *buckets;
    int32 *amounts;
} LocalGroup;

/* Validate sizes and allocate all destinations before locking. On a
 * generation change rescan into those same buffers, never a second set. */
static bool
copy_clean(const SharedHeader *before, const GroupScan *scan, LocalGroup *local, int groups)
{
    for (int i = 0; i < groups; i++)
        if (!scan->dirty[i] && before->counts[i] > GROUP_CAPACITY)
            elog(ERROR, "invalid LTAP shared group size");

    if (pause_before_copy)
        DirectFunctionCall1(pg_advisory_xact_lock_int8, Int64GetDatum(331103));
    LWLockAcquire(image_lock, LW_SHARED);
    bool current = shared->header.generation == before->generation;
    if (current)
    {
        for (int i = 0; i < groups; i++)
        {
            if (scan->dirty[i])
                continue;
            Size bytes = before->counts[i] * sizeof(int32);
            memcpy(local[i].buckets, shared->groups[i].buckets, bytes);
            memcpy(local[i].amounts, shared->groups[i].amounts, bytes);
        }
    }
    LWLockRelease(image_lock);
    return current;
}

/* A single compare-and-install commits both the payload and its fence.
 * With unresolved transactions write only the cursor and the *union* of
 * dirty groups. Every private rescan must be repeated until resolution. */
static void
publish_groups(SharedHeader *candidate, const GroupScan *scan, LocalGroup *local,
               bool replace, LtapStats *stats)
{
    if (!scan->all && candidate->cursor.position == scan->head &&
        (!scan->clean || (!stats->refreshed &&
                          FullTransactionIdEquals(candidate->cursor.next, scan->next))))
        return;

    advance_cursor(&candidate->cursor, scan);
    candidate->generation++;
    if (pause_before_publish)
        DirectFunctionCall1(pg_advisory_xact_lock_int8, Int64GetDatum(331104));
    CHECK_FOR_INTERRUPTS();

    LWLockAcquire(image_lock, LW_EXCLUSIVE);
    if (shared->header.generation == stats->generation)
    {
        if (scan->clean)
        {
            for (int i = 0; i < stats->groups; i++)
            {
                if (!scan->all && !scan->dirty[i])
                    continue;
                Size bytes = candidate->counts[i] * sizeof(int32);
                memcpy(shared->groups[i].buckets, local[i].buckets, bytes);
                memcpy(shared->groups[i].amounts, local[i].amounts, bytes);
            }
        }
        shared->header = *candidate;
        stats->saved = true;
        stats->evicted = replace;
    }
    LWLockRelease(image_lock);
}

static void
shared_scan(Relation fact, Snapshot snapshot, SharedHeader *candidate, const GroupScan *scan,
            bool replace, LtapConsume consume, void *arg, LtapStats *stats)
{
    LocalGroup *local = palloc_array(LocalGroup, stats->groups);
    for (int i = 0; i < stats->groups; i++)
    {
        CHECK_FOR_INTERRUPTS();
        local[i].batch = ltap_batch_create(CurrentMemoryContext, GROUP_CAPACITY);
        ltap_batch_write(local[i].batch, &local[i].buckets, &local[i].amounts);
    }

    bool current = scan->all || copy_clean(candidate, scan, local, stats->groups);
    if (!current)
        stats->action = "race";

    for (int i = 0; i < stats->groups; i++)
    {
        CHECK_FOR_INTERRUPTS();
        LtapBatch *batch = local[i].batch;
        if (!current || scan->all || scan->dirty[i])
        {
            fill_group(fact, snapshot, i, scan->blocks, batch);
            stats->refreshed++;
            if (fail_refresh)
                elog(ERROR, "LTAP injected cache refresh failure");
        }
        else
            ltap_batch_seal(batch, candidate->counts[i]);

        const int32 *buckets;
        const int32 *amounts;
        int count = ltap_batch_read(batch, &buckets, &amounts);
        if (scan->clean)
            candidate->counts[i] = count;
        consume(arg, buckets, amounts, count);
        stats->batches++;
        stats->max_batch = Max(stats->max_batch, count);
    }

    if (current)
        publish_groups(candidate, scan, local, replace, stats);
}
#endif

bool
ltap_cached_scan(Relation fact, Snapshot snapshot, Oid authority, bool partial, bool allow_pending,
                 LtapConsume consume, void *arg, LtapStats *stats)
{
    GroupScan scan = {.all = true};
    const PageCursor *cursor = &image.cursor;
    int limit = MAX_CACHE_GROUPS;
    bool usable;

    *stats = (LtapStats) {.action = "bypass"};
#ifdef LTAP_DEFERRED
    SharedHeader candidate;
    SharedKey key = {0};
    bool replace = false;
    if (ltap_shared_enabled())
    {
        if (!shared || !shared_key(fact, authority, &key))
            return false;
        /* Copy the generation BEFORE the replay prefix. No ring operation
         * may ever run while holding the image lock or vice versa. */
        LWLockAcquire(image_lock, LW_SHARED);
        candidate = shared->header;
        LWLockRelease(image_lock);
        stats->generation = candidate.generation;
        if (stats->generation == PG_UINT64_MAX)
            return false;
        cursor = &candidate.cursor;
        limit = shared_groups;
    }
#else
    (void) authority;
#endif
    if (!capture_prefix(snapshot, &scan.head, &scan.next))
        return false;
    scan.clean = clean_prefix(snapshot, scan.next);
    if (!scan.clean && !(allow_pending && partial))
        return false;

    scan.blocks = RelationGetNumberOfBlocks(fact);
    if (scan.blocks > (BlockNumber) (GROUP_BLOCKS * limit))
    {
        if (cursor == &image.cursor)
            image.valid = false;
        return false;
    }

#ifdef LTAP_DEFERRED
    if (ltap_shared_enabled())
    {
        if (scan.head < cursor->position || FullTransactionIdPrecedes(scan.next, cursor->next))
            return false;
        usable = candidate.generation && same_key(&candidate.key, &key) &&
            RelFileLocatorEquals(cursor->locator, fact->rd_locator);
        replace = candidate.generation && !usable;
    }
    else
#endif
        usable = image.valid && !image.invalidated && image.role == GetUserId() &&
            image.relation == RelationGetRelid(fact) &&
            RelFileLocatorEquals(cursor->locator, fact->rd_locator);

    int groups = (scan.blocks + GROUP_BLOCKS - 1) / GROUP_BLOCKS;
    TransactionId first = XidFromFullTransactionId(cursor->next);
    TransactionId last = XidFromFullTransactionId(scan.next);
    /* Reject an older portal, an ambiguous XID interval and a change of
     * physical generation. Only a clean snapshot may replace the image. */
    if (!usable || EpochFromFullTransactionId(scan.next) != EpochFromFullTransactionId(cursor->next) ||
        first > snapshot->xmin || snapshot->xmin > snapshot->xmax ||
        snapshot->xmax > last || last - first > PG_INT32_MAX)
        stats->action = "build";
    else if (scan.blocks < cursor->blocks)
        stats->action = "rebuild";
    else if (scan.head < cursor->position ||
             !changed_groups(cursor, scan.head, scan.dirty, &stats->events))
        stats->action = "overflow";
    else
    {
        bool changed = stats->events > 0 || scan.blocks > cursor->blocks;
        /* A transaction can commit with no further heap WAL. Every mode
         * must reread pending groups even with an empty ring interval. */
        for (int i = 0; i < groups; i++)
        {
            if (cursor->pending[i])
                scan.dirty[i] = changed = true;
        }
        /* Include the previous tail when it grew within its page group. */
        if (scan.blocks > cursor->blocks)
            for (int i = cursor->blocks / GROUP_BLOCKS; i < groups; i++)
                scan.dirty[i] = true;

        scan.all = changed && !partial;
        if (scan.clean)
            stats->action = !changed ? "hit" : scan.all ? "rebuild" : "refresh";
        else
            stats->action = changed ? "pending_refresh" : "pending_hit";
    }

    if (!scan.clean && scan.all)
    {
        stats->action = "bypass";
        return false;
    }
    stats->groups = groups;
#ifdef LTAP_DEFERRED
    if (ltap_shared_enabled())
    {
        if (scan.all)
        {
            candidate.key = key;
            candidate.cursor.locator = fact->rd_locator;
            memset(candidate.counts, 0, sizeof(candidate.counts));
        }
        shared_scan(fact, snapshot, &candidate, &scan, replace, consume, arg, stats);
        return true;
    }
#endif
    if (!image.context)
    {
        CacheRegisterRelcacheCallback(invalidate_image, (Datum) 0);
        image.context = AllocSetContextCreate(TopMemoryContext, "LTAP Arrow columns",
                                              ALLOCSET_DEFAULT_SIZES);
    }

    /* Invalidate before mutation so an interrupt or callback failure
     * cannot expose a partial update or advance the cursor alone. */
    image.valid = false;
    if (scan.all)
    {
        MemoryContextReset(image.context);
        memset(image.groups, 0, sizeof(image.groups));
        image.invalidated = false;
        image.relation = RelationGetRelid(fact);
        image.cursor.locator = fact->rd_locator;
        image.role = GetUserId();
    }
    for (int i = 0; i < groups; i++)
    {
        CHECK_FOR_INTERRUPTS();
        LtapBatch *batch = image.groups[i];
        if (scan.all || scan.dirty[i])
        {
            if (!scan.clean)
                batch = ltap_batch_create(CurrentMemoryContext, GROUP_CAPACITY);
            else if (!batch)
                image.groups[i] = batch = ltap_batch_create(image.context, GROUP_CAPACITY);
            fill_group(fact, snapshot, i, scan.blocks, batch);
            stats->refreshed++;
            if (fail_refresh)
                elog(ERROR, "LTAP injected cache refresh failure");
        }
        const int32 *buckets;
        const int32 *amounts;
        int count = ltap_batch_read(batch, &buckets, &amounts);
        consume(arg, buckets, amounts, count);
        stats->batches++;
        stats->max_batch = Max(stats->max_batch, count);
    }

    advance_cursor(&image.cursor, &scan);
    image.valid = !image.invalidated;
    return true;
}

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
#include "utils/guc.h"
#include "utils/inval.h"
#include "utils/memutils.h"
#include "utils/rel.h"

#if PG_VERSION_NUM != 170005 || BLCKSZ != 8192
#error Review heap redo coverage and cache bounds before changing PG
#endif

/* Up to 256 MiB of heap, under 74 MiB of int32 buffers per backend. */
#define GROUP_BLOCKS 128
#define GROUP_CAPACITY (GROUP_BLOCKS * MaxHeapTuplesPerPage)
#define MAX_CACHE_GROUPS 256

typedef struct PageChange
{
    RelFileLocator locator;
    BlockNumber block;
} PageChange;

/* Only startup appends. Each backend has its own first unread position. */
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
    RelFileLocator locator;
    BlockNumber blocks;
    FullTransactionId next;
    /* position may advance past next only with the complete set of
     * groups touched since that clean baseline. */
    uint64 position;
    bool pending[MAX_CACHE_GROUPS];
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
changed_groups(uint64 head, bool *dirty, int *events)
{
    uint64 pos = image.position;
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
            if (RelFileLocatorEquals(slice[i].locator, image.locator))
            {
                (*events)++;
                /* Newly allocated blocks are covered by the growth check. */
                if (slice[i].block < image.blocks)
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

bool
ltap_cached_scan(Relation fact, Snapshot snapshot, bool partial, bool allow_pending,
                 LtapConsume consume, void *arg, LtapStats *stats)
{
    uint64 head;
    FullTransactionId next;
    bool dirty[MAX_CACHE_GROUPS] = {false};
    bool all = true;

    *stats = (LtapStats) {.action = "bypass"};
    if (!capture_prefix(snapshot, &head, &next))
        return false;
    bool clean = clean_prefix(snapshot, next);
    if (!clean && !(allow_pending && partial))
        return false;

    BlockNumber blocks = RelationGetNumberOfBlocks(fact);
    if (blocks > GROUP_BLOCKS * MAX_CACHE_GROUPS)
    {
        image.valid = false;
        return false;
    }
    int groups = (blocks + GROUP_BLOCKS - 1) / GROUP_BLOCKS;
    TransactionId first = XidFromFullTransactionId(image.next);
    TransactionId last = XidFromFullTransactionId(next);
    /* Reject an older portal, an ambiguous XID interval and a change of
     * physical generation. Only a clean snapshot may replace the image. */
    if (!image.valid || image.invalidated || image.role != GetUserId() ||
        image.relation != RelationGetRelid(fact) ||
        !RelFileLocatorEquals(image.locator, fact->rd_locator) ||
        EpochFromFullTransactionId(next) != EpochFromFullTransactionId(image.next) ||
        first > snapshot->xmin || snapshot->xmin > snapshot->xmax ||
        snapshot->xmax > last || last - first > PG_INT32_MAX)
        stats->action = "build";
    else if (blocks < image.blocks)
        stats->action = "rebuild";
    else if (head < image.position || !changed_groups(head, dirty, &stats->events))
        stats->action = "overflow";
    else
    {
        bool changed = stats->events > 0 || blocks > image.blocks;
        /* A transaction can commit with no further heap WAL. Every mode
         * must reread pending groups even with an empty ring interval. */
        for (int i = 0; i < groups; i++)
        {
            if (image.pending[i])
                dirty[i] = changed = true;
        }
        /* Include the previous tail when it grew within its page group. */
        if (blocks > image.blocks)
            for (int i = image.blocks / GROUP_BLOCKS; i < groups; i++)
                dirty[i] = true;

        all = changed && !partial;
        if (clean)
            stats->action = !changed ? "hit" : all ? "rebuild" : "refresh";
        else
            stats->action = changed ? "pending_refresh" : "pending_hit";
    }

    if (!clean && all)
    {
        stats->action = "bypass";
        return false;
    }
    stats->groups = groups;
    if (!image.context)
    {
        CacheRegisterRelcacheCallback(invalidate_image, (Datum) 0);
        image.context = AllocSetContextCreate(TopMemoryContext, "LTAP Arrow columns",
                                              ALLOCSET_DEFAULT_SIZES);
    }

    /* Invalidate before mutation so an interrupt or callback failure
     * cannot expose a partial update or advance the cursor alone. */
    image.valid = false;
    if (all)
    {
        MemoryContextReset(image.context);
        memset(image.groups, 0, sizeof(image.groups));
        image.invalidated = false;
        image.relation = RelationGetRelid(fact);
        image.locator = fact->rd_locator;
        image.role = GetUserId();
    }
    for (int i = 0; i < groups; i++)
    {
        CHECK_FOR_INTERRUPTS();
        LtapBatch *batch = image.groups[i];
        if (all || dirty[i])
        {
            if (!clean)
                batch = ltap_batch_create(CurrentMemoryContext, GROUP_CAPACITY);
            else if (!batch)
                image.groups[i] = batch = ltap_batch_create(image.context, GROUP_CAPACITY);
            fill_group(fact, snapshot, i, blocks, batch);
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

    if (clean)
    {
        image.blocks = blocks;
        image.next = next;
        memset(image.pending, 0, sizeof(image.pending));
    }
    else
        memcpy(image.pending, dirty, sizeof(image.pending));
    image.position = head;
    image.valid = !image.invalidated;
    return true;
}

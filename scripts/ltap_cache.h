/* Private replica-only PG17 report cache. */
#pragma once

#include "postgres.h"
#include "utils/relcache.h"
#include "utils/snapshot.h"

typedef void (*LtapConsume)(void *arg, const int32 *buckets,
                            const int32 *amounts, int count);

typedef struct LtapStats
{
    const char *action;
    int groups;
    int refreshed;
    int batches;
    int max_batch;
    int events;
#ifdef LTAP_DEFERRED
    uint64 generation;
    bool saved;
    bool evicted;
#endif
} LtapStats;

extern void ltap_cache_init(void);
#ifdef LTAP_DEFERRED
#define LTAP_MAX_SHARED_GROUPS 256
extern bool ltap_shared_enabled(void);
#endif

/* False guarantees no callback has run. Only the selective DuckDB reader
 * may request private rescans while replay has pending transactions.
 * Keep the input context alive and do not start another cache operation
 * until synchronous execution and DuckDB teardown release all borrows.
 * No pointer may survive a FETCH. */
extern bool ltap_cached_scan(Relation fact, Snapshot snapshot, Oid authority,
                             bool partial, bool allow_pending,
                             LtapConsume consume, void *arg, LtapStats *stats);

/* The pinned Arrow C Data header is C++ only. Keep mutable buffers private
 * to the builder and expose sealed arrays to the reader. */
typedef struct LtapBatch LtapBatch;
extern LtapBatch *ltap_batch_create(MemoryContext context, int capacity);
extern void ltap_batch_write(LtapBatch *batch, int32 **buckets, int32 **amounts);
extern void ltap_batch_seal(LtapBatch *batch, int count);
extern int ltap_batch_read(const LtapBatch *batch, const int32 **buckets,
                           const int32 **amounts);

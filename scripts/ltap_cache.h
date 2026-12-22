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
} LtapStats;

extern void ltap_cache_init(void);

/* False guarantees no callback has run. Column pointers are borrowed
 * for the duration of one callback only. */
extern bool ltap_cached_scan(Relation fact, Snapshot snapshot, bool partial,
                             LtapConsume consume, void *arg, LtapStats *stats);

/* The pinned Arrow C Data header is C++ only. Keep mutable buffers private
 * to the builder and expose sealed arrays to the reader. */
typedef struct LtapBatch LtapBatch;
extern LtapBatch *ltap_batch_create(MemoryContext context, int capacity);
extern void ltap_batch_write(LtapBatch *batch, int32 **buckets, int32 **amounts);
extern void ltap_batch_seal(LtapBatch *batch, int count);
extern int ltap_batch_read(const LtapBatch *batch, const int32 **buckets,
                           const int32 **amounts);

/* Two independent, non-null Arrow int32 arrays per physical page group. */
#include <new>
#include "duckdb/common/arrow/arrow.hpp"

extern "C" {
#include "ltap_cache.h"
}

struct LtapBatch
{
    ArrowSchema schema[2];
    ArrowArray columns[2];
    const void *buffers[2][2];
    int capacity;
    MemoryContextCallback cleanup;
};

/* Only the cache owns these arrays. Readers borrow them without retaining
 * buffers. Release the descriptors before PG resets the backing context. */
static void
release_batch(void *arg)
{
    auto *batch = static_cast<LtapBatch *>(arg);
    for (int i = 0; i < 2; i++)
    {
        batch->columns[i].release(&batch->columns[i]);
        batch->schema[i].release(&batch->schema[i]);
    }
}

LtapBatch *
ltap_batch_create(MemoryContext context, int capacity)
{
    auto *batch = new (MemoryContextAlloc(context, sizeof(LtapBatch))) LtapBatch{};
    batch->capacity = capacity;
    for (int i = 0; i < 2; i++)
    {
        ArrowSchema &schema = batch->schema[i];
        schema.format = "i";
        schema.name = i == 0 ? "bucket" : "amount";
        schema.release = [](ArrowSchema *s) { s->release = nullptr; };

        ArrowArray &column = batch->columns[i];
        column.n_buffers = 2;
        column.buffers = batch->buffers[i];
        /* No validity bitmap is needed when null_count is zero. */
        column.buffers[1] = MemoryContextAlloc(context, sizeof(int32) * capacity);
        column.release = [](ArrowArray *a) { a->release = nullptr; };
    }
    batch->cleanup.func = release_batch;
    batch->cleanup.arg = batch;
    MemoryContextRegisterResetCallback(context, &batch->cleanup);
    return batch;
}

void
ltap_batch_write(LtapBatch *batch, int32 **buckets, int32 **amounts)
{
    *buckets = static_cast<int32 *>(const_cast<void *>(batch->columns[0].buffers[1]));
    *amounts = static_cast<int32 *>(const_cast<void *>(batch->columns[1].buffers[1]));
}

void
ltap_batch_seal(LtapBatch *batch, int count)
{
    if (count < 0 || count > batch->capacity)
        elog(ERROR, "invalid LTAP Arrow batch length");
    batch->columns[0].length = batch->columns[1].length = count;
}

int
ltap_batch_read(const LtapBatch *batch, const int32 **buckets, const int32 **amounts)
{
    int64 length = batch->columns[0].length;
    for (int i = 0; i < 2; i++)
    {
        const ArrowArray &a = batch->columns[i];
        if (!a.release || !batch->schema[i].release || strcmp(batch->schema[i].format, "i") ||
            a.length != length || length < 0 || length > batch->capacity ||
            a.null_count || a.offset || a.n_buffers != 2 || !a.buffers[1])
            elog(ERROR, "invalid LTAP Arrow columns");
    }
    *buckets = static_cast<const int32 *>(batch->columns[0].buffers[1]);
    *amounts = static_cast<const int32 *>(batch->columns[1].buffers[1]);
    return static_cast<int>(length);
}

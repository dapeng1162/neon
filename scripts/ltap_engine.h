/* Private synchronous interface. Never pass a PG object to a DuckDB worker. */
#pragma once

#include <stdint.h>

typedef struct LtapColumns
{
    const int32_t *keys;
    const int32_t *values;
    int count;
    struct LtapColumns *next;
} LtapColumns;

typedef struct ReportRow
{
    int32_t key;
    int64_t total;
} ReportRow;

typedef struct LtapRequest
{
    const LtapColumns *facts;
    const LtapColumns *weights;
    int32_t lower;
    int empty;
    int preaggregate;
    int reuse;
    uint32_t user;
    uint32_t authority;
    int pause_after_submit;
} LtapRequest;

typedef struct LtapResult
{
    ReportRow *rows;
    int capacity;
    int count;
    int fact_rows;
    int fact_batches;
    int weight_rows;
    int weight_batches;
    int join_rows;
    int reused;
    int kept;
    int interrupted;
    int64_t init_ns;
    int64_t idle_bytes;
    char error[512];
} LtapResult;

/* The deferred backend accepts only this private contract. Increment the
 * ABI even for layout changes that leave the sizes unchanged. */
#define LTAP_ENGINE_ABI 1
typedef struct LtapProvider
{
    uint32_t abi;
    uint32_t size;
    uint32_t request_size;
    uint32_t result_size;
    uint32_t columns_size;
    uint32_t row_size;
    int (*run)(const LtapRequest *, LtapResult *, int threads, int memory_mib, int async_threads);
    void (*discard)(void);
} LtapProvider;

#ifdef __cplusplus
extern "C" {
#endif

/* The caller owns all input and output buffers. Only a successful return
 * permits reading result rows. On failure check PG interrupts before error. */
extern int ltap_engine_run(const LtapRequest *request, LtapResult *result);
extern void ltap_engine_discard(void);

#ifdef __cplusplus
}
#endif

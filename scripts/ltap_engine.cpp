/* Private DuckDB 2.0.1 consumer. No PG headers or PG error paths here. */
#include "ltap_engine.h"

#include "duckdb.hpp"
#include "duckdb/function/table/arrow.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "pgduckdb/pg/interrupts.hpp"
#ifndef LTAP_DEFERRED
#include "pgduckdb/pgduckdb_guc.hpp"
#endif
#include "pgduckdb/utility/signal_guard.hpp"

#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <memory>
#include <new>
#include <stdexcept>
#include <thread>
#include <utility>

namespace {

using Clock = std::chrono::steady_clock;

/* All objects that can access caller memory share a single control block.
 * Aliasing pointers select the appropriate counters within that block. */
struct Deliveries {
    std::atomic<int> rows{0};
    std::atomic<int> batches{0};
};

struct Scans {
    Deliveries fact = {};
    Deliveries weight = {};
};

/* Descriptors are unique to each bind and each delivery. Releasing one
 * cannot free the underlying PG-owned values or another reader's schema. */
template <class T>
struct Children {
    T columns[2] = {};
    T *pointers[2] = {&columns[0], &columns[1]};

    static void Release(T *root) {
        delete static_cast<Children *>(root->private_data);
        root->release = nullptr;
    }
};

struct Batch : Children<ArrowArray> {
    std::shared_ptr<Deliveries> token = {};
    const void *validity = nullptr;
    const void *buffers[2][2] = {};
};

int Schema(ArrowSchema *root) {
    auto fields = new (std::nothrow) Children<ArrowSchema>();
    if (!fields)
        return ENOMEM;
    *root = {};
    root->name = "";
    root->format = "+s";
    root->n_children = 2;
    root->children = fields->pointers;
    root->private_data = fields;
    root->release = Children<ArrowSchema>::Release;
    for (int i = 0; i < 2; i++) {
        auto &column = fields->columns[i];
        column.name = i == 0 ? "bucket" : "val";
        column.format = "i";
        column.release = [](ArrowSchema *child) { child->release = nullptr; };
    }
    return 0;
}

struct Stream {
    const LtapColumns *next;
    std::shared_ptr<Deliveries> delivered;

    static int Next(ArrowArrayStream *stream, ArrowArray *root) {
        auto &state = *static_cast<Stream *>(stream->private_data);
        const LtapColumns *data = state.next;
        *root = {};
        if (!data)
            return 0;
        auto batch = new (std::nothrow) Batch();
        if (!batch)
            return ENOMEM;
        batch->token = state.delivered;
        root->length = data->count;
        root->n_buffers = 1;
        root->buffers = &batch->validity;
        root->n_children = 2;
        root->children = batch->pointers;
        root->private_data = batch;
        root->release = [](ArrowArray *array) {
            delete static_cast<Batch *>(array->private_data);
            array->release = nullptr;
        };
        for (int i = 0; i < 2; i++) {
            auto &column = batch->columns[i];
            column.length = data->count;
            column.n_buffers = 2;
            column.buffers = batch->buffers[i];
            column.buffers[1] = i == 0 ? data->keys : data->values;
            column.release = [](ArrowArray *child) { child->release = nullptr; };
        }
        state.delivered->rows += data->count;
        state.delivered->batches++;
        state.next = data->next;
        return 0;
    }
};

class Factory final : public duckdb::ArrowScanFactory {
public:
    Factory(const LtapColumns *input, const std::shared_ptr<Deliveries> &stats)
        : head(input), delivered(stats) {}
    Factory(const Factory &) = delete;
    Factory &operator=(const Factory &) = delete;

    void GetSchema(ArrowSchema &root) override {
        if (Schema(&root))
            throw std::bad_alloc();
    }

    duckdb::unique_ptr<duckdb::ArrowArrayStreamWrapper>
    ProduceStream(duckdb::ArrowStreamParameters &params) override {
        if (params.filters)
            throw std::runtime_error("unexpected LTAP filter pushdown");
        auto wrapper = duckdb::make_uniq<duckdb::ArrowArrayStreamWrapper>();
        auto &stream = wrapper->arrow_array_stream;
        stream.private_data = new Stream{head, delivered};
        stream.get_schema = [](ArrowArrayStream *, ArrowSchema *root) { return Schema(root); };
        stream.get_next = Stream::Next;
        stream.get_last_error = [](ArrowArrayStream *) { return "out of memory in LTAP Arrow stream"; };
        stream.release = [](ArrowArrayStream *s) {
            delete static_cast<Stream *>(s->private_data);
            s->release = nullptr;
        };
        return wrapper;
    }

private:
    const LtapColumns *head;
    std::shared_ptr<Deliveries> delivered;
};

void Register(duckdb::Connection &con, const char *name, const LtapColumns *data,
              const std::shared_ptr<Deliveries> &stats) {
    /* Keep filters and projections above the scan. A producer using arrow_scan
     * would be responsible for applying every pushed predicate itself. */
    con.TableFunction("arrow_scan_dumb", {}, {}, duckdb::make_shared_ptr<Factory>(data, stats))
        ->CreateView(duckdb::Identifier(name), true, true);
}

/* Backend main thread only. The idle slot is always empty during execution.
 * PG callbacks own teardown, including error and backend exit paths. */
struct Identity {
    uint32_t user;
    uint32_t authority;
    int threads;
    int memory_mib;

    bool Matches(const Identity &other) const {
        return user == other.user && authority == other.authority &&
               threads == other.threads && memory_mib == other.memory_mib;
    }
};
duckdb::DuckDB *idle = nullptr;
Identity owner = {};

std::unique_ptr<duckdb::DuckDB> Initialize(const Identity &current) {
    using namespace pgduckdb;
    ThreadSignalBlockGuard signals;
    duckdb::DBConfig config;
    config.SetOptionByName("threads", duckdb::Value::INTEGER(current.threads));
    config.SetOptionByName("async_threads", duckdb::Value::INTEGER(0));
    for (const char *setting : {"allow_unsigned_extensions", "allow_community_extensions",
                                "autoinstall_known_extensions", "autoload_known_extensions",
                                "enable_external_access"})
        config.SetOptionByName(setting, duckdb::Value::BOOLEAN(false));
    config.options.maximum_memory = static_cast<uint64_t>(current.memory_mib) * 1024 * 1024;
    config.options.use_temporary_directory = false;
    auto db = std::make_unique<duckdb::DuckDB>(nullptr, &config);
    signals.unblock();
    return db;
}

void Query(duckdb::DuckDB &db, const LtapRequest &request,
           const std::shared_ptr<Scans> &scans, LtapResult &out) {
    using namespace pgduckdb;
    duckdb::Connection con(db);
    Register(con, "f", request.facts, {scans, &scans->fact});
    Register(con, "w", request.weights, {scans, &scans->weight});

    /* The original query counts joined pairs. The reduced join itself has
     * one row per matching group. Both use the same signed int4 threshold. */
    const char *original =
        "SELECT f.bucket, SUM(f.val * w.val)::BIGINT, count(*) "
        "FROM f JOIN w USING (bucket) WHERE f.bucket >= ? GROUP BY f.bucket ORDER BY f.bucket";
    const char *reduced =
        "SELECT a.bucket, (a.total * b.total)::BIGINT "
        "FROM (SELECT bucket, SUM(val) AS total FROM f WHERE bucket >= ? GROUP BY bucket) a "
        "JOIN (SELECT bucket, SUM(val) AS total FROM w GROUP BY bucket) b USING (bucket) "
        "ORDER BY a.bucket";
    bool preaggregate = request.preaggregate;
    duckdb::vector<duckdb::Value> args{
        request.empty ? duckdb::Value(duckdb::LogicalType::INTEGER) : duckdb::Value::INTEGER(request.lower)};
    auto result = con.Submit(preaggregate ? reduced : original, args);
    result->ThrowIfError();
    result->Materialize();
    const auto deadline = Clock::now() + std::chrono::seconds(10);
    for (;;) {
        if (pg::QueryInterruptPending()) {
            out.interrupted = 1;
            con.Interrupt();
            result->Close();
            throw std::runtime_error("interrupted LTAP DuckDB execution");
        }
        if (request.pause_after_submit) {
            if (Clock::now() >= deadline)
                throw std::runtime_error("LTAP cancellation test timed out");
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
            continue;
        }
        auto state = result->ExecuteTask();
        if (duckdb::IsTerminal(state))
            break;
        if (state == duckdb::QueryResultState::NO_TASKS_AVAILABLE)
            std::this_thread::yield();
    }
    result->ThrowIfError();
    auto &types = result->GetTypes();
    if (types.size() != (preaggregate ? 2U : 3U) || types[0] != duckdb::LogicalType::INTEGER ||
        types[1] != duckdb::LogicalType::BIGINT || (!preaggregate && types[2] != duckdb::LogicalType::BIGINT))
        throw std::runtime_error("unexpected LTAP DuckDB result type");

    while (auto chunk = result->Fetch()) {
        if (pg::QueryInterruptPending())
            throw std::runtime_error("interrupted LTAP DuckDB fetch");
        for (duckdb::idx_t i = 0; i < chunk->size(); ++i) {
            auto key = chunk->GetValue(0, i);
            auto total = chunk->GetValue(1, i);
            if (key.IsNull() || total.IsNull() || out.count >= out.capacity)
                throw std::runtime_error("invalid LTAP DuckDB result");
            int32_t bucket = key.GetValueUnsafe<int32_t>();
            if (out.count && bucket <= out.rows[out.count - 1].key)
                throw std::runtime_error("unordered LTAP DuckDB result");
            out.rows[out.count++] = {bucket, total.GetValueUnsafe<int64_t>()};
            if (!preaggregate) {
                int64_t pairs = chunk->GetValue(2, i).GetValue<int64_t>();
                if (pairs < 1 || pairs > INT32_MAX - out.join_rows)
                    throw std::runtime_error("invalid LTAP DuckDB join size");
                out.join_rows += static_cast<int>(pairs);
            }
        }
    }
    result->ThrowIfError();
    if (preaggregate)
        out.join_rows = out.count;
}

void Execute(const LtapRequest &request, LtapResult &out, int threads, int memory_mib, int async_threads) {
    std::unique_ptr<duckdb::DuckDB> db(std::exchange(idle, nullptr));
    /* DECLARE and the first FETCH may have different resource settings. */
    if (threads < 1 || threads > 4 || async_threads != 0 || memory_mib < 1 || memory_mib > 512)
        throw std::runtime_error("invalid LTAP DuckDB resource settings");

    Identity current{request.user, request.authority, threads, memory_mib};
    if (!request.reuse || !current.Matches(owner))
        db.reset();
    if (db) {
        out.reused = 1;
    } else {
        auto start = Clock::now();
        db = Initialize(current);
        out.init_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - start).count();
    }
    auto scans = std::make_shared<Scans>();
    Query(*db, request, scans, out);
    /* Result and connection are gone. Even one remaining Arrow reference
     * prevents reuse and forces destruction before crossing back to PG. */
    if (scans.use_count() != 1)
        throw std::runtime_error("LTAP DuckDB retained Arrow input");
    out.fact_rows = scans->fact.rows;
    out.fact_batches = scans->fact.batches;
    out.weight_rows = scans->weight.rows;
    out.weight_batches = scans->weight.batches;
    if (request.reuse) {
        auto bytes = db->instance->GetBufferManager().GetUsedMemory();
        constexpr uint64_t mib = 1024 * 1024;
        if (bytes <= 8 * mib && bytes <= current.memory_mib * mib / 8) {
            out.idle_bytes = bytes;
            out.kept = 1;
            owner = current;
            idle = db.release();
        }
    }
}

void Discard() {
    delete std::exchange(idle, nullptr);
}

int Run(const LtapRequest *request, LtapResult *result, int threads, int memory_mib, int async_threads) {
    try {
        Execute(*request, *result, threads, memory_mib, async_threads);
        return 1;
    } catch (const std::exception &ex) {
        std::snprintf(result->error, sizeof(result->error), "%s", ex.what());
    } catch (...) {
        std::snprintf(result->error, sizeof(result->error), "unknown DuckDB exception");
    }
    return 0;
}

} // namespace

#ifdef LTAP_DEFERRED
extern "C" __attribute__((visibility("default"))) const LtapProvider ltap_engine_v1 = {
    LTAP_ENGINE_ABI, sizeof(LtapProvider), sizeof(LtapRequest), sizeof(LtapResult),
    sizeof(LtapColumns), sizeof(ReportRow), Run, Discard};
#else
void ltap_engine_discard(void) {
    Discard();
}

int ltap_engine_run(const LtapRequest *request, LtapResult *result) {
    using namespace pgduckdb;
    return Run(request, result, duckdb_threads, duckdb_maximum_memory, duckdb_async_threads);
}
#endif

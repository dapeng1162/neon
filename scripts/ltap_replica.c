/* Private read-only PG17 provider. Only an authorized executing backend
 * can enter the dynamic loader. Recovery and monitoring need only PG. */
#include "ltap_guard.h"
#include "ltap_cache.h"
#include "ltap_engine.h"

#include <dlfcn.h>

#include "miscadmin.h"
#include "optimizer/planner.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/guc_tables.h"
#include "utils/inval.h"
#include "utils/varlena.h"

PG_MODULE_MAGIC;

static planner_hook_type previous_planner;
static ExecutorStart_hook_type previous_start;
static ExecutorRun_hook_type previous_run;
static ExecutorFinish_hook_type previous_finish;
static ExecutorEnd_hook_type previous_end;
static int depth;
static const LtapProvider *engine;

static char *authority;
static int threads;
static int async_threads;
static int memory_mib;
static int scan_threads;
static int scan_workers;
static bool external_access;
static bool autoinstall;
static bool autoload;
static bool community;
static bool unsigned_extensions;
static char *directories;
static char *temp_size;
static bool trace;

static Oid
allowed_role(void)
{
    if (external_access || autoinstall || autoload || community || unsigned_extensions ||
        *directories || strcmp(temp_size, "64MB") || threads < 1 || threads > 4 ||
        async_threads || memory_mib < 1 || memory_mib > 512 || scan_workers ||
        scan_threads < 1 || scan_threads > 4)
        return InvalidOid;
    return ltap_replica_role(authority);
}

bool
ltap_report_allowed(Oid role)
{
    return OidIsValid(role) && role == allowed_role();
}

/* Do not let the loader search for the DuckDB dependency. Open the
 * installed SONAME first, then verify the provider resolved that copy.
 * Keep both handles mapped for the backend lifetime after validation. */
static const LtapProvider *
load_engine(void)
{
    char library[MAXPGPATH];
    char module[MAXPGPATH];
    if (!is_absolute_path(pkglib_path) ||
        strlen(pkglib_path) + sizeof("/ltap_engine_v1.so") > MAXPGPATH)
        elog(ERROR, "invalid LTAP installation directory");
    join_path_components(library, pkglib_path, "libduckdb.so");
    join_path_components(module, pkglib_path, "ltap_engine_v1.so");

    void *lib = dlopen(library, RTLD_NOW | RTLD_LOCAL);
    if (!lib)
        elog(ERROR, "cannot load LTAP DuckDB library: %s", dlerror());
    const char *(*version)(void) = dlsym(lib, "duckdb_library_version");
    const char *release = version ? version() : NULL;
    if (!release || strcmp(release, "v2.0.1"))
    {
        dlclose(lib);
        elog(ERROR, "incompatible LTAP DuckDB library");
    }

    void *handle = dlopen(module, RTLD_NOW | RTLD_LOCAL);
    if (!handle)
    {
        char message[512];
        strlcpy(message, dlerror(), sizeof(message));
        dlclose(lib);
        elog(ERROR, "cannot load LTAP engine: %s", message);
    }
    const LtapProvider *api = dlsym(handle, "ltap_engine_v1");
    if (!api || api->abi != LTAP_ENGINE_ABI || api->size != sizeof(LtapProvider) ||
        api->request_size != sizeof(LtapRequest) || api->result_size != sizeof(LtapResult) ||
        api->columns_size != sizeof(LtapColumns) || api->row_size != sizeof(ReportRow) ||
        !api->run || !api->discard || dlsym(handle, "duckdb_library_version") != version)
    {
        dlclose(handle);
        dlclose(lib);
        elog(ERROR, "incompatible LTAP engine ABI");
    }
    return api;
}

int
ltap_engine_run(const LtapRequest *request, LtapResult *result)
{
    if (!engine)
        engine = load_engine();
    return engine->run(request, result, threads, memory_mib, async_threads);
}

void
ltap_engine_discard(void)
{
    if (engine)
        engine->discard();
}

static PlannedStmt *
replica_planner(Query *query, const char *sql, int options, ParamListInfo params)
{
    Query *candidate = ltap_replica_reports ? ltap_candidate(query, options) : NULL;
    PlannedStmt *native = previous_planner(query, sql, options, params);
    return ltap_wrap(native, candidate);
}

/* Count active executor calls, including nested SQL invoked during start,
 * execution and cleanup. A caught subtransaction ERROR must restore the
 * outer depth, and an idle portal is still protected by its admission lock. */
static void
replica_start(QueryDesc *desc, int flags)
{
    depth++;
    PG_TRY();
    {
        if (ltap_wrapped(desc))
        {
            Oid role = depth == 1 ? allowed_role() : InvalidOid;
            ltap_choose(desc, flags, OidIsValid(role), role, NULL);
        }
        previous_start(desc, flags);
    }
    PG_FINALLY();
    {
        depth--;
    }
    PG_END_TRY();
}

static void
replica_run(QueryDesc *desc, ScanDirection direction, uint64 count, bool once)
{
    depth++;
    PG_TRY();
    {
        PlannedStmt *stmt = desc->plannedstmt;
        Plan *root = stmt->planTree;
        if (root && IsA(root, CustomScan) &&
            ((CustomScan *) root)->methods == &ltap_report_methods)
        {
            /* FETCH skips acquiring a new statement snapshot on PG17.
             * Process replayed catalog changes before checking privileges
             * without replacing the portal's data snapshot. */
            AcceptInvalidationMessages();
            if (!ExecCheckPermissions(stmt->rtable, stmt->permInfos, true))
                ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
                                errmsg("LTAP report permission denied")));
            if (ltap_shared_enabled())
                ltap_require_shape((CustomScan *) root);
        }
        previous_run(desc, direction, count, once);
    }
    PG_FINALLY();
    {
        depth--;
    }
    PG_END_TRY();
}

static void
replica_finish(QueryDesc *desc)
{
    depth++;
    PG_TRY();
    {
        previous_finish(desc);
        ltap_release(desc->plannedstmt, NULL);
    }
    PG_FINALLY();
    {
        depth--;
    }
    PG_END_TRY();
}

static void
replica_end(QueryDesc *desc)
{
    depth++;
    PG_TRY();
    {
        previous_end(desc);
    }
    PG_FINALLY();
    {
        depth--;
    }
    PG_END_TRY();
}

static void
check_preload(void)
{
    if (!process_shared_preload_libraries_in_progress)
        elog(ERROR, "ltap_replica requires shared_preload_libraries");
    char *libraries = pstrdup(shared_preload_libraries_string);
    List *names;
    if (!SplitDirectoriesString(libraries, ',', &names))
        elog(ERROR, "invalid shared_preload_libraries");
    ListCell *cell;
    foreach(cell, names)
    {
        const char *name = lfirst(cell);
        const char *sep = last_dir_separator(name);
        if (sep)
            name = sep + 1;
        if (!strcmp(name, "pg_duckdb") || !strcmp(name, "pg_duckdb.so"))
            elog(ERROR, "cannot preload both ltap_replica and pg_duckdb");
    }
    list_free_deep(names);
    pfree(libraries);
}

static void
check_limit(const char *name, int minimum, int maximum, int flags)
{
    /* PG otherwise warns and silently substitutes the default when it
     * converts a malformed startup placeholder into a custom integer. */
    const char *configured = GetConfigOption(name, true, false);
    int value;
    if (configured && (!parse_int(configured, &value, flags, NULL) ||
                       value < minimum || value > maximum))
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                        errmsg("invalid LTAP resource setting for %s", name)));
}

static void
resource_limit(const char *name, const char *description, int *address,
               int initial, int minimum, int maximum, int flags)
{
    check_limit(name, minimum, maximum, flags);
    DefineCustomIntVariable(name, description, NULL, address, initial, minimum,
                            maximum, PGC_SUSET, flags, NULL, NULL, NULL);
}

static void
check_startup_settings(void)
{
    static const char *const booleans[] = {
        "ltap.replica_reports", "ltap.track_pages", "ltap.verify",
        "ltap.pause_before_choice", "ltap.pause_after_scan", "ltap.pause_after_submit",
        "ltap.pause_before_copy", "ltap.pause_before_publish",
        "ltap.fail_after_row", "ltap.fail_refresh",
        "duckdb.log_pg_explain",
        "duckdb.enable_external_access", "duckdb.allow_community_extensions",
        "duckdb.allow_unsigned_extensions", "duckdb.autoinstall_known_extensions",
        "duckdb.autoload_known_extensions"
    };
    check_limit("ltap.slots", 1, 4, 0);
    check_limit("ltap.page_slots", 16, 65536, 0);
    check_limit("ltap.shared_groups", 0, LTAP_MAX_SHARED_GROUPS, 0);
    for (size_t i = 0; i < lengthof(booleans); i++)
    {
        const char *configured = GetConfigOption(booleans[i], true, false);
        bool value;
        if (configured && !parse_bool(configured, &value))
            ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                            errmsg("invalid LTAP boolean setting for %s", booleans[i])));
    }
}

static void
replica_settings(void)
{
    /* These aliases would otherwise become independent PG placeholders.
     * Reserve the namespace after defining only the supported settings. */
    if (GetConfigOption("duckdb.worker_threads", true, false) ||
        GetConfigOption("duckdb.memory_limit", true, false))
        elog(ERROR, "ltap_replica requires duckdb.threads and duckdb.max_memory without aliases");

    DefineCustomStringVariable("duckdb.postgres_role", "LTAP reporting group", NULL,
                               &authority, "", PGC_POSTMASTER, GUC_SUPERUSER_ONLY, NULL, NULL, NULL);
    DefineCustomBoolVariable("duckdb.log_pg_explain", "Show LTAP report counters", NULL,
                             &trace, false, PGC_USERSET, 0, NULL, NULL, NULL);
    resource_limit("duckdb.threads", "DuckDB threads per report", &threads, 2, 1, 4, 0);
    resource_limit("duckdb.max_memory", "DuckDB memory per report", &memory_mib, 256, 1, 512, GUC_UNIT_MB);
    resource_limit("duckdb.async_threads", "DuckDB asynchronous workers", &async_threads, 0, 0, 0, 0);
    resource_limit("duckdb.max_workers_per_postgres_scan", "PostgreSQL workers", &scan_workers, 0, 0, 0, 0);
    resource_limit("duckdb.threads_for_postgres_scan", "PostgreSQL scan thread limit", &scan_threads, 2, 1, 4, 0);
    DefineCustomStringVariable("duckdb.max_temp_directory_size", "Required temporary file limit", NULL,
                               &temp_size, "", PGC_SUSET, 0, NULL, NULL, NULL);
    DefineCustomStringVariable("duckdb.allowed_directories", "Directory exceptions disable LTAP", NULL,
                               &directories, "", PGC_SUSET, 0, NULL, NULL, NULL);
    DefineCustomBoolVariable("duckdb.enable_external_access", "External access disables LTAP", NULL,
                             &external_access, true, PGC_SUSET, 0, NULL, NULL, NULL);
    DefineCustomBoolVariable("duckdb.allow_community_extensions", "Community extensions disable LTAP", NULL,
                             &community, false, PGC_SUSET, 0, NULL, NULL, NULL);
    DefineCustomBoolVariable("duckdb.allow_unsigned_extensions", "Unsigned extensions disable LTAP", NULL,
                             &unsigned_extensions, false, PGC_SUSET, 0, NULL, NULL, NULL);
    DefineCustomBoolVariable("duckdb.autoinstall_known_extensions", "Automatic installation disables LTAP", NULL,
                             &autoinstall, true, PGC_SUSET, 0, NULL, NULL, NULL);
    DefineCustomBoolVariable("duckdb.autoload_known_extensions", "Automatic loading disables LTAP", NULL,
                             &autoload, true, PGC_SUSET, 0, NULL, NULL, NULL);
    /* MarkGUCPrefixReserved alone warns and removes unknown placeholders.
     * Make a misspelled limit fatal instead of running with a default. */
    int count;
    struct config_generic **settings = get_guc_variables(&count);
    for (int i = 0; i < count; i++)
    {
        const char *name = settings[i]->name;
        if ((settings[i]->flags & GUC_CUSTOM_PLACEHOLDER) &&
            (pg_strncasecmp(name, "ltap.", 5) == 0 ||
             pg_strncasecmp(name, "duckdb.", 7) == 0))
            ereport(ERROR, (errcode(ERRCODE_UNDEFINED_OBJECT),
                            errmsg("unknown LTAP startup setting: %s", name)));
    }
    pfree(settings);
    MarkGUCPrefixReserved("duckdb");
    MarkGUCPrefixReserved("ltap");
}

void
_PG_init(void)
{
    check_preload();
    check_startup_settings();
    ltap_init();
    if (ltap_shared_enabled() && !ltap_replica_reports)
        elog(ERROR, "ltap.shared_groups requires ltap.replica_reports");
    replica_settings();
    previous_planner = planner_hook ? planner_hook : standard_planner;
    previous_start = ExecutorStart_hook ? ExecutorStart_hook : standard_ExecutorStart;
    previous_run = ExecutorRun_hook ? ExecutorRun_hook : standard_ExecutorRun;
    previous_finish = ExecutorFinish_hook ? ExecutorFinish_hook : standard_ExecutorFinish;
    previous_end = ExecutorEnd_hook ? ExecutorEnd_hook : standard_ExecutorEnd;
    planner_hook = replica_planner;
    ExecutorStart_hook = replica_start;
    ExecutorRun_hook = replica_run;
    ExecutorFinish_hook = replica_finish;
    ExecutorEnd_hook = replica_end;
}

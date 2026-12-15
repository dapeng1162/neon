"""Cross-check PostgreSQL and CSN visibility on identical immutable snapshots."""

import time
from concurrent.futures import ThreadPoolExecutor

import psycopg2

MODES = ("legacy", "csn", "verify")


def snapshot(cur, ap, serializable=False):
    isolation = "SERIALIZABLE" if serializable else "REPEATABLE READ"
    cur.execute(f"BEGIN ISOLATION LEVEL {isolation} READ ONLY")
    cur.execute(f"SET LOCAL csn_read_safe={'on' if ap else 'off'}")


def check_visibility(connect, scalar, wait_for_replication, stop, control):
    first, second, active = (connect() for _ in range(3))
    tp, ap, imported_tp, imported_ap, probe = (connect() for _ in range(5))
    rows = "SELECT array_agg(i ORDER BY i) FROM csn_cases"
    checks = "SELECT csn_visibility_checks_total FROM pg_csn_stats()"
    control.execute("CREATE TABLE csn_cases (i int PRIMARY KEY)")
    control.execute("INSERT INTO csn_cases VALUES (0)")
    before = scalar(control, "SELECT pg_safe_csn()")

    def compare(cur, expected, safe=None):
        for mode in MODES:
            cur.execute(f"SET LOCAL csn_visibility={mode}")
            assert scalar(cur, "SELECT pg_snapshot_csn()") == safe
            actual = scalar(cur, rows)
            assert actual == expected, (mode, actual, expected)

    def parallel(cur, expected, safe=None):
        # Force the whole aggregate into a worker, including the visibility check.
        cur.execute("SET LOCAL max_parallel_workers_per_gather=1")
        cur.execute("SET LOCAL debug_parallel_query=on")
        cur.execute("SET LOCAL parallel_leader_participation=off")
        cur.execute(f"EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) {rows}")
        plan = "\n".join(row[0] for row in cur.fetchall())
        assert "Workers Launched: 1" in plan, plan
        compare(cur, expected, safe)

    def reject_import(source, readonly, safe):
        probe.execute(
            "BEGIN ISOLATION LEVEL REPEATABLE READ " + ("READ ONLY" if readonly else "READ WRITE")
        )
        probe.execute(f"SET LOCAL csn_read_safe={'on' if safe else 'off'}")
        try:
            probe.execute("SET TRANSACTION SNAPSHOT %s", (source,))
        except psycopg2.errors.FeatureNotSupported as exc:
            assert "cannot mix safe CSN" in str(exc)
        else:
            raise AssertionError("import changed the visibility contract")
        finally:
            probe.execute("ROLLBACK")

    # A live XID with no WAL reservation and two reserved slots.  Overflow
    # pg_subtrans in a 2PC tree and roll back one sibling.
    active.execute("BEGIN")
    active.execute("INSERT INTO csn_cases VALUES (90)")
    first.execute("BEGIN")
    first.execute("SET LOCAL synchronous_commit=on")
    first.execute("INSERT INTO csn_cases VALUES (1)")
    second.execute("BEGIN")
    second.execute("INSERT INTO csn_cases VALUES (2)")
    for i in range(3, 76):
        second.execute("SAVEPOINT child")
        second.execute("INSERT INTO csn_cases VALUES (%s)", (i,))
        second.execute("RELEASE child")
    second.execute("SAVEPOINT discard")
    second.execute("INSERT INTO csn_cases VALUES (76)")
    second.execute("ROLLBACK TO discard")
    second.execute("PREPARE TRANSACTION 'csn_visibility'")
    second.execute("SET synchronous_commit=on")
    # This SSI snapshot remains importable during a later hole.
    serial = connect()
    snapshot(serial, True, serializable=True)
    assert scalar(serial, "SELECT pg_snapshot_csn()") == before
    serial_id = scalar(serial, "SELECT pg_export_snapshot()")

    with ThreadPoolExecutor(2) as pool:
        held = []

        def hold(cur, sql):
            pid = cur.connection.get_backend_pid()
            held.append((pid, pool.submit(cur.execute, sql)))
            wait_for_replication(pid)

        def release():
            pid, future = held[0]
            control.execute(f"SELECT pg_cancel_backend({pid})")
            future.result(timeout=5)
            held.pop(0)

        try:
            hold(first, "COMMIT")
            hold(second, "COMMIT PREPARED 'csn_visibility'")
            control.execute("UPDATE csn_cases SET i=100 WHERE i=0")
            assert scalar(
                control,
                "SELECT csn_hole_count=2 AND csn_inflight_count=2 FROM pg_csn_stats()",
            )
            n = scalar(control, checks)
            snapshot(tp, False)
            compare(tp, [100])
            assert scalar(control, checks) > n
            snapshot(ap, True)
            compare(ap, [0], before)
            tp_id = scalar(tp, "SELECT pg_export_snapshot()")
            ap_id = scalar(ap, "SELECT pg_export_snapshot()")
            reject_import(tp_id, True, True)
            reject_import(ap_id, True, False)
            reject_import(ap_id, False, True)

            snapshot(probe, True, serializable=True)
            probe.execute("SET TRANSACTION SNAPSHOT %s", (serial_id,))
            compare(probe, [0], before)
            probe.execute("COMMIT")
            serial.execute("COMMIT")
            snapshot(probe, True, serializable=True)
            for _ in range(3):
                probe.execute("SAVEPOINT retry")
                try:
                    probe.execute(rows)
                except psycopg2.errors.SerializationFailure as exc:
                    assert "commit hole" in str(exc), exc
                    probe.execute("ROLLBACK TO retry")
                else:
                    raise AssertionError("SSI accepted a stale safe prefix")
            probe.execute("SET LOCAL csn_read_safe=off")
            compare(probe, [100])
            probe.execute("COMMIT")
            assert all(not job.done() for _, job in held)

            release()
            assert scalar(control, "SELECT csn_hole_count=1 FROM pg_csn_stats()")
            snapshot(probe, True)
            assert scalar(probe, rows) == [0, 1]
            probe.execute("COMMIT")
            assert scalar(probe, rows) == [1, 100]
            assert not held[0][1].done()
        finally:
            try:
                while held:
                    release()
            finally:
                if held:
                    stop("immediate")

    active.execute("COMMIT")
    control.execute("INSERT INTO csn_cases VALUES (200)")
    assert scalar(control, rows) == [*range(1, 76), 90, 100, 200]
    assert scalar(control, "SELECT csn_hole_count=0 FROM pg_csn_stats()")
    # Import after retirement.  The old holes must still be excluded even
    # when the CSNs are now below the *current* safe prefix.
    for source, token, target, safe, expected in (
        (tp, tp_id, imported_tp, None, [100]),
        (ap, ap_id, imported_ap, before, [0]),
    ):
        compare(source, expected, safe)
        snapshot(target, safe is not None)
        target.execute("SET TRANSACTION SNAPSHOT %s", (token,))
        source.execute("COMMIT")
        target.execute("SET LOCAL csn_read_safe=off")
        control.execute("VACUUM FREEZE csn_cases")
        parallel(target, expected, safe)
        target.execute("COMMIT")

    # SSI with an overlapping writer needs a real serializable snapshot.
    active.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
    active.execute("UPDATE csn_cases SET i=201 WHERE i=200")
    snapshot(probe, True, serializable=True)
    assert scalar(probe, "SELECT pg_snapshot_csn() = pg_safe_csn()")
    assert scalar(probe, "SELECT count(*) FROM csn_cases WHERE i=200") == 1
    assert scalar(
        probe,
        "SELECT EXISTS (SELECT FROM pg_locks WHERE pid=pg_backend_pid() AND mode='SIReadLock')",
    )
    active.execute("ROLLBACK")
    probe.execute("COMMIT")
    assert scalar(control, "SELECT csn_visibility_mismatch_total=0 FROM pg_csn_stats()")
    check_write_skew(connect, scalar, control)
    check_imported_temp(connect, scalar, wait_for_replication, stop, control)
    check_tp_cached(connect, scalar, control)
    for ap_mode in (False, True):
        for mode in ("detach", "index", "reindex"):
            check_handoff(connect, scalar, control, mode, ap_mode)
            check_handoff(connect, scalar, control, mode, ap_mode, inherited=True)


def check_write_skew(connect, scalar, control):
    left, right = connect(), connect()
    control.execute("CREATE TABLE csn_guard (i int PRIMARY KEY, available bool)")
    control.execute("INSERT INTO csn_guard VALUES (1,true), (2,true)")
    count = "SELECT count(*) FROM csn_guard WHERE available"
    for mode in MODES:
        control.execute("UPDATE csn_guard SET available=true")
        for cur in (left, right):
            cur.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
            cur.execute(f"SET LOCAL csn_visibility={mode}")
            cur.execute("SET LOCAL csn_read_safe=on")
            assert scalar(cur, "SELECT pg_snapshot_csn()") is None
            assert scalar(cur, count) == 2
        left.execute("UPDATE csn_guard SET available=false WHERE i=1")
        right.execute("UPDATE csn_guard SET available=false WHERE i=2")
        left.execute("COMMIT")
        try:
            right.execute("COMMIT")
        except psycopg2.errors.SerializationFailure:
            right.execute("ROLLBACK")
        else:
            raise AssertionError(f"write skew undetected in {mode}")
        assert scalar(control, count) == 1


def check_imported_temp(connect, scalar, wait_for_replication, stop, control):
    """The exporting backend cannot pin another session's local TEMP horizon."""
    owner, exporter, slow = connect(), connect(), connect("template1")
    owner.execute("CREATE TEMP TABLE csn_local AS SELECT generate_series(1,10000) AS i")
    owner.execute("CREATE INDEX csn_local_idx ON csn_local(i)")
    owner.execute("CREATE TEMP VIEW csn_local_view AS SELECT * FROM csn_local")
    owner.execute("SET enable_seqscan=off")
    owner.execute("SET plan_cache_mode=force_generic_plan")
    owner.execute("PREPARE csn_cached(int) AS SELECT count(*) FROM csn_local WHERE i >= $1")
    cached = "EXECUTE csn_cached(1)"
    assert scalar(owner, cached) == 10000
    owner.execute(f"EXPLAIN (COSTS OFF) {cached}")
    assert "csn_local_idx" in " ".join(row[0] for row in owner.fetchall())
    temp_oid = int(scalar(owner, "SELECT 'csn_local'::regclass::oid"))
    owner.execute("""
        CREATE FUNCTION csn_temp_size(oid) RETURNS bigint LANGUAGE plpgsql
        VOLATILE PARALLEL SAFE AS $$
        BEGIN
            RETURN pg_relation_size($1::regclass);
        END;
        $$
    """)
    slow.execute("CREATE TABLE csn_temp_gate (i int)")
    before = scalar(control, "SELECT pg_safe_csn()")
    slow.execute("BEGIN")
    slow.execute("SET LOCAL synchronous_commit=on")
    slow.execute("INSERT INTO csn_temp_gate VALUES (1)")
    pid = slow.connection.get_backend_pid()
    count = "SELECT count(*) FROM csn_local"
    with ThreadPoolExecutor(1) as pool:
        pending = pool.submit(slow.execute, "COMMIT")
        try:
            wait_for_replication(pid)
            owner.execute("DELETE FROM csn_local")
            snapshot(owner, True)
            assert scalar(owner, cached) == 10000
            owner.execute("COMMIT")
            snapshot(exporter, True)
            assert scalar(exporter, "SELECT pg_snapshot_csn()") == before
            token = scalar(exporter, "SELECT pg_export_snapshot()")
        finally:
            try:
                control.execute(f"SELECT pg_cancel_backend({pid})")
                pending.result(timeout=5)
            finally:
                if not pending.done():
                    stop("immediate")

    owner.execute("VACUUM (FREEZE, TRUNCATE ON) csn_local")
    assert scalar(owner, "SELECT pg_relation_size('csn_local')") == 0
    # Registration during export alone cannot help.  The exporter can
    # delay exporting this same old snapshot until after VACUUM.
    late = scalar(exporter, "SELECT pg_export_snapshot()")
    for token_id in (token, late):
        snapshot(owner, True)
        owner.execute("SET TRANSACTION SNAPSHOT %s", (token_id,))
        owner.execute("SET LOCAL csn_read_safe=off")
        assert scalar(owner, "SELECT pg_snapshot_csn()") == before
        assert scalar(owner, "SELECT count(*) FROM csn_cases") == 78
        worker = f"SELECT csn_temp_size({temp_oid}::oid)"
        owner.execute("SET LOCAL debug_parallel_query=on")
        owner.execute("SET LOCAL max_parallel_workers_per_gather=1")
        owner.execute(f"EXPLAIN (COSTS OFF) {worker}")
        assert "Gather" in " ".join(row[0] for row in owner.fetchall())
        for sql in (
            count,
            cached,
            "SELECT count(*) FROM csn_local_view",
            "SELECT i FROM csn_local WHERE i=1",
            "SELECT pg_relation_size('csn_local_idx')",
            worker,
        ):
            owner.execute("SAVEPOINT expect_error")
            try:
                owner.execute(sql)
            except psycopg2.errors.FeatureNotSupported as exc:
                assert "imported safe CSN snapshot" in str(exc), exc
                if sql == worker:
                    assert "parallel worker" in str(exc), exc
                owner.execute("ROLLBACK TO expect_error")
            else:
                raise AssertionError(
                    f"imported AP snapshot read TEMP using {sql}: {owner.fetchall()}"
                )
        owner.execute("COMMIT")
    exporter.execute("COMMIT")

    # Normal TP imports and local AP reads retain access to TEMP.
    owner.execute("INSERT INTO csn_local VALUES (1)")
    snapshot(exporter, False)
    token = scalar(exporter, "SELECT pg_export_snapshot()")
    snapshot(owner, False)
    owner.execute("SET TRANSACTION SNAPSHOT %s", (token,))
    assert scalar(owner, cached) == 1
    owner.execute("COMMIT")
    exporter.execute("COMMIT")
    snapshot(owner, True)
    assert scalar(owner, cached) == 1
    owner.execute("COMMIT")


def wait_on(control, scalar, ddl, blocker, job):
    pid = ddl.connection.get_backend_pid()
    reader = blocker.connection.get_backend_pid()
    for _ in range(500):
        if job.done():
            job.result()
            return False
        if scalar(control, f"SELECT {reader}=ANY(pg_blocking_pids({pid}))"):
            return True
        time.sleep(0.01)
    raise AssertionError(f"DDL {pid} did not wait for {reader}")


def check_tp_cached(connect, scalar, control):
    """Changing snapshot contents does not necessarily change TransactionXmin."""
    pin, old, ddl = (connect() for _ in range(3))
    control.execute("CREATE TABLE csn_cached_parent (i int) PARTITION BY LIST(i)")
    control.execute("CREATE TABLE csn_cached_one PARTITION OF csn_cached_parent FOR VALUES IN (1)")
    control.execute("CREATE TABLE csn_cached_two PARTITION OF csn_cached_parent FOR VALUES IN (2)")
    control.execute("INSERT INTO csn_cached_parent VALUES (1),(2)")
    statement = "ALTER TABLE csn_cached_parent DETACH PARTITION csn_cached_two CONCURRENTLY"
    rows = "SELECT array_agg(i ORDER BY i) FROM csn_cached_parent"
    pin.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
    xmin = scalar(pin, "SELECT pg_current_xact_id()::text")
    snapshot(old, False)
    assert scalar(old, "SELECT pg_snapshot_xmin(pg_current_snapshot())::text") == xmin
    with ThreadPoolExecutor(1) as pool:
        job = pool.submit(ddl.execute, statement)
        try:
            assert wait_on(control, scalar, ddl, pin, job)
            old.execute("SET plan_cache_mode=force_generic_plan")
            old.execute("PREPARE scan_cached AS " + rows)
            assert scalar(old, "EXECUTE scan_cached") == [1, 2]
            old.execute("COMMIT")
            assert scalar(old, "SELECT pg_snapshot_xmin(pg_current_snapshot())::text") == xmin
            expected = scalar(old, rows)
            cached = scalar(old, "EXECUTE scan_cached")
            assert expected == cached == [1], (expected, cached)
        finally:
            old.execute("ROLLBACK")
            pin.execute("ROLLBACK")
            job.result(timeout=5)


def check_handoff(connect, scalar, control, mode, ap, *, inherited=False):
    """A saved snapshot can migrate between backends after DDL enumerates VXIDs."""
    table = f"csn_move_{mode}_{int(ap)}_{int(inherited)}"
    ddl, source, target, last, fresh = (connect() for _ in range(5))
    pin = connect("template1")
    readers = [source, target, last, fresh, pin]
    if mode == "detach":
        control.execute(f"CREATE TABLE {table}(i int) PARTITION BY LIST(i)")
        control.execute(f"CREATE TABLE {table}_one PARTITION OF {table} FOR VALUES IN (1)")
        control.execute(f"CREATE TABLE {table}_two PARTITION OF {table} FOR VALUES IN (2)")
        statement = f"ALTER TABLE {table} DETACH PARTITION {table}_two CONCURRENTLY"
    else:
        control.execute(f"CREATE TABLE {table}(i int)")
        if mode == "reindex":
            control.execute(f"CREATE INDEX {table}_idx ON {table}(i)")
            statement = f"REINDEX INDEX CONCURRENTLY {table}_idx"
        else:
            statement = f"CREATE INDEX CONCURRENTLY {table}_idx ON {table}(i)"
    control.execute(f"INSERT INTO {table} VALUES (1),(2)")
    rows = f"SELECT i FROM {table} WHERE i>=1 ORDER BY i"
    pin.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
    xmin = scalar(pin, "SELECT pg_current_xact_id()::text")
    # Reuse a former importer as an ordinary reader. All transaction
    # end paths must clear the marker, including PREPARE TRANSACTION.
    snapshot(source, False)
    previous = scalar(source, "SELECT pg_export_snapshot()")
    fresh.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
    fresh.execute("SET TRANSACTION SNAPSHOT %s", (previous,))
    if mode == "reindex":
        fresh.execute("SELECT pg_current_xact_id()")
        fresh.execute("PREPARE TRANSACTION 'former_importer'")
        fresh.execute("COMMIT PREPARED 'former_importer'")
    elif mode == "index":
        fresh.execute("SELECT pg_current_xact_id()")
        fresh.execute("ROLLBACK")
    else:
        fresh.execute("COMMIT")
    source.execute("COMMIT")
    snapshot(source, ap)
    if inherited:
        # The original exporter is gone before DDL sees its first holder.
        root, relay = connect(), connect()
        readers.extend((root, relay))
        snapshot(root, ap)
        original = scalar(root, "SELECT pg_export_snapshot()")
        source.execute("SET TRANSACTION SNAPSHOT %s", (original,))
        root.execute("COMMIT")
    token = scalar(source, "SELECT pg_export_snapshot()")
    if mode != "detach":
        control.execute(f"DELETE FROM {table} WHERE i=1")
    with ThreadPoolExecutor(1) as pool:
        job = pool.submit(ddl.execute, statement)
        try:
            assert wait_on(control, scalar, ddl, source, job)
            # A fresh local snapshot can share the old xmin due to a different
            # database.  It must not extend the DDL wait after the first pass.
            snapshot(fresh, False)
            assert scalar(fresh, "SELECT pg_snapshot_xmin(pg_current_snapshot())::text") == xmin
            if inherited:
                # Reuse the original backend for a new snapshot. Hand it off
                # twice and keep the last importer open until DDL finishes.
                snapshot(root, ap)
                newer = scalar(root, "SELECT pg_export_snapshot()")
                for sender, receiver in ((root, relay), (relay, root)):
                    snapshot(receiver, ap)
                    receiver.execute("SET TRANSACTION SNAPSHOT %s", (newer,))
                    newer = scalar(receiver, "SELECT pg_export_snapshot()")
                    sender.execute("COMMIT")
                pid = root.connection.get_backend_pid()
                assert (
                    scalar(
                        control, f"SELECT backend_xmin::text FROM pg_stat_activity WHERE pid={pid}"
                    )
                    == xmin
                )
                boundary = "pg_snapshot_csn()" if ap else "pg_snapshot_xmax(pg_current_snapshot())"
                assert scalar(root, f"SELECT {boundary}") != scalar(source, f"SELECT {boundary}")
            for exporter, importer in ((source, target), (target, last)):
                snapshot(importer, ap)
                importer.execute("SET TRANSACTION SNAPSHOT %s", (token,))
                token = scalar(importer, "SELECT pg_export_snapshot()")
                exporter.execute("COMMIT")
                if not wait_on(control, scalar, ddl, importer, job):
                    importer.execute("SET LOCAL enable_seqscan=off")
                    importer.execute(rows)
                    raise AssertionError(f"{mode} lost snapshot on transfer: {importer.fetchall()}")
            last.execute(rows)
            assert last.fetchall() == [(1,), (2,)]
            last.execute("COMMIT")
            if inherited and wait_on(control, scalar, ddl, root, job):
                raise AssertionError(f"{mode} followed an unrelated new snapshot")
            job.result(timeout=5)
            control.execute(rows)
            assert control.fetchall() == ([(1,)] if mode == "detach" else [(2,)])
        finally:
            for cur in readers:
                cur.execute("ROLLBACK")
            job.result(timeout=5)
            for cur in (*readers, ddl):
                cur.connection.close()

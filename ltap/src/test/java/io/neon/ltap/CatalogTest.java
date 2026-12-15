package io.neon.ltap;

import static io.neon.ltap.Model.*;
import static org.junit.jupiter.api.Assertions.*;

import io.neon.ltap.Catalog.Snapshot;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class CatalogTest {
    @TempDir Path directory;

    private Catalog catalog() throws SQLException {
        return new Catalog(directory.resolve("catalog.db"), directory.toUri().toString());
    }

    @Test
    void unsignedLsnOrderingAndIdentitySurviveRestart() throws Exception {
        Catalog catalog = catalog();
        var publisher = new Publisher(catalog, (name, image, old, csn) -> {
            throw new AssertionError("Unexpected staging");
        });
        assertNull(catalog.latest("g_1"));
        for (String csn : List.of("0/F", "0/10", "0/FFFFFFFF", "1/0", "7FFFFFFF/FFFFFFFF",
                "80000000/0", "FFFFFFFF/FFFFFFFF")) {
            var batch = new Batch("tenant/timeline", csn, Map.of());
            var result = publisher.publish("g_1", batch);
            assertEquals(result, catalog().latest("g_1"));
            assertEquals(result, catalog.pinned(result.namespace()));
            assertEquals(result, publisher.publish("g_1", batch));
            assertThrows(IllegalStateException.class, () ->
                    publisher.publish("g_1", new Batch("tenant/branch", csn, Map.of())));
        }
        assertEquals(7, catalog.namespaces().size());
        assertEquals("g_1_ffffffffffffffff", catalog.latest("g_1").namespace());
        assertThrows(IllegalStateException.class, () ->
                publisher.publish("g_1", new Batch("tenant/timeline", "1/0", Map.of())));
        var other = new Catalog(directory.resolve("catalog.db"), "s3://other/root");
        assertThrows(IllegalStateException.class, () -> other.latest("g_1"));
        assertThrows(IllegalArgumentException.class, () -> Catalog.key("1/100000000"));
        assertThrows(IllegalArgumentException.class, () -> Catalog.key("-1/2"));
    }

    @Test
    void competingWritersCannotCombineSnapshots() throws Exception {
        var first = catalog();
        var second = catalog();
        var relation = new Relation(1L, List.of(new Column(1, "id", 23, -1)));
        var image = new Image(relation, List.of(List.of(1)));
        var batch = new Batch("db", "1/2", Map.of("a", image, "b", image));
        var ready = new CyclicBarrier(2);
        var ids = new AtomicInteger();
        Publisher.Stager stage = (name, input, previous, csn) -> {
            int id = ids.incrementAndGet();
            try {
                ready.await(5, TimeUnit.SECONDS);
            } catch (Exception ex) {
                throw new IOException(ex);
            }
            return new Pointer(input.relation(), id, "file:///metadata/" + id);
        };
        var pool = Executors.newFixedThreadPool(2);
        try {
            var one = pool.submit(() -> new Publisher(first, stage).publish("g", batch));
            var two = pool.submit(() -> new Publisher(second, stage).publish("g", batch));
            Snapshot winner = one.get(20, TimeUnit.SECONDS);
            assertEquals(winner, two.get(20, TimeUnit.SECONDS));
            assertEquals(winner, first.latest("g"));
            assertEquals(batch.tables().keySet(), winner.tables().keySet());
            assertEquals(1, second.namespaces().size());
            assertEquals(4, ids.get());
            var next = new Snapshot("g", "1/3", "db", Map.of());
            first.commit(winner, next);
            assertThrows(IllegalStateException.class, () ->
                    second.commit(winner, new Snapshot("g", "1/4", "db", winner.tables())));
            assertEquals(next, second.latest("g"));
            assertEquals(winner, second.pinned(winner.namespace()));
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void rejectUnsupportedIdentifiersAndOversizedBatches() throws Exception {
        for (String schema : List.of("pg_temp", "pg_catalog", "information_schema", "x.y", "X", "x\"")) {
            assertThrows(IllegalArgumentException.class, () ->
                    new PgSource("jdbc:postgresql:db", schema, 1, 1, 1));
        }
        var rows = new PgSource.Budget(1, 4096);
        rows.startRow(2);
        rows.account(null);
        assertThrows(SQLException.class, () -> rows.startRow(1));
        var bytes = new PgSource.Budget(3, 1024);
        bytes.startRow(2);
        bytes.account("a".repeat(128));
        assertThrows(SQLException.class, () -> bytes.account(ByteBuffer.allocate(800)));
        assertThrows(SQLException.class, () -> new PgSource.Budget(10, 1).startRow(1));
    }
}

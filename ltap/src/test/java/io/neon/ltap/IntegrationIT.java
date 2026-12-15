package io.neon.ltap;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.List;
import java.util.Objects;
import java.util.Random;
import java.util.UUID;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.rest.RESTCatalog;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Run explicitly with -Dtest=IntegrationIT against a dedicated PG17 CSNLOG writer. */
class IntegrationIT {
    private final String group = "ltap_" + UUID.randomUUID().toString().replace("-", "");
    private final String url = Objects.requireNonNull(System.getenv("LTAP_JDBC_URL"), "LTAP_JDBC_URL");
    private final PgSource source = new PgSource(url, group, 1000, 1 << 20, 10000);

    @Test
    void publishAndPin(@TempDir Path directory) throws Exception {
        String user = Objects.requireNonNull(System.getenv("PGUSER"), "PGUSER");
        String root = System.getenv().getOrDefault("LTAP_WAREHOUSE", directory.toUri().toString());
        var catalog = new Catalog(directory.resolve("catalog.db"), root);
        try (var db = DriverManager.getConnection(url, user, System.getenv("PGPASSWORD"));
             var sql = db.createStatement();
             var warehouse = new Warehouse(root);
             var server = new RestServer(catalog, warehouse, 0)) {
            String uri = "http://127.0.0.1:" + server.port();
            var publisher = new Publisher(catalog, warehouse);
            sql.execute("CREATE SCHEMA " + group);
            try (var ap = ApRead.connect(uri)) {
                sql.execute("SET search_path = " + group);
                sql.execute("CREATE TABLE docs (id int, payload bytea, code char(8))");
                sql.execute("ALTER TABLE docs ALTER COLUMN payload SET STORAGE EXTERNAL");
                sql.execute("CREATE TABLE totals (n bigint)");
                byte[] bytes = new byte[100000];
                new Random(1).nextBytes(bytes);
                try (var insert = db.prepareStatement("INSERT INTO docs VALUES (1, ?, 'abc')")) {
                    insert.setBytes(1, bytes);
                    insert.executeUpdate();
                }
                sql.execute("INSERT INTO totals VALUES (1)");
                var first = publish(publisher, uri);
                verifyPair(ap, first, 1, bytes);

                db.setAutoCommit(false);
                sql.execute("UPDATE docs SET id = 2");
                verifyPair(ap, publish(publisher, uri), 1, bytes);
                sql.execute("UPDATE totals SET n = 2");
                var savepoint = db.setSavepoint();
                sql.execute("DELETE FROM docs");
                db.rollback(savepoint);
                db.commit();
                sql.execute("DELETE FROM totals");
                db.rollback();
                var second = publish(publisher, uri);
                assertNotEquals(first.get("namespace"), second.get("namespace"));
                verifyPair(ap, second, 2, bytes);

                sql.execute("LOCK TABLE totals IN ACCESS EXCLUSIVE MODE");
                assertEquals("55P03", assertThrows(SQLException.class, source::read).getSQLState());
                db.rollback();
                db.setAutoCommit(true);
                assertThrows(SQLException.class, () -> new PgSource(url, group, 1, 1 << 20, 10000).read());
                assertThrows(SQLException.class, () -> new PgSource(url, group, 5, 4096, 10000).read());
                sql.execute("ALTER TABLE docs ENABLE ROW LEVEL SECURITY");
                assertThrows(SQLException.class, source::read);
                sql.execute("ALTER TABLE docs DISABLE ROW LEVEL SECURITY");
                sql.execute("CREATE UNLOGGED TABLE unsupported (id int)");
                assertThrows(SQLException.class, source::read);
                sql.execute("DROP TABLE unsupported");
                sql.execute("ALTER TABLE docs ADD COLUMN note numeric");
                assertThrows(IllegalArgumentException.class, source::read);
                assertEquals(second, head(uri));

                sql.execute("ALTER TABLE docs ALTER COLUMN note TYPE text");
                var add = publish(publisher, uri);
                assertEquals(4, table(ap, add, "docs").schema().columns().size());
                sql.execute("ALTER TABLE docs ALTER COLUMN note TYPE bigint USING note::bigint");
                var widened = publish(publisher, uri);
                assertEquals("long", table(ap, widened, "docs").schema().findType("note").toString());
                verifyPair(ap, widened, 2, bytes);
                sql.execute("ALTER TABLE docs DROP COLUMN note");
                sql.execute("ALTER TABLE docs RENAME TO history");
                sql.execute("TRUNCATE history");
                sql.execute("DROP TABLE totals");
                var changed = publish(publisher, uri);
                var ns = Namespace.of(changed.get("namespace").asText());
                assertEquals(List.of(TableIdentifier.of(ns, "history")), ap.listTables(ns));
                try (var rows = IcebergGenerics.read(table(ap, changed, "history")).build()) {
                    assertFalse(rows.iterator().hasNext());
                }
                sql.execute("DROP TABLE history");
                sql.execute("CREATE TABLE history (id int)");
                var recreated = publish(publisher, uri);
                assertNotEquals(table(ap, changed, "history").uuid(), table(ap, recreated, "history").uuid());
                sql.execute("DROP TABLE history");
                assertTrue(publish(publisher, uri).get("tables").isEmpty());
                verifyPair(ap, first, 1, bytes);
                verifyPair(ap, second, 2, bytes);
            } finally {
                if (!db.getAutoCommit()) {
                    db.rollback();
                    db.setAutoCommit(true);
                }
                sql.execute("DROP SCHEMA " + group + " CASCADE");
            }
        }
    }

    private JsonNode head(String uri) throws IOException {
        return new ObjectMapper().readTree(URI.create(uri + "/v1/groups/" + group).toURL());
    }

    private JsonNode publish(Publisher publisher, String uri) throws Exception {
        var snapshot = publisher.publish(group, source.read());
        var pinned = head(uri);
        assertEquals(snapshot.csn(), pinned.get("csn").asText());
        assertEquals(snapshot.namespace(), pinned.get("namespace").asText());
        return pinned;
    }

    private static Table table(RESTCatalog ap, JsonNode pinned, String name) {
        var table = ap.loadTable(TableIdentifier.of(pinned.get("namespace").asText(), name));
        assertEquals(pinned.get("tables").get(name).asLong(), table.currentSnapshot().snapshotId());
        return table;
    }

    private static void verifyPair(RESTCatalog ap, JsonNode pinned, int expected, byte[] bytes)
            throws IOException {
        try (var docs = IcebergGenerics.read(table(ap, pinned, "docs")).build();
             var totals = IcebergGenerics.read(table(ap, pinned, "totals")).build()) {
            var rows = docs.iterator();
            var row = rows.next();
            assertEquals(expected, row.getField("id"));
            assertEquals(ByteBuffer.wrap(bytes), row.getField("payload"));
            assertEquals("abc     ", row.getField("code"));
            assertFalse(rows.hasNext());
            var counts = totals.iterator();
            assertEquals((long) expected, counts.next().getField("n"));
            assertFalse(counts.hasNext());
        }
    }
}

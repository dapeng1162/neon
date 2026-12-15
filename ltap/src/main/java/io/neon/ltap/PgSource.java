package io.neon.ltap;

import static io.neon.ltap.Model.*;

import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.iceberg.MetadataColumns;
import org.postgresql.PGResultSetMetaData;
import org.postgresql.core.Oid;

/** One direct writer session per batch. No connection is held while publishing. */
record PgSource(String jdbcUrl, String schema, int maxRows, long maxBytes, int waitMs) {
    PgSource {
        Model.identifier(schema);
        if (schema.startsWith("pg_") || schema.equals("information_schema")) {
            throw new IllegalArgumentException("A user schema is required");
        }
        if (!jdbcUrl.startsWith("jdbc:postgresql:") || maxRows <= 0 || maxBytes <= 0 || waitMs <= 0) {
            throw new IllegalArgumentException("Expected a PostgreSQL JDBC URL and positive limits");
        }
    }

    Batch read() throws SQLException, InterruptedException {
        Properties options = new Properties();
        options.setProperty("ApplicationName", "ltap-publisher");
        options.setProperty("connectTimeout", "10");
        options.setProperty("socketTimeout", "60");
        options.setProperty("databaseMetadataCacheFields", "0");
        for (String key : List.of("user", "password")) {
            String value = System.getenv("PG" + key.toUpperCase(java.util.Locale.ROOT));
            if (value != null) options.setProperty(key, value);
        }
        try (Connection db = DriverManager.getConnection(jdbcUrl, options);
             Statement sql = db.createStatement()) {
            sql.execute("SET search_path = pg_catalog");
            sql.execute("SET statement_timeout = '30s'");
            sql.execute("SET lock_timeout = '1s'");
            int pid = checkWriter(sql);
            var expected = discover(db);
            db.setAutoCommit(false);
            sql.execute("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE READ ONLY NOT DEFERRABLE");
            sql.execute("SET LOCAL csn_read_safe = on");
            sql.execute("SET LOCAL row_security = off");
            sql.execute("SET LOCAL transaction_timeout = '60s'");

            // LOCK and SET take no query snapshot. Lock before the first query so a
            // TRUNCATE or heap rewrite cannot invalidate a cut we already selected.
            for (String table : expected.keySet()) {
                sql.execute("LOCK TABLE ONLY " + qualified(table) + " IN ACCESS SHARE MODE NOWAIT");
            }
            Batch batch = extract(db, sql, expected);
            db.commit();
            db.setAutoCommit(true);
            awaitPublication(db, pid, batch.csn());
            return batch;
        }
    }

    private static int checkWriter(Statement sql) throws SQLException {
        try (ResultSet rs = sql.executeQuery("""
                SELECT pg_backend_pid()
                WHERE current_setting('server_version_num')::int / 10000 = 17
                  AND current_setting('server_encoding') = 'UTF8'
                  AND NOT pg_is_in_recovery()
                  AND current_setting('csn_read_safe', true) IS NOT NULL
                """)) {
            if (!rs.next()) throw new SQLException("Expected a UTF8 PG17 CSNLOG writer");
            return rs.getInt(1);
        }
    }

    private Batch extract(Connection db, Statement sql, Map<String, Relation> expected)
            throws SQLException {
        String csn;
        String identity;
        // The CSN kernel rejects an SSI snapshot that straddles a commit hole.
        try (ResultSet rs = sql.executeQuery("""
                SELECT pg_snapshot_csn(), current_setting('neon.tenant_id', true),
                       current_setting('neon.timeline_id', true), datname, oid
                FROM pg_database WHERE datname = current_database()
                """)) {
            if (!rs.next() || rs.getString(1) == null || rs.getString(1).equals("0/0")) {
                throw new SQLException("No safe CSN snapshot");
            }
            csn = rs.getString(1);
            String tenant = rs.getString(2);
            String timeline = rs.getString(3);
            if (tenant == null && timeline == null) {
                try (Statement probe = db.createStatement();
                     ResultSet system = probe.executeQuery("SELECT system_identifier FROM pg_control_system()")) {
                    system.next();
                    identity = "standalone/" + system.getString(1);
                }
            } else {
                if (tenant == null || timeline == null
                        || !tenant.matches("[0-9a-fA-F]{32}") || !timeline.matches("[0-9a-fA-F]{32}")) {
                    throw new SQLException("Incomplete Neon timeline identity");
                }
                identity = "neon/" + tenant + "/" + timeline;
            }
            identity += "/" + rs.getLong(5) + "/" + schema + "/" + rs.getString(4);
        }

        var relations = discover(db);
        if (!relations.equals(expected)) throw new SQLException("Source schema changed during locking");
        var locked = new java.util.HashSet<Long>();
        try (ResultSet rs = sql.executeQuery("""
                SELECT relation FROM pg_locks
                WHERE pid = pg_backend_pid() AND locktype = 'relation'
                  AND granted AND mode = 'AccessShareLock'
                """)) {
            while (rs.next()) locked.add(rs.getLong(1));
        }
        var budget = new Budget(maxRows, maxBytes);
        var tables = new LinkedHashMap<String, Image>();
        for (var entry : relations.entrySet()) {
            Relation relation = entry.getValue();
            if (!locked.contains(relation.oid())) throw new SQLException("Missing source table lock");
            tables.put(entry.getKey(), scan(db, entry.getKey(), relation, budget));
        }
        return new Batch(identity, csn, tables);
    }

    // Resolve the entire group twice. The outer join distinguishes an empty
    // schema from a missing one and keeps unsupported zero-column tables visible.
    private Map<String, Relation> discover(Connection db) throws SQLException {
        String query = """
                SELECT c.relname, c.oid, c.relkind = 'r' AND c.relpersistence = 'p'
                         AND NOT c.relrowsecurity AND NOT c.relispartition AND am.amname = 'heap'
                         AND NOT EXISTS (SELECT FROM pg_inherits
                                         WHERE inhparent = c.oid OR inhrelid = c.oid),
                       a.attnum, a.attname, a.atttypid, a.atttypmod
                  FROM pg_namespace n
                  LEFT JOIN pg_class c ON c.relnamespace = n.oid AND c.relkind IN ('r','p','f')
                  LEFT JOIN pg_am am ON c.relam = am.oid
                  LEFT JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
                 WHERE n.nspname = ?
                 ORDER BY c.oid, a.attnum
                """;
        var result = new LinkedHashMap<String, Relation>();
        try (var statement = db.prepareStatement(query)) {
            statement.setString(1, schema);
            try (ResultSet rs = statement.executeQuery()) {
                if (!rs.next()) throw new SQLException("Missing source schema");
                do {
                    if (rs.getString(1) == null) break;
                    String table = Model.identifier(rs.getString(1));
                    if (!rs.getBoolean(3) || rs.getString(5) == null) {
                        throw new SQLException("Unsupported source table: " + table);
                    }
                    String name = Model.identifier(rs.getString(5));
                    if (MetadataColumns.isMetadataColumn(name)) {
                        throw new SQLException("Reserved Iceberg column: " + name);
                    }
                    int oid = rs.getInt(6);
                    Warehouse.type(oid);
                    long id = rs.getLong(2);
                    Relation relation = result.computeIfAbsent(table, ignored -> new Relation(id, new ArrayList<>()));
                    relation.columns().add(new Column(rs.getInt(4), name, oid, rs.getInt(7)));
                } while (rs.next());
            }
        }
        return result;
    }

    private Image scan(Connection db, String table, Relation relation, Budget budget) throws SQLException {
        List<Column> columns = relation.columns();
        String fields = columns.stream().map(c -> quote(c.name())).collect(Collectors.joining(", "));
        String query = "SELECT " + fields + " FROM ONLY " + qualified(table);
        List<List<Object>> rows = new ArrayList<>();
        try (Statement cursor = db.createStatement()) {
            cursor.setFetchSize(64);
            try (ResultSet rs = cursor.executeQuery(query)) {
                // ALTER SCHEMA can change name resolution despite table locks. PGJDBC
                // resolves the wire table OID + attnum against our frozen catalogs.
                // Check even empty results, where a per-row tableoid check cannot work.
                var origin = rs.getMetaData().unwrap(PGResultSetMetaData.class);
                for (int i = 0; i < columns.size(); i++) {
                    if (!schema.equals(origin.getBaseSchemaName(i + 1))
                            || !table.equals(origin.getBaseTableName(i + 1))
                            || !columns.get(i).name().equals(origin.getBaseColumnName(i + 1))) {
                        throw new SQLException("Source relation changed: " + table);
                    }
                }
                while (rs.next()) {
                    budget.startRow(columns.size());
                    var row = new ArrayList<Object>(columns.size());
                    for (int i = 0; i < columns.size(); i++) {
                        Object value = switch (columns.get(i).oid()) {
                            case Oid.INT2, Oid.INT4 -> rs.getInt(i + 1);
                            case Oid.INT8 -> rs.getLong(i + 1);
                            case Oid.BOOL -> rs.getBoolean(i + 1);
                            case Oid.TEXT, Oid.BPCHAR, Oid.VARCHAR -> rs.getString(i + 1);
                            case Oid.BYTEA -> rs.getBytes(i + 1);
                            default -> throw new SQLException("Unsupported source type");
                        };
                        if (rs.wasNull()) value = null;
                        if (value instanceof byte[] bytes) value = ByteBuffer.wrap(bytes);
                        budget.account(value);
                        row.add(value);
                    }
                    rows.add(row);
                }
            }
        }
        return new Image(relation, rows);
    }

    private String qualified(String table) {
        return quote(schema) + "." + quote(table);
    }

    private static String quote(String name) {
        return "\"" + Model.identifier(name) + "\"";
    }

    private void awaitPublication(Connection db, int pid, String csn) throws SQLException, InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(waitMs);
        try (var poll = db.prepareStatement("SELECT pg_backend_pid(), pg_published_csn() >= ?::pg_lsn")) {
            poll.setString(1, csn);
            do {
                try (var rs = poll.executeQuery()) {
                    if (!rs.next() || rs.getInt(1) != pid) throw new SQLException("Source session changed");
                    if (rs.getBoolean(2)) return;
                }
                Thread.sleep(Math.min(50, waitMs));
            } while (System.nanoTime() - deadline < 0);
        }
        throw new SQLException("Durable CSN did not reach " + csn);
    }

    /** Conservative accounting for retained values and row/column overhead. */
    static final class Budget {
        private int rows;
        private long bytes;

        Budget(int rows, long bytes) {
            this.rows = rows;
            this.bytes = bytes;
        }

        void startRow(int columns) throws SQLException {
            if (--rows < 0) throw new SQLException("Batch row limit exceeded");
            charge(128L + 80L * columns);
        }

        void account(Object value) throws SQLException {
            if (value instanceof String text) charge(2L * text.length());
            if (value instanceof ByteBuffer binary) charge(binary.remaining());
        }

        private void charge(long cost) throws SQLException {
            bytes -= cost;
            if (bytes < 0) throw new SQLException("Batch byte limit exceeded");
        }
    }
}

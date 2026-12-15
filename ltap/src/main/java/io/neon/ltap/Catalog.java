package io.neon.ltap;

import static io.neon.ltap.Model.Pointer;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import org.sqlite.SQLiteConfig;

/** Only committed, immutable group snapshots live here. No per-table head exists. */
final class Catalog {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Pattern NAMESPACE = Pattern.compile("([a-z_][a-z0-9_]{0,62})_([a-f0-9]{16})");
    private static final Pattern LSN = Pattern.compile("([0-9a-fA-F]{1,8})/([0-9a-fA-F]{1,8})");
    private final String url;
    private final String storage;

    record Snapshot(String group, String csn, String source, Map<String, Pointer> tables) {
        Snapshot {
            Model.identifier(group);
            key(csn);
            tables = Map.copyOf(tables);
        }

        String namespace() {
            return group + "_" + key(csn);
        }

        boolean alreadyPublished(String incomingSource, String incomingCsn) {
            if (!source.equals(incomingSource)) throw new IllegalStateException("Group source changed");
            int order = key(incomingCsn).compareTo(key(csn));
            if (order < 0) throw new IllegalStateException("CSN moved backwards");
            return order == 0;
        }
    }

    // Fixed-width big-endian hex sorts in unsigned LSN order, including bit 63.
    static String key(String csn) {
        var parts = LSN.matcher(csn);
        if (!parts.matches()) throw new IllegalArgumentException("Invalid CSN");
        return "%08x%08x".formatted(Long.parseLong(parts.group(1), 16), Long.parseLong(parts.group(2), 16));
    }

    Catalog(Path path, String warehouse) throws SQLException {
        url = "jdbc:sqlite:" + path.toUri();
        storage = warehouse + "\n" + System.getenv().getOrDefault("LTAP_S3_ENDPOINT", "");
        try (var db = connect(); var statement = db.createStatement()) {
            statement.execute("""
                    CREATE TABLE IF NOT EXISTS global_snapshots (
                        group_id TEXT NOT NULL,
                        csn_key TEXT NOT NULL,
                        source TEXT NOT NULL,
                        storage TEXT NOT NULL,
                        csn TEXT NOT NULL,
                        table_snapshots TEXT NOT NULL,
                        published_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                        PRIMARY KEY (group_id, csn_key)
                    ) WITHOUT ROWID
                    """);
        }
    }

    private Connection connect() throws SQLException {
        var config = new SQLiteConfig();
        config.setBusyTimeout(5000);
        config.setSynchronous(SQLiteConfig.SynchronousMode.FULL);
        return config.createConnection(url);
    }

    Snapshot latest(String group) throws SQLException, IOException {
        return lookup(Model.identifier(group), null);
    }

    Snapshot pinned(String namespace) throws SQLException, IOException {
        var parts = NAMESPACE.matcher(namespace);
        if (!parts.matches()) return null;
        return lookup(parts.group(1), parts.group(2));
    }

    private Snapshot lookup(String group, String key) throws SQLException, IOException {
        String query = """
                SELECT storage, csn, source, table_snapshots
                FROM global_snapshots WHERE group_id = ?
                """ + (key == null ? "ORDER BY csn_key DESC LIMIT 1" : "AND csn_key = ?");
        try (var db = connect(); var stmt = db.prepareStatement(query)) {
            stmt.setString(1, group);
            if (key != null) stmt.setString(2, key);
            try (var rows = stmt.executeQuery()) {
                if (!rows.next()) return null;
                if (!storage.equals(rows.getString(1))) throw new IllegalStateException("Warehouse changed");
                return new Snapshot(group, rows.getString(2), rows.getString(3),
                        JSON.readValue(rows.getString(4), new TypeReference<>() {}));
            }
        }
    }

    List<List<String>> namespaces() throws SQLException {
        var result = new ArrayList<List<String>>();
        try (var db = connect(); var stmt = db.prepareStatement("""
                SELECT group_id, csn_key FROM global_snapshots WHERE storage = ?
                ORDER BY group_id, csn_key DESC
                """)) {
            stmt.setString(1, storage);
            try (var rows = stmt.executeQuery()) {
                while (rows.next()) result.add(List.of(rows.getString(1) + "_" + rows.getString(2)));
            }
        }
        return result;
    }

    Snapshot commit(Snapshot base, Snapshot next) throws SQLException, IOException {
        if (base != null && (!base.group().equals(next.group())
                || base.alreadyPublished(next.source(), next.csn()))) {
            throw new IllegalArgumentException("Expected a newer snapshot for the same group");
        }
        // A single SQLite write statement serializes the head check and the
        // insert. IS compares NULLs too, so first publication is also a CAS.
        try (var db = connect(); var stmt = db.prepareStatement("""
                INSERT INTO global_snapshots (group_id, csn_key, source, storage, csn, table_snapshots)
                SELECT ?, ?, ?, ?, ?, ?
                WHERE (SELECT max(csn_key) FROM global_snapshots WHERE group_id = ?) IS ?
                """)) {
            stmt.setString(1, next.group());
            stmt.setString(2, key(next.csn()));
            stmt.setString(3, next.source());
            stmt.setString(4, storage);
            stmt.setString(5, next.csn());
            stmt.setString(6, JSON.writeValueAsString(next.tables()));
            stmt.setString(7, next.group());
            stmt.setString(8, base == null ? null : key(base.csn()));
            if (stmt.executeUpdate() == 1) return next;
        }
        Snapshot winner = latest(next.group());
        if (winner != null && winner.alreadyPublished(next.source(), next.csn())) return winner;
        throw new IllegalStateException("Group advanced during staging, retry the entire batch");
    }
}

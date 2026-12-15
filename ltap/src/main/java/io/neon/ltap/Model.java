package io.neon.ltap;

import java.util.List;
import java.util.Map;

/** The typed hand-off between the source, immutable files, and the catalog. */
final class Model {
    private Model() {}

    static String identifier(String name) {
        if (!name.matches("[a-z_][a-z0-9_]{0,62}")) {
            throw new IllegalArgumentException("Expected a lowercase SQL identifier");
        }
        return name;
    }

    record Column(int attnum, String name, int oid, int typmod) {}
    record Relation(long oid, List<Column> columns) {}
    record Image(Relation relation, List<List<Object>> rows) {}
    record Batch(String source, String csn, Map<String, Image> tables) {}
    record Pointer(Relation relation, long snapshotId, String metadataLocation) {}
}

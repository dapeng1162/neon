package io.neon.ltap;

import static io.neon.ltap.Model.*;

import io.neon.ltap.Catalog.Snapshot;
import java.io.IOException;
import java.sql.SQLException;
import java.util.LinkedHashMap;

/** File preparation can fail independently. The catalog is the sole visibility boundary. */
record Publisher(Catalog catalog, Stager stager) {
    @FunctionalInterface
    interface Stager {
        Pointer stage(String table, Image image, Pointer previous, String csn) throws IOException;
    }

    Publisher(Catalog catalog, Warehouse warehouse) {
        this(catalog, warehouse::stage);
    }

    Snapshot publish(String group, Batch batch) throws SQLException, IOException {
        Snapshot base = catalog.latest(group);
        if (base != null && base.alreadyPublished(batch.source(), batch.csn())) return base;
        var tables = new LinkedHashMap<String, Pointer>();
        for (var entry : batch.tables().entrySet()) {
            String table = entry.getKey();
            Pointer previous = base == null ? null : base.tables().get(table);
            tables.put(table, stager.stage(table, entry.getValue(), previous, batch.csn()));
        }
        return catalog.commit(base, new Snapshot(group, batch.csn(), batch.source(), tables));
    }
}

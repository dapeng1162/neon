package io.neon.ltap;

import java.io.IOException;
import java.io.PrintStream;
import java.util.HashMap;
import java.util.Map;
import java.util.StringJoiner;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.Table;
import org.apache.iceberg.aws.s3.S3FileIOProperties;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.rest.RESTCatalog;

/** A standalone AP client. Its only inputs are a pinned REST namespace and object access. */
public final class ApRead {
    private ApRead() {}

    static RESTCatalog connect(String uri) {
        Map<String, String> options = new HashMap<>();
        options.put(CatalogProperties.URI, uri);
        String endpoint = System.getenv("LTAP_S3_ENDPOINT");
        if (endpoint != null) {
            options.put(S3FileIOProperties.ENDPOINT, endpoint);
            options.put(S3FileIOProperties.PATH_STYLE_ACCESS, "true");
        }
        var catalog = new RESTCatalog();
        catalog.initialize("ltap", options);
        return catalog;
    }

    static void printRows(Table table, long snapshotId, PrintStream out) throws IOException {
        int width = table.schema().columns().size();
        try (var rows = IcebergGenerics.read(table).useSnapshot(snapshotId).build()) {
            for (var row : rows) {
                // Iceberg may append an internal _pos when applying a deletion vector.
                var fields = new StringJoiner(", ", "Record(", ")");
                for (int i = 0; i < width; i++) {
                    fields.add(String.valueOf(row.get(i)));
                }
                out.println(fields);
            }
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 3) throw new IllegalArgumentException("Usage: ApRead URI NAMESPACE TABLE...");
        try (var catalog = connect(args[0])) {
            for (int i = 2; i < args.length; i++) {
                var table = catalog.loadTable(TableIdentifier.of(args[1], args[i]));
                long id = table.currentSnapshot().snapshotId();
                System.out.printf("table=%s snapshot=%d%n", args[i], id);
                printRows(table, id, System.out);
            }
        }
    }
}

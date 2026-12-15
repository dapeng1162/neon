package io.neon.ltap;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.neon.ltap.Model.Column;
import io.neon.ltap.Model.Image;
import io.neon.ltap.Model.Pointer;
import io.neon.ltap.Model.Relation;
import java.io.IOException;
import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.iceberg.BaseMetastoreTableOperations;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.aws.s3.S3FileIO;
import org.apache.iceberg.aws.s3.S3FileIOProperties;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.postgresql.core.Oid;

/** Immutable Iceberg files. Only the catalog can make a staged table visible. */
final class Warehouse implements AutoCloseable {
    private static final ObjectMapper JSON = new ObjectMapper();
    private final String root;
    private final FileIO io;

    Warehouse(String root) {
        URI uri = URI.create(root);
        if (uri.getUserInfo() != null || uri.getQuery() != null || uri.getFragment() != null) {
            throw new IllegalArgumentException("Warehouse URI cannot include credentials, query or fragment");
        }
        if ("file".equals(uri.getScheme()) && uri.getAuthority() == null
                && uri.getPath() != null && uri.getPath().startsWith("/")) {
            io = new HadoopFileIO();
        } else if ("s3".equals(uri.getScheme()) && uri.getHost() != null && uri.getPort() == -1) {
            String endpoint = System.getenv("LTAP_S3_ENDPOINT");
            io = new S3FileIO();
            io.initialize(endpoint == null ? Map.of() : Map.of(
                    S3FileIOProperties.ENDPOINT, endpoint,
                    S3FileIOProperties.PATH_STYLE_ACCESS, "true"));
        } else {
            throw new IllegalArgumentException("Expected file:///absolute/path or s3://bucket/prefix");
        }
        this.root = root.endsWith("/") ? root.substring(0, root.length() - 1) : root;
    }

    @Override
    public void close() {
        io.close();
    }

    JsonNode metadata(Pointer pointer) throws IOException {
        try (var input = io.newInputFile(pointer.metadataLocation()).newStream()) {
            var metadata = JSON.readTree(input);
            if (metadata == null || metadata.path("format-version").asInt() != 3
                    || metadata.path("current-snapshot-id").asLong() != pointer.snapshotId()) {
                throw new IOException("Iceberg metadata does not match catalog snapshot");
            }
            return metadata;
        }
    }

    Pointer stage(String name, Image image, Pointer previous, String csn) throws IOException {
        Relation relation = image.relation();
        boolean reuse = previous != null && canEvolve(previous.relation(), relation);
        var ops = new StagedTable(name, reuse ? previous.metadataLocation() : null);
        var table = new BaseTable(ops, name);
        if (!reuse) {
            List<Types.NestedField> fields = relation.columns().stream()
                    .map(c -> Types.NestedField.optional(c.attnum(), c.name(), type(c.oid())))
                    .toList();
            String location = root + "/" + UUID.randomUUID();
            ops.commit(null, TableMetadata.newTableMetadata(
                    new Schema(fields), PartitionSpec.unpartitioned(), location, Map.of(
                            TableProperties.FORMAT_VERSION, "3",
                            TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED, "false")));
        } else {
            if (table.currentSnapshot().snapshotId() != previous.snapshotId()) {
                throw new IOException("Previous snapshot does not match catalog for " + name);
            }
            int oldSize = previous.relation().columns().size();
            if (oldSize < relation.columns().size()) {
                var update = table.updateSchema();
                for (Column c : relation.columns().subList(oldSize, relation.columns().size())) {
                    update.addColumn(c.name(), type(c.oid()));
                }
                update.commit();
            }
        }

        // The first snapshot and every new schema need a snapshot ID, even on empty tables.
        boolean needsSnapshot = !reuse || !previous.relation().equals(relation);
        SnapshotDiff.apply(table, image.rows(), csn, needsSnapshot);
        return new Pointer(relation, table.currentSnapshot().snapshotId(), ops.currentMetadataLocation());
    }

    private static boolean canEvolve(Relation old, Relation next) {
        int size = old.columns().size();
        return old.oid() == next.oid() && size <= next.columns().size()
                && old.columns().equals(next.columns().subList(0, size));
    }

    static Type type(int oid) {
        return switch (oid) {
            case Oid.BOOL -> Types.BooleanType.get();
            case Oid.BYTEA -> Types.BinaryType.get();
            case Oid.INT8 -> Types.LongType.get();
            case Oid.INT2, Oid.INT4 -> Types.IntegerType.get();
            case Oid.TEXT, Oid.BPCHAR, Oid.VARCHAR -> Types.StringType.get();
            default -> throw new IllegalArgumentException("Unsupported PG type OID " + oid);
        };
    }

    // Keep the current metadata location private to this attempt. Concurrent writers can
    // build on the same parent because Iceberg names each new metadata file with a UUID.
    private final class StagedTable extends BaseMetastoreTableOperations {
        private final String name;
        private String location;

        StagedTable(String name, String location) {
            this.name = name;
            this.location = location;
        }

        @Override
        protected String tableName() {
            return name;
        }

        @Override
        public FileIO io() {
            return io;
        }

        @Override
        protected void doRefresh() {
            refreshFromMetadataLocation(location, 2);
        }

        @Override
        protected void doCommit(TableMetadata base, TableMetadata next) {
            location = writeNewMetadata(next, currentVersion() + 1);
        }
    }
}

package io.neon.ltap;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.BaseDeleteLoader;
import org.apache.iceberg.data.GenericAppenderFactory;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.deletes.BaseDVFileWriter;
import org.apache.iceberg.io.DeleteWriteResult;
import org.apache.iceberg.io.OutputFileFactory;

/** Multiset difference between a bounded PG image and the last visible Iceberg rows. */
final class SnapshotDiff {
    private SnapshotDiff() {}

    static void apply(Table table, List<List<Object>> rows, String csn, boolean needsSnapshot)
            throws IOException {
        // Lists compare by contents, including nulls and the remaining bytes of each ByteBuffer.
        Map<List<Object>, Integer> remaining = new LinkedHashMap<>();
        for (List<Object> row : rows) {
            remaining.merge(row, 1, Integer::sum);
        }

        var delta = table.newRowDelta();
        if (table.currentSnapshot() != null) {
            delta.validateFromSnapshot(table.currentSnapshot().snapshotId());
            DeleteWriteResult deletes = subtractPrevious(table, remaining);
            deletes.rewrittenDeleteFiles().forEach(delta::removeDeletes);
            deletes.deleteFiles().forEach(delta::addDeletes);
            if (!needsSnapshot && deletes.deleteFiles().isEmpty() && remaining.isEmpty()) {
                return;
            }
        }
        if (!remaining.isEmpty()) {
            delta.addRows(writeParquet(table, remaining));
        }
        delta.set("safe_csn", csn).set("safe_commit_lsn", csn).commit();
    }

    private static DeleteWriteResult subtractPrevious(Table table, Map<List<Object>, Integer> remaining)
            throws IOException {
        var fields = new ArrayList<>(table.schema().columns());
        int width = fields.size();
        fields.add(MetadataColumns.FILE_PATH);
        fields.add(MetadataColumns.ROW_POSITION);

        var writer = deletionWriter(table);
        try (writer; var rows = IcebergGenerics.read(table).project(new Schema(fields)).build()) {
            for (var record : rows) {
                var row = new ArrayList<Object>(width);
                for (int i = 0; i < width; i++) {
                    row.add(record.get(i));
                }
                Integer count = remaining.get(row);
                if (count == null) {
                    writer.delete(record.get(width).toString(), record.get(width + 1, Long.class),
                            table.spec(), null);
                } else if (count == 1) {
                    remaining.remove(row);
                } else {
                    remaining.put(row, count - 1);
                }
            }
        }
        return writer.result();
    }

    private static BaseDVFileWriter deletionWriter(Table table) throws IOException {
        // Index by referenced data file, since one Puffin object can hold several DVs.
        Map<String, List<DeleteFile>> previous = new HashMap<>();
        try (var tasks = table.newScan().planFiles()) {
            for (var task : tasks) {
                if (!task.deletes().isEmpty()) {
                    previous.put(task.file().location(), task.deletes());
                }
            }
        }

        var loader = new BaseDeleteLoader(table.io()::newInputFile);
        var files = OutputFileFactory.builderFor(table, 0, 0).format(FileFormat.PUFFIN).build();
        return new BaseDVFileWriter(files, path -> {
            var old = previous.get(path);
            return old == null ? null : loader.loadPositionDeletes(old, path);
        });
    }

    private static DataFile writeParquet(Table table, Map<List<Object>, Integer> remaining)
            throws IOException {
        var files = OutputFileFactory.builderFor(table, 0, 0).format(FileFormat.PARQUET).build();
        var writer = new GenericAppenderFactory(table.schema())
                .newDataWriter(files.newOutputFile(), FileFormat.PARQUET, null);
        try (writer) {
            var record = GenericRecord.create(table.schema());
            for (var entry : remaining.entrySet()) {
                List<Object> row = entry.getKey();
                for (int i = 0; i < row.size(); i++) {
                    record.set(i, row.get(i));
                }
                for (int n = entry.getValue(); n > 0; n--) {
                    writer.write(record);
                }
            }
        }
        return writer.toDataFile();
    }
}

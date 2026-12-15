package io.neon.ltap;

import static org.junit.jupiter.api.Assertions.*;

import io.neon.ltap.Model.Column;
import io.neon.ltap.Model.Image;
import io.neon.ltap.Model.Pointer;
import io.neon.ltap.Model.Relation;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class WarehouseTest {
    private static final Column ID = new Column(1, "id", 23, -1);
    private static final Relation IDS = new Relation(123, List.of(ID));
    private Warehouse warehouse;

    @BeforeEach
    void prepare(@TempDir Path directory) {
        warehouse = new Warehouse(directory.toUri().toString());
    }

    @AfterEach
    void close() {
        warehouse.close();
    }

    private static Table open(Pointer pointer) {
        var table = new BaseTable(
                new StaticTableOperations(pointer.metadataLocation(), new HadoopFileIO()), "docs");
        assertEquals(pointer.snapshotId(), table.currentSnapshot().snapshotId());
        assertEquals(table.schema().schemaId(), table.currentSnapshot().schemaId());
        return table;
    }

    private static Map<List<Object>, Integer> counts(List<List<Object>> rows) {
        Map<List<Object>, Integer> result = new HashMap<>();
        rows.forEach(row -> result.merge(row, 1, Integer::sum));
        return result;
    }

    private static void verify(Pointer pointer, Image image) throws IOException {
        var table = open(pointer);
        List<List<Object>> rows = new ArrayList<>();
        try (var records = IcebergGenerics.read(table).useSnapshot(pointer.snapshotId()).build()) {
            for (var record : records) {
                var row = new ArrayList<>();
                for (int i = 0; i < table.schema().columns().size(); i++) {
                    row.add(record.get(i));
                }
                rows.add(row);
            }
        }
        assertEquals(counts(image.rows()), counts(rows));
    }

    private static Image ids(Integer... ids) {
        return new Image(IDS, Arrays.stream(ids).map(id -> List.<Object>of(id)).toList());
    }

    private static List<DeleteFile> vectors(Pointer p) throws IOException {
        var result = new ArrayList<DeleteFile>();
        try (var tasks = open(p).newScan().planFiles()) {
            for (var task : tasks) {
                assertEquals(FileFormat.PARQUET, task.file().format());
                assertTrue(task.deletes().size() <= 1);
                for (var file : task.deletes()) {
                    assertEquals(FileFormat.PUFFIN, file.format());
                    assertEquals(task.file().location(), file.referencedDataFile());
                    result.add(file);
                }
            }
        }
        return result;
    }

    @Test
    void apPrintsOnlyUserColumnsForSurvivorsAndNewRows() throws IOException {
        var first = warehouse.stage("docs", ids(1, 2, 3), null, "0/1");
        var next = warehouse.stage("docs", ids(2, 3, 4), first, "0/2");
        assertEquals(1, vectors(next).get(0).recordCount());
        var output = new ByteArrayOutputStream();
        try (var stream = new PrintStream(output)) {
            ApRead.printRows(open(next), next.snapshotId(), stream);
        }
        assertEquals(List.of("Record(2)", "Record(3)", "Record(4)"),
                output.toString().lines().sorted().toList());
    }

    @Test
    void replaceOneOfTwoVectorsInTheSamePuffinFile() throws IOException {
        var first = warehouse.stage("docs", ids(1, 2, 3), null, "0/1");
        var second = warehouse.stage("docs", ids(1, 2, 3, 4, 5, 6), first, "0/2");
        var third = warehouse.stage("docs", ids(2, 3, 5, 6), second, "0/3");
        var deletes = vectors(third);
        assertEquals(2, deletes.size());
        assertEquals(deletes.get(0).location(), deletes.get(1).location());
        assertNotEquals(deletes.get(0).contentOffset(), deletes.get(1).contentOffset());

        var fourth = warehouse.stage("docs", ids(3, 5, 6, 7), third, "0/4");
        var merged = vectors(fourth);
        assertEquals(List.of(1L, 2L), merged.stream().map(DeleteFile::recordCount).sorted().toList());
        assertNotEquals(merged.get(0).location(), merged.get(1).location());
        var empty = warehouse.stage("docs", ids(), fourth, "0/5");
        verify(empty, ids());
        verify(fourth, ids(3, 5, 6, 7));
        verify(third, ids(2, 3, 5, 6));
        verify(second, ids(1, 2, 3, 4, 5, 6));
        verify(first, ids(1, 2, 3));
    }

    @Test
    void typedMultisetAndV3Lineage() throws IOException {
        var relation = new Relation(10, List.of(ID, new Column(2, "code", 1042, 12),
                new Column(3, "payload", 17, -1), new Column(4, "large", 20, -1),
                new Column(5, "enabled", 16, -1)));
        byte[] bytes = new byte[100000];
        bytes[bytes.length - 1] = (byte) 0xff;
        List<Object> row = List.of(42, "公司      ", ByteBuffer.wrap(bytes), Long.MAX_VALUE, false);
        List<Object> nullable = Arrays.asList(null, "", null, Long.MIN_VALUE, null);
        var initial = new Image(relation, List.of(row, nullable, row));
        var first = warehouse.stage("docs", initial, null, "1/123");
        var metadata = warehouse.metadata(first);
        assertEquals(3, metadata.get("format-version").asInt());
        assertEquals(3, metadata.get("next-row-id").asLong());
        var snapshot = open(first).currentSnapshot();
        assertEquals(0L, snapshot.firstRowId());
        assertEquals(3L, snapshot.addedRows());
        assertEquals("1/123", snapshot.summary().get("safe_csn"));
        assertEquals("1/123", snapshot.summary().get("safe_commit_lsn"));

        var update = new Image(relation, List.of(nullable, row));
        var second = warehouse.stage("docs", update, first, "1/124");
        assertEquals(1, vectors(second).get(0).recordCount());
        assertEquals(3, warehouse.metadata(second).get("next-row-id").asLong());
        assertEquals(second, warehouse.stage("docs", update, second, "1/125"));
        verify(first, initial);
        verify(second, update);
    }

    @Test
    void newSchemaNeedsSnapshotEvenWithoutChangedRows() throws IOException {
        var add = new Relation(IDS.oid(), List.of(ID, new Column(3, "note", 25, -1)));
        var empty = warehouse.stage("docs", ids(), null, "0/1");
        var evolved = warehouse.stage("docs", new Image(add, List.of()), empty, "0/2");
        assertNotEquals(empty.snapshotId(), evolved.snapshotId());
        assertEquals(2, open(evolved).schema().columns().size());
        verify(empty, ids());

        var first = warehouse.stage("docs", ids(1), empty, "0/3");
        var image = new Image(add, List.of(Arrays.asList(1, null)));
        var next = warehouse.stage("docs", image, first, "0/4");
        assertNotEquals(first.snapshotId(), next.snapshotId());
        assertEquals(open(first).uuid(), open(next).uuid());
        assertEquals(open(first).schema().findField("id"), open(next).schema().findField("id"));
        assertEquals(1, warehouse.metadata(next).get("next-row-id").asLong());
        verify(first, ids(1));
        verify(next, image);
    }

    @Test
    void incompatibleDdlCreatesNewTableAndPreservesHistory() throws IOException {
        var initial = warehouse.stage("docs", ids(1), null, "0/1");
        for (Relation changed : List.of(
                new Relation(999, List.of(ID)),
                new Relation(IDS.oid(), List.of(new Column(2, "id", 23, -1))),
                new Relation(IDS.oid(), List.of(new Column(1, "renamed", 23, -1))),
                new Relation(IDS.oid(), List.of(new Column(1, "id", 25, -1))))) {
            var updated = warehouse.stage("docs", new Image(changed, List.of()), initial, "0/2");
            assertNotEquals(open(initial).uuid(), open(updated).uuid());
        }
        verify(initial, ids(1));
        var mismatch = new Pointer(IDS, initial.snapshotId() + 1, initial.metadataLocation());
        assertThrows(IOException.class, () -> warehouse.metadata(mismatch));
        assertThrows(IOException.class, () -> warehouse.stage("docs", ids(), mismatch, "0/3"));
        assertThrows(IllegalArgumentException.class, () -> Warehouse.type(9999));
    }
}

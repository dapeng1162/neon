package io.neon.ltap;

import static io.neon.ltap.Model.*;
import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.rest.RESTCatalog;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class RestServerTest {
    @TempDir Path directory;
    private final HttpClient client = HttpClient.newHttpClient();

    private String request(String method, String url, int status) throws Exception {
        var request = HttpRequest.newBuilder(URI.create(url))
                .method(method, HttpRequest.BodyPublishers.noBody()).build();
        var response = client.send(request, HttpResponse.BodyHandlers.ofString());
        assertEquals(status, response.statusCode(), response::body);
        return response.body();
    }

    private static Batch batch(String csn, int value) {
        var relation = new Relation(1, List.of(new Column(1, "id", 23, -1)));
        var image = new Image(relation, List.of(List.of(value)));
        return new Batch("private-source", csn, Map.of("a", image, "b", image));
    }

    private static void check(RESTCatalog reader, Namespace namespace, String name, int expected)
            throws IOException {
        var table = reader.loadTable(TableIdentifier.of(namespace, name));
        try (var rows = IcebergGenerics.read(table).build()) {
            var it = rows.iterator();
            assertEquals(expected, it.next().get(0));
            assertFalse(it.hasNext());
        }
    }

    @Test
    void standardReaderPinsGroupAcrossFailureAndSuccess() throws Exception {
        String root = directory.resolve("warehouse").toUri().toString();
        var catalog = new Catalog(directory.resolve("catalog.db"), root);
        try (var warehouse = new Warehouse(root);
             var server = new RestServer(catalog, warehouse, 0);
             var reader = new RESTCatalog()) {
            String uri = "http://127.0.0.1:" + server.port();
            String group = uri + "/v1/groups/g";
            request("GET", group, 404);
            var publisher = new Publisher(catalog, warehouse);
            var first = publisher.publish("g", batch("1/F", 1));
            String body = request("GET", group, 200);
            assertFalse(body.contains("private-source"));
            var head = new ObjectMapper().readTree(body);
            Namespace pinned = Namespace.of(head.get("namespace").asText());
            assertEquals(first.namespace(), pinned.toString());
            assertEquals("1/F", head.get("csn").asText());
            assertEquals(Long.toString(first.tables().get("a").snapshotId()), head.at("/tables/a").asText());
            reader.initialize("ltap", Map.of(CatalogProperties.URI, uri));
            assertEquals(List.of(pinned), reader.listNamespaces());
            assertTrue(reader.listNamespaces(pinned).isEmpty());
            assertEquals(2, reader.listTables(pinned).size());
            check(reader, pinned, "a", 1);

            var count = new AtomicInteger();
            var fault = new Publisher(catalog, (name, image, old, cut) -> {
                if (count.incrementAndGet() == 2) throw new IOException("Injected failure");
                return warehouse.stage(name, image, old, cut);
            });
            assertThrows(IOException.class, () -> fault.publish("g", batch("2/0", 2)));
            assertEquals(2, count.get());
            assertEquals(first, catalog.latest("g"));
            assertEquals(List.of(pinned), reader.listNamespaces());
            request("GET", uri + "/v1/namespaces/g_0000000200000000/tables/a", 404);

            var next = publisher.publish("g", batch("2/0", 2));
            check(reader, pinned, "b", 1);
            for (String table : List.of("a", "b")) {
                check(reader, Namespace.of(next.namespace()), table, 2);
            }
            String tables = uri + "/v1/namespaces/" + pinned + "/tables/";
            request("POST", tables + "a", 405);
            request("DELETE", tables + "b", 405);
            request("GET", tables + "missing", 404);
            request("GET", group + "%2Fother", 400);
            assertEquals(next, catalog.latest("g"));
        }
    }
}

package io.neon.ltap;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.neon.ltap.Catalog.Snapshot;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.apache.iceberg.rest.RESTUtil;
import org.apache.iceberg.rest.ResourcePaths;

/** Read-only Iceberg REST subset. Only group discovery resolves a moving head. */
final class RestServer implements AutoCloseable {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Map<String, Object> CONFIG = Map.of(
            "defaults", Map.of(), "overrides", Map.of(), "endpoints", List.of(
                    "GET " + ResourcePaths.V1_NAMESPACES,
                    "GET " + ResourcePaths.V1_NAMESPACE,
                    "GET " + ResourcePaths.V1_TABLES,
                    "GET " + ResourcePaths.V1_TABLE));
    private final Catalog catalog;
    private final Warehouse warehouse;
    private final HttpServer server;

    RestServer(Catalog catalog, Warehouse warehouse, int port) throws IOException {
        this.catalog = catalog;
        this.warehouse = warehouse;
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", port), 32);
        server.createContext("/", this::handle);
        server.start();
    }

    int port() {
        return server.getAddress().getPort();
    }

    @Override
    public void close() {
        server.stop(1);
    }

    private void handle(HttpExchange request) throws IOException {
        try (request) {
            Response response;
            if (!request.getRequestMethod().equals("GET")) {
                request.getResponseHeaders().set("Allow", "GET");
                response = error(405, "UnsupportedOperationException", "Read-only catalog");
            } else {
                try {
                    response = get(request.getRequestURI());
                } catch (IllegalArgumentException ex) {
                    response = error(400, "BadRequestException", "Invalid identifier");
                } catch (SQLException | IOException | RuntimeException ex) {
                    System.err.println("Catalog read failed: " + ex.getClass().getSimpleName());
                    response = error(500, "ServiceFailureException", "Catalog read failed");
                }
            }
            byte[] data = JSON.writeValueAsBytes(response.body());
            request.getResponseHeaders().set("Content-Type", "application/json");
            request.getResponseHeaders().set("Cache-Control", "no-store");
            request.sendResponseHeaders(response.code(), data.length);
            request.getResponseBody().write(data);
        }
    }

    private record Response(int code, Object body) {}

    private static Response error(int status, String type, String message) {
        return new Response(status, Map.of("error", Map.of("code", status, "type", type, "message", message)));
    }

    private Response get(URI uri) throws SQLException, IOException {
        String path = uri.getRawPath();
        if (path.equals("/v1/config")) return new Response(200, CONFIG);
        if (path.equals("/v1/namespaces")) {
            // Each cut is a top-level namespace and never has children.
            if (uri.getRawQuery() != null && !uri.getRawQuery().isEmpty()) {
                String parent = RESTUtil.decodeFormData(uri.getRawQuery()).get("parent");
                if (parent != null && !parent.isEmpty()) {
                    if (catalog.pinned(parent) == null) {
                        return error(404, "NoSuchNamespaceException", "Unknown namespace");
                    }
                    return new Response(200, Map.of("namespaces", List.of()));
                }
            }
            return new Response(200, Map.of("namespaces", catalog.namespaces()));
        }
        String[] parts = path.split("/", -1);
        if (parts.length == 4 && path.startsWith("/v1/groups/")) {
            Snapshot head = catalog.latest(parts[3]);
            if (head == null) return error(404, "NoSuchNamespaceException", "Unknown group");
            var ids = new TreeMap<String, String>();
            head.tables().forEach((name, pointer) -> ids.put(name, Long.toString(pointer.snapshotId())));
            return new Response(200, Map.of("namespace", head.namespace(), "csn", head.csn(), "tables", ids));
        }
        if (!path.startsWith("/v1/namespaces/") || parts.length > 6
                || (parts.length > 4 && !parts[4].equals("tables"))) {
            return error(404, "NotFoundException", "Unknown endpoint");
        }
        String ns = parts[3];
        Snapshot pinned = catalog.pinned(ns);
        if (pinned == null) return error(404, "NoSuchNamespaceException", "Unknown namespace");
        if (parts.length == 4) {
            return new Response(200, Map.of("namespace", List.of(ns), "properties", Map.of()));
        }
        if (parts.length == 5) {
            var ids = pinned.tables().keySet().stream().sorted()
                    .map(name -> Map.of("namespace", List.of(ns), "name", name)).toList();
            return new Response(200, Map.of("identifiers", ids));
        }
        var pointer = pinned.tables().get(parts[5]);
        if (pointer == null) return error(404, "NoSuchTableException", "Unknown table");
        return new Response(200, Map.of("metadata-location", pointer.metadataLocation(),
                "metadata", warehouse.metadata(pointer)));
    }
}

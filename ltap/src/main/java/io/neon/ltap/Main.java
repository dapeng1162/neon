package io.neon.ltap;

import java.nio.file.Path;
import java.sql.SQLException;
import java.util.concurrent.TimeUnit;

/** Stand-alone entry points. The catalog process never opens a PostgreSQL connection. */
public final class Main {
    private Main() {}

    public static void main(String[] args) throws Exception {
        if (args.length != 1 || !(args[0].equals("once") || args[0].equals("publish") || args[0].equals("serve"))) {
            throw new IllegalArgumentException("Usage: io.neon.ltap.Main once|publish|serve");
        }
        String root = required("LTAP_WAREHOUSE");
        Catalog catalog = new Catalog(Path.of(required("LTAP_CATALOG")), root);
        if (args[0].equals("serve")) {
            Warehouse warehouse = new Warehouse(root);
            RestServer server = new RestServer(catalog, warehouse, positive("LTAP_PORT", 8181));
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                server.close();
                warehouse.close();
            }));
            System.out.println("Iceberg REST catalog listening on http://127.0.0.1:" + server.port());
            return;
        }

        String group = Model.identifier(required("LTAP_GROUP"));
        PgSource source = new PgSource(required("LTAP_JDBC_URL"), required("LTAP_SCHEMA"),
                positive("LTAP_MAX_ROWS", 100_000), positive("LTAP_MAX_BYTES", 64 << 20),
                positive("LTAP_WAIT_MS", 10_000));
        int interval = positive("LTAP_INTERVAL_SECONDS", 15);
        boolean once = args[0].equals("once");
        try (Warehouse warehouse = new Warehouse(root)) {
            var publisher = new Publisher(catalog, warehouse);
            while (true) {
                try {
                    var snapshot = publisher.publish(group, source.read());
                    System.out.printf("published group=%s csn=%s namespace=%s tables=%d%n",
                            group, snapshot.csn(), snapshot.namespace(), snapshot.tables().size());
                    if (once) return;
                } catch (InterruptedException stop) {
                    Thread.currentThread().interrupt();
                    throw stop;
                } catch (Exception failure) {
                    // A retry always starts from a fresh connection and catalog head.
                    if (once) throw failure;
                    String reason = failure.getClass().getSimpleName();
                    if (failure instanceof SQLException sql) reason += " SQLSTATE=" + sql.getSQLState();
                    System.err.printf("publication failed group=%s reason=%s, retry in %ds%n",
                            group, reason, interval);
                }
                TimeUnit.SECONDS.sleep(interval);
            }
        }
    }

    private static String required(String key) {
        String value = System.getenv(key);
        if (value == null || value.isBlank()) throw new IllegalArgumentException("Missing " + key);
        return value;
    }

    private static int positive(String key, int fallback) {
        String value = System.getenv(key);
        if (value == null) return fallback;
        int n = Integer.parseInt(value);
        if (n <= 0) throw new IllegalArgumentException(key + " must be positive");
        return n;
    }
}

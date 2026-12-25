import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.cdc.connectors.base.options.StartupOptions;
import org.apache.flink.cdc.connectors.base.source.meta.split.SourceSplitSerializer;
import org.apache.flink.cdc.connectors.base.source.reader.IncrementalSourceReaderContext;
import org.apache.flink.cdc.connectors.postgres.source.PostgresDialect;
import org.apache.flink.cdc.connectors.postgres.source.config.PostgresSourceConfig;
import org.apache.flink.cdc.connectors.postgres.source.config.PostgresSourceConfigFactory;
import org.apache.flink.cdc.connectors.postgres.source.offset.PostgresOffsetFactory;
import org.apache.flink.cdc.connectors.postgres.source.reader.PostgresSourceReader;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.source.reader.synchronization.FutureCompletingBlockingQueue;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.apache.flink.util.UserCodeClassLoader;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/** Run in a fresh JVM against the disposable database provided by local_pg.py. */
public final class PoolRegression {
    private static final String HOST = System.getenv("PGHOST");
    private static final String DATABASE = System.getenv("PGDATABASE");
    private static final String USER = System.getenv("PGUSER");
    private static final String PASSWORD = System.getenv("PGPASSWORD");

    public static void main(String[] args) throws Exception {
        if (!"127.0.0.1".equals(HOST) || !"postgres".equals(DATABASE)) {
            throw new IllegalArgumentException("Use local_pg.py with a loopback PostgreSQL instance");
        }
        String url = "jdbc:postgresql://" + HOST + ":" + Integer.parseInt(System.getenv("PGPORT"))
                + "/" + DATABASE + "?ApplicationName=pool-regression-observer";
        try (Connection observer = DriverManager.getConnection(url, USER, PASSWORD)) {
            expectSessions(observer, "baseline");
            sharedReaders(observer);
            releaseHooks(observer);
            delayedClose(observer);
        }
        System.out.println("PASS PostgreSQL reader pool lifecycle");
    }

    static void singleReader(Connection observer, boolean baseline) throws Exception {
        Owner job = new Owner();
        int pid;
        try (Reader only = new Reader(job, 0, DATABASE)) {
            pid = only.pid();
            expectSessions(observer, "one pool leased", pid);
        }
        if (baseline) {
            Thread.sleep(500);
            expectSessions(observer, "old pool survived reader close", pid);
            System.out.println("REPRODUCED checkpoint-fix: after last reader close pooled sessions=1");
        } else {
            expectSessions(observer, "reader close reclaimed pool");
            System.out.println("PASS candidate: after last reader close pooled sessions=0");
            job.release();
        }
    }

    private static void sharedReaders(Connection observer) throws Exception {
        Owner job = new Owner();
        // template1 is readable in the disposable cluster. No DDL or replication slots are needed.
        try (Reader first = new Reader(job, 0, DATABASE);
                Reader second = new Reader(job, 1, DATABASE);
                Reader other = new Reader(job, 2, "template1")) {
            int shared = first.pid();
            int separate = other.pid();
            second.assertPid(shared);
            expectSessions(observer, "shared and independent pools", shared, separate);
            first.close();
            first.close();
            second.assertPid(shared);
            other.assertPid(separate);
            second.close();
            expectSessions(observer, "last reader for one database", separate);
            other.assertPid(separate);
            // A task attempt may restart before the job class loader is released.
            try (Reader retry = new Reader(job, 0, DATABASE)) {
                int current = retry.pid();
                expectSessions(observer, "retry", current, separate);
                first.close();
                retry.assertPid(current);
            }
            expectSessions(observer, "retry closed", separate);
        }
        expectSessions(observer, "all readers closed before loader release");
        job.release();
        System.out.println("PASS shared readers, per-database cleanup, repeated close and retry");
    }

    private static void releaseHooks(Connection observer) throws Exception {
        Owner abandoned = new Owner();
        Owner running = new Owner();
        try (Reader lost = new Reader(abandoned, 0, DATABASE);
                Reader sibling = new Reader(abandoned, 1, DATABASE);
                Reader independent = new Reader(abandoned, 2, "template1");
                Reader survivor = new Reader(running, 0, DATABASE)) {
            int original = lost.pid();
            sibling.assertPid(original);
            independent.pid();
            int live = survivor.pid();
            // One owner can have multiple readers and multiple pool IDs.
            abandoned.release();
            survivor.assertPid(live);
            expectSessions(observer, "other job survives release", live);
            lost.close();
            sibling.close();
            independent.close();
            survivor.assertPid(live);
            running.release();
            expectSessions(observer, "hook reclaimed final pool without reader close");
        }
        expectSessions(observer, "late close after hooks");
        System.out.println("PASS independent loader hooks and missing reader close");
    }

    private static void delayedClose(Connection observer) throws Exception {
        Owner previous = new Owner();
        Owner current = new Owner();
        try (Reader old = new Reader(previous, 0, DATABASE)) {
            old.pid();
            previous.release();
            expectSessions(observer, "old generation gone");
            try (Reader replacement = new Reader(current, 0, DATABASE)) {
                int live = replacement.pid();
                old.close();
                replacement.assertPid(live);
                expectSessions(observer, "late close cannot retire replacement", live);
            }
        }
        expectSessions(observer, "replacement closed");
        current.release();
        System.out.println("PASS delayed close after pool recreation");
    }

    private static void expectSessions(Connection observer, String step, Integer... pids)
            throws Exception {
        Set<Integer> expected = Set.of(pids);
        Set<Integer> actual = new HashSet<>();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        do {
            actual.clear();
            try (Statement statement = observer.createStatement();
                    ResultSet rows = statement.executeQuery(
                            "SELECT pid FROM pg_stat_activity WHERE usename = current_user"
                                    + " AND application_name = 'postgres-cdc-connector'")) {
                while (rows.next()) {
                    actual.add(rows.getInt(1));
                }
            }
            if (actual.equals(expected)) {
                return;
            }
            Thread.sleep(30);
        } while (System.nanoTime() < deadline);
        throw new AssertionError(step + ": expected PG backends " + expected + ", saw " + actual);
    }

    /** Flink returns a fresh facade for the same job loader, with hooks deduplicated by name. */
    private static final class Owner {
        private final ClassLoader loader = new ClassLoader(PoolRegression.class.getClassLoader()) {};
        private final Map<String, Runnable> hooks = new HashMap<>();

        UserCodeClassLoader facade() {
            return new UserCodeClassLoader() {
                @Override
                public ClassLoader asClassLoader() {
                    return loader;
                }

                @Override
                public void registerReleaseHookIfAbsent(String name, Runnable hook) {
                    hooks.putIfAbsent(name, hook);
                }
            };
        }

        void release() {
            if (hooks.isEmpty()) {
                throw new AssertionError("Reader did not register a class loader release hook");
            }
            hooks.values().forEach(Runnable::run);
            hooks.clear();
        }

        SourceReaderContext context(int index, Configuration config) {
            var metrics = UnregisteredMetricsGroup.createSourceReaderMetricGroup();
            return (SourceReaderContext) Proxy.newProxyInstance(loader,
                    new Class<?>[] {SourceReaderContext.class}, (proxy, method, args) -> {
                        switch (method.getName()) {
                            case "getIndexOfSubtask": return index;
                            case "currentParallelism": return 3;
                            case "metricGroup": return metrics;
                            case "getConfiguration": return config;
                            case "getUserCodeClassLoader": return facade();
                            case "getLocalHostName": return HOST;
                            case "sendSplitRequest":
                            case "sendSourceEventToCoordinator": return null;
                            default: throw new AssertionError("Unexpected context call " + method);
                        }
                    });
        }
    }

    private static final class Reader implements AutoCloseable {
        private final PostgresDialect dialect;
        private final PostgresSourceReader reader;

        Reader(Owner job, int index, String database) {
            PostgresSourceConfigFactory factory = new PostgresSourceConfigFactory();
            factory.database(database);
            factory.hostname(HOST).port(Integer.parseInt(System.getenv("PGPORT")))
                    .username(USER).password(PASSWORD).serverTimeZone("UTC")
                    .startupOptions(StartupOptions.snapshot()).connectionPoolSize(1);
            PostgresSourceConfig source = factory.create(index);
            dialect = new PostgresDialect(source);
            Configuration config = new Configuration();
            reader = new PostgresSourceReader(new FutureCompletingBlockingQueue<>(),
                    () -> { throw new AssertionError("No splits assigned"); },
                    (record, output, state) -> { throw new AssertionError("Unexpected record"); },
                    config, new IncrementalSourceReaderContext(job.context(index, config)),
                    source, new SourceSplitSerializer() {
                        @Override
                        public PostgresOffsetFactory getOffsetFactory() {
                            return new PostgresOffsetFactory();
                        }
                    }, dialect);
        }

        // Borrow through the same dialect as the reader. A one-connection pool fixes its PID.
        int pid() throws Exception {
            try (var jdbc = dialect.openJdbcConnection();
                    Statement statement = jdbc.connection().createStatement();
                    ResultSet rows = statement.executeQuery("SELECT pg_backend_pid()")) {
                if (!rows.next()) {
                    throw new AssertionError("PostgreSQL returned no backend PID");
                }
                return rows.getInt(1);
            }
        }

        void assertPid(int expected) throws Exception {
            int actual = pid();
            if (actual != expected) {
                throw new AssertionError("Active pool replaced backend " + expected + " with " + actual);
            }
        }

        @Override
        public void close() throws Exception {
            reader.close();
        }
    }
}

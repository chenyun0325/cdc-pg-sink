import io.debezium.relational.TableId;
import io.debezium.relational.history.TableChanges.TableChange;
import org.apache.flink.cdc.connectors.base.options.StartupOptions;
import org.apache.flink.cdc.connectors.base.relational.connection.JdbcConnectionPools;
import org.apache.flink.cdc.connectors.base.source.meta.split.SnapshotSplit;
import org.apache.flink.cdc.connectors.base.source.meta.split.SourceSplitBase;
import org.apache.flink.cdc.connectors.base.source.meta.split.StreamSplit;
import org.apache.flink.cdc.connectors.base.source.reader.external.FetchTask;
import org.apache.flink.cdc.connectors.base.source.reader.external.IncrementalSourceScanFetcher;
import org.apache.flink.cdc.connectors.postgres.source.PostgresDialect;
import org.apache.flink.cdc.connectors.postgres.source.config.PostgresSourceConfig;
import org.apache.flink.cdc.connectors.postgres.source.config.PostgresSourceConfigFactory;
import org.apache.flink.cdc.connectors.postgres.source.fetch.PostgresScanFetchTask;
import org.apache.flink.cdc.connectors.postgres.source.fetch.PostgresSourceFetchTaskContext;
import org.apache.flink.cdc.connectors.postgres.source.offset.PostgresOffsetFactory;
import org.apache.flink.cdc.connectors.shaded.org.apache.kafka.connect.data.Struct;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;

import java.sql.Connection;
import java.sql.DriverManager;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;

public final class ConnectionRegression {
    static final String DIRECT = "select count(*) from pg_stat_activity where "
            + "application_name = 'postgres-fetch-task-connection'";
    static final String IDLE_TX = DIRECT + " and state = 'idle in transaction'";
    static final String SLOTS = "select count(*) from pg_replication_slots where slot_name = 'cdc_probe_0'";
    static final RowType KEY = RowType.of(new LogicalType[]{new IntType()}, new String[]{"id"});
    static final int SPLITS = 8;
    final Connection observer;
    final PostgresSourceConfig config;
    final PostgresDialect dialect;
    final Map<TableId, TableChange> schemas;
    final TableId table;

    static void check(boolean ok, String description) {
        if (!ok) throw new AssertionError(description);
    }

    ConnectionRegression(Connection observer, boolean skip) throws Exception {
        this.observer = observer;
        var factory = new PostgresSourceConfigFactory();
        factory.hostname("127.0.0.1");
        factory.port(Integer.parseInt(System.getenv("PGPORT")));
        factory.database("postgres");
        factory.schemaList(new String[]{"public"});
        factory.tableList("public.cdc_probe");
        factory.username(System.getenv("PGUSER"));
        factory.password(System.getenv("PGPASSWORD"));
        factory.slotName("cdc_probe");
        factory.decodingPluginName("pgoutput");
        factory.startupOptions(StartupOptions.snapshot());
        factory.skipSnapshotBackfill(skip);
        factory.connectionPoolSize(1);
        config = factory.create(0);
        dialect = new PostgresDialect(config);
        schemas = dialect.discoverDataCollectionSchemas(config);
        check(schemas.size() == 1, "did not discover the test table");
        table = schemas.keySet().iterator().next();
    }

    SnapshotSplit split(int i) {
        return new SnapshotSplit(table, i, KEY, i == 0 ? null : new Object[]{i * 2 + 1},
                i == SPLITS - 1 ? null : new Object[]{i * 2 + 3}, null, schemas);
    }

    int count(String sql) throws Exception {
        try (var s = observer.createStatement(); var r = s.executeQuery(sql)) {
            check(r.next(), "count returned no rows");
            return r.getInt(1);
        }
    }

    void expect(String sql, int target) throws Exception {
        for (int n = 0; n < 100; ++n) {
            if (count(sql) == target) return;
            Thread.sleep(30);
        }
        throw new AssertionError(sql + " expected=" + target + " actual=" + count(sql));
    }

    // Observe real driver sessions. Keep the handles reachable to exclude GC from the measurement.
    void repeatedSplits(boolean baseline) throws Exception {
        var handles = new ArrayList<io.debezium.connector.postgresql.connection.PostgresConnection>();
        var ctx = new PostgresSourceFetchTaskContext(config, dialect) {
            @Override public void configure(SourceSplitBase split) {
                super.configure(split);
                handles.add(getConnection());
            }
        };
        var fetcher = new IncrementalSourceScanFetcher(ctx, 0);
        Set<Integer> ids = new HashSet<>();
        try {
            for (int i = 0; i < SPLITS; i++) {
                fetcher.submitTask(dialect.createFetchTask(split(i)));
                for (var it = fetcher.pollSplitRecords(); it != null; it = fetcher.pollSplitRecords()) {
                    while (it.hasNext()) {
                        for (var record : it.next().getSourceRecordList()) {
                            if (!ctx.isDataChangeRecord(record)) continue;
                            int id = ((Struct) record.key()).getInt32("id");
                            check(id >= 1 && id <= 2 * SPLITS && ids.add(id), "duplicate or invalid id " + id);
                        }
                    }
                }
                check(ids.size() == 2 * (i + 1), "wrong row count after split " + i);
                if (!baseline) expect(DIRECT, 0);
            }
            fetcher.close();
            // Older replication implementations may close the first split's JDBC handle too.
            if (baseline) {
                Thread.sleep(500);
                check(count(IDLE_TX) >= SPLITS - 2, "old JAR did not reproduce leaked transactions");
            } else {
                expect(DIRECT, 0);
                for (var c : handles) check(!c.isConnected(), "still connected after split");
            }
            System.out.printf("%s: splits=%d rows=%d residual direct=%d idle in transaction=%d%n",
                    baseline ? "REPRODUCED checkpoint-fix" : "PASS candidate",
                    SPLITS, ids.size(), count(DIRECT), count(IDLE_TX));
        } finally {
            fetcher.close();
            for (var c : handles) c.close();
        }
        expect(DIRECT, 0);
    }

    static void transaction(Connection c) throws Exception {
        c.setAutoCommit(false);
        try (var s = c.createStatement()) {
            s.execute("select * from public.cdc_probe");
        }
    }

    void reconfigure() throws Exception {
        var ctx = new PostgresSourceFetchTaskContext(config, dialect);
        try {
            ctx.configure(split(0));
            Connection old = ctx.getConnection().connection();
            transaction(old);
            expect(IDLE_TX, 1);
            ctx.configure(split(1));
            check(old.isClosed(), "previous JDBC handle not closed");
            expect(DIRECT, 1);
            try {
                ctx.configure(new SnapshotSplit(table, 2, KEY, null, null, null, schemas) {
                    @Override public Map<TableId, TableChange> getTableSchemas() {
                        throw new IllegalStateException("injected schema error");
                    }
                });
                throw new AssertionError("expected schema failure");
            } catch (IllegalStateException expected) {
                check("injected schema error".equals(expected.getMessage()), "unexpected failure");
            }
            expect(DIRECT, 0);
        } finally {
            ctx.close();
            ctx.close();
        }
        System.out.println("PASS context reuse, failed initialization and repeated close");
    }

    @SuppressWarnings("unchecked")
    void interruptedScan(boolean cancel) throws Exception {
        var ctx = new PostgresSourceFetchTaskContext(config, dialect);
        var fetcher = new IncrementalSourceScanFetcher(ctx, 0);
        var started = new CountDownLatch(1);
        var failed = new IllegalStateException("injected read error");
        try {
            fetcher.submitTask(new PostgresScanFetchTask(split(0)) {
                @Override protected void executeDataSnapshot(FetchTask.Context unused) throws Exception {
                    transaction(ctx.getConnection().connection());
                    started.countDown();
                    if (!cancel) throw failed;
                    Thread.sleep(60000);
                }
            });
            check(started.await(15, TimeUnit.SECONDS), "worker failed to open transaction");
            if (cancel) {
                expect(IDLE_TX, 1);
                if (!config.isSkipSnapshotBackfill()) expect(SLOTS, 1);
            } else {
                try {
                    while (fetcher.pollSplitRecords() != null) {}
                    throw new AssertionError("missing worker failure");
                } catch (RuntimeException ex) {
                    Throwable cause = ex;
                    while (cause != null && cause != failed) cause = cause.getCause();
                    check(cause == failed, "wrong exception " + ex);
                }
                expect(DIRECT, 0);
            }
        } finally {
            fetcher.close();
            fetcher.close();
        }
        check(fetcher.getExecutorService().isTerminated(), "orphan snapshot worker");
        expect(DIRECT, 0);
        expect(SLOTS, 0);
        System.out.printf("PASS %s skipBackfill=%s residual direct=0 backfill slots=0%n",
                cancel ? "cancel" : "read failure", config.isSkipSnapshotBackfill());
    }

    @SuppressWarnings("unchecked")
    void cancelActiveQuery() throws Exception {
        var ctx = new PostgresSourceFetchTaskContext(config, dialect);
        var fetcher = new IncrementalSourceScanFetcher(ctx, 0);
        try {
            fetcher.submitTask(new PostgresScanFetchTask(split(0)) {
                @Override protected void executeDataSnapshot(FetchTask.Context unused) throws Exception {
                    try (var s = ctx.getConnection().connection().createStatement()) {
                        s.execute("select pg_sleep(15)");
                    }
                }
            });
            expect(DIRECT + " and state='active' and wait_event='PgSleep'", 1);
            long start = System.nanoTime();
            fetcher.close();
            expect(DIRECT, 0);
            check(fetcher.getExecutorService().isTerminated(), "query worker still alive");
            check(System.nanoTime() - start < TimeUnit.SECONDS.toNanos(8),
                    "cancellation waited for the full SQL duration");
            System.out.printf("PASS cancelled 15s SQL, backend and worker released in %d ms%n",
                    TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start));
        } finally {
            fetcher.close();
        }
    }

    void streamSlot() throws Exception {
        var ctx = new PostgresSourceFetchTaskContext(config, dialect);
        var offsets = new PostgresOffsetFactory();
        ctx.configure(new StreamSplit(StreamSplit.STREAM_SPLIT_ID, offsets.createInitialOffset(),
                offsets.createNoStoppingOffset(), java.util.List.of(), schemas, 0));
        String global = "select count(*) from pg_replication_slots where slot_name='cdc_probe'";
        try {
            ctx.getReplicationConnection().createReplicationSlot();
            expect(global, 1);
        } finally {
            ctx.close();
            ctx.close();
        }
        expect(DIRECT, 0);
        expect(global + " and not active", 1);
        System.out.println("PASS global stream slot preserved, inactive after context close");
    }

    void submissionShutdown() throws Exception {
        var entering = new CountDownLatch(1);
        var cancelling = new CountDownLatch(1);
        var ctx = new PostgresSourceFetchTaskContext(config, dialect) {
            @Override public void configure(SourceSplitBase split) {
                entering.countDown();
                try {
                    check(cancelling.await(5, TimeUnit.SECONDS), "cancel did not start");
                } catch (InterruptedException e) {
                    throw new AssertionError(e);
                }
                super.configure(split);
            }
        };
        var fetcher = new IncrementalSourceScanFetcher(ctx, 0);
        var threads = Executors.newFixedThreadPool(2);
        try {
            var submit = threads.submit(() -> fetcher.submitTask(dialect.createFetchTask(split(0))));
            check(entering.await(5, TimeUnit.SECONDS), "configure did not start");
            var cancel = threads.submit(() -> {
                cancelling.countDown();
                fetcher.close();
            });
            submit.get(15, TimeUnit.SECONDS);
            cancel.get(15, TimeUnit.SECONDS);
            check(fetcher.getExecutorService().isTerminated(), "worker survived cancellation");
            expect(DIRECT, 0);
        } finally {
            threads.shutdownNow();
            fetcher.close();
        }
        // A rejected submission has no worker to run the normal finally block.
        var rejected = new IncrementalSourceScanFetcher(new PostgresSourceFetchTaskContext(config, dialect), 0);
        rejected.getExecutorService().shutdown();
        try {
            rejected.submitTask(dialect.createFetchTask(split(0)));
            throw new AssertionError("expected rejection");
        } catch (RejectedExecutionException expected) {
            expect(DIRECT, 0);
        } finally {
            rejected.close();
        }
        System.out.println("PASS concurrent submit/close and rejected submission");
    }

    public static void main(String[] args) throws Exception {
        boolean baseline = args.length == 1 && args[0].equals("baseline");
        String user = System.getenv("PGUSER");
        check("127.0.0.1".equals(System.getenv("PGHOST")) && "postgres".equals(System.getenv("PGDATABASE"))
                && user.matches("pgsrc_[a-f0-9]{10}"), "run via local_pg.py only");
        String url = "jdbc:postgresql://127.0.0.1:" + Integer.parseInt(System.getenv("PGPORT"))
                + "/postgres?ApplicationName=connection-regression-observer";
        try (Connection observer = DriverManager.getConnection(url, user, System.getenv("PGPASSWORD"));
                var stmt = observer.createStatement()) {
            stmt.execute("create table public.cdc_probe (id integer primary key, v text)");
            stmt.execute("insert into public.cdc_probe select n, 'value' from generate_series(1,16) n");
            var test = new ConnectionRegression(observer, true);
            try {
                System.out.println("PostgreSQL " + observer.getMetaData().getDatabaseProductVersion());
                test.repeatedSplits(baseline);
                if (!baseline) {
                    test.reconfigure();
                    test.interruptedScan(false);
                    test.interruptedScan(true);
                    test.submissionShutdown();
                    test.cancelActiveQuery();
                    test.streamSlot();
                    new ConnectionRegression(observer, false).interruptedScan(true);
                }
            } finally {
                JdbcConnectionPools.getInstance(test.dialect.getPooledDataSourceFactory()).clear();
            }
            try {
                PoolRegression.singleReader(observer, baseline);
            } finally {
                JdbcConnectionPools.getInstance(test.dialect.getPooledDataSourceFactory()).clear();
            }
            test.expect("select count(*) from pg_stat_activity where usename=current_user "
                    + "and pid<>pg_backend_pid() and backend_type in ('client backend','walsender')", 0);
        }
    }
}

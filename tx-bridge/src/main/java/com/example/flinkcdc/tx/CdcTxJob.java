package com.example.flinkcdc.tx;

import java.util.concurrent.atomic.AtomicReference;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.source.RichSourceFunction;

/** One ordered task hosts the JDBC apply callback and log engine together. */
public final class CdcTxJob {
    private CdcTxJob() {}

    public static void main(String[] args) throws Exception {
        runJob(args, "mysql");
    }

    public static void runJob(String[] args, String source) throws Exception {
        if (args.length != 2 || !args[0].equals("--config")) {
            throw new IllegalArgumentException("Usage: CdcTxJob --config mounted-config.yaml");
        }
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.addSource(new Worker(args[1], source), "transaction-log-worker")
                .uid("transaction-log-worker-v1").print();
        env.execute("uid-fenced-cdc");
    }

    static final class Worker extends RichSourceFunction<String> {
        private static final long serialVersionUID = 1L;
        private final String file;
        private final String source;
        private transient AtomicReference<AutoCloseable> active;
        private volatile boolean cancelled;

        Worker(String file, String source) {
            this.file = file;
            this.source = source;
        }

        @Override
        public void run(SourceContext<String> ignored) throws Exception {
            synchronized (this) {
                if (cancelled) {
                    return;
                }
                active = new AtomicReference<>();
            }
            BridgeMain.verifyDirection(file, source);
            BridgeMain.run(file, active);
        }

        @Override
        public synchronized void cancel() {
            cancelled = true;
            if (active != null) {
                AutoCloseable engine = active.getAndSet(() -> {});
                if (engine != null) {
                    BridgeMain.closeQuietly(engine);
                }
            }
        }
    }
}

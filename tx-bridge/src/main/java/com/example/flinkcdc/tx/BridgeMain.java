package com.example.flinkcdc.tx;

import io.debezium.embedded.Connect;
import io.debezium.engine.DebeziumEngine;
import io.debezium.engine.RecordChangeEvent;
import io.debezium.engine.format.ChangeEventFormat;
import java.io.ObjectInputStream;
import java.io.ObjectInputFilter;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Path;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.connect.source.SourceRecord;

public final class BridgeMain {
    private BridgeMain() {}

    public static void main(String[] args) throws Exception {
        runCommand(args, "mysql");
    }

    public static void runCommand(String[] args, String expectedSource) throws Exception {
        if (args.length != 2 || !args[0].equals("--config")) {
            throw new IllegalArgumentException("Usage: BridgeMain --config mounted-config.yaml");
        }
        verifyDirection(args[1], expectedSource);
        run(args[1], new AtomicReference<>());
    }

    static void verifyDirection(String file, String expectedSource) throws Exception {
        if (!BridgeConfig.load(Path.of(file)).source.equals(expectedSource)) {
            throw new IllegalArgumentException("This job requires source.type=" + expectedSource);
        }
    }

    public static void run(String file, AtomicReference<AutoCloseable> active) throws Exception {
        BridgeConfig cfg = BridgeConfig.load(Path.of(file));
        Path offsetPath = Path.of(cfg.sourceProperties.getProperty("offset.storage.file.filename"));
        Path lockPath = Path.of(offsetPath + ".lock");
        AtomicReference<Throwable> failure = new AtomicReference<>();
        try (FileChannel state = FileChannel.open(lockPath, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
                FileLock lock = state.tryLock();
                JdbcTransactionSink sink = new JdbcTransactionSink(cfg)) {
            if (lock == null) {
                throw new IllegalStateException("Another process owns the offset file");
            }
            boolean haveOffset = Files.isRegularFile(offsetPath) && Files.size(offsetPath) > 0;
            if (haveOffset) {
                validateOffset(offsetPath, cfg);
            }
            if (haveOffset && cfg.source.equals("mysql")) {
                Path history = Path.of(cfg.sourceProperties.getProperty("database.history.file.filename"));
                if (!Files.isRegularFile(history) || Files.size(history) == 0) {
                    throw new IllegalStateException("Missing MySQL schema history for an existing offset");
                }
            }
            sink.registerStartup(haveOffset);
            try (DebeziumEngine<RecordChangeEvent<SourceRecord>> engine = DebeziumEngine
                    .create(ChangeEventFormat.of(Connect.class))
                    .using(cfg.sourceProperties)
                    .using((success, message, error) -> {
                        if (!success) {
                            failure.set(error == null ? new IllegalStateException(message) : error);
                        }
                    })
                    .notifying(new Assembler(cfg, sink)).build()) {
                if (!active.compareAndSet(null, engine)) {
                    return; // Flink cancelled before engine startup
                }
                Thread shutdown = new Thread(() -> closeQuietly(engine), "close-cdc-engine");
                Runtime.getRuntime().addShutdownHook(shutdown);
                try {
                    engine.run();
                } finally {
                    try {
                        Runtime.getRuntime().removeShutdownHook(shutdown);
                    } catch (IllegalStateException stopping) {
                        // Shutdown hook is already running.
                    }
                    active.compareAndSet(engine, null);
                }
                if (failure.get() != null) {
                    throw new IllegalStateException("CDC engine failed", failure.get());
                }
            }
        }
    }

    private static void validateOffset(Path path, BridgeConfig cfg) throws Exception {
        // Kafka Connect's pinned file store serializes a HashMap<byte[], byte[]>.
        try (ObjectInputStream input = new ObjectInputStream(Files.newInputStream(path))) {
            input.setObjectInputFilter(ObjectInputFilter.Config.createFilter(
                    "maxdepth=4;maxrefs=16;maxbytes=16384;maxarray=16384;java.util.HashMap;java.util.Map$Entry;[B;!*"));
            Object decoded = input.readObject();
            if (!(decoded instanceof HashMap) || ((Map<?, ?>) decoded).size() != 1) {
                throw new IllegalStateException("Expected one durable source partition");
            }
            Map.Entry<?, ?> entry = ((Map<?, ?>) decoded).entrySet().iterator().next();
            var key = Protocol.JSON.readTree((byte[]) entry.getKey()).path("payload");
            var position = Protocol.JSON.readTree((byte[]) entry.getValue());
            if (!cfg.channel.equals(key.path(0).asText())
                    || !cfg.sourceProperties.getProperty("database.server.name").equals(key.path(1).path("server").asText())
                    || (cfg.source.equals("mysql")
                        ? position.path("file").asText().isEmpty() || !position.path("pos").isIntegralNumber()
                        : !position.path("lsn").isIntegralNumber())) {
                throw new IllegalStateException("Durable offset does not match the configured source");
            }
        } catch (Exception failed) {
            throw new IllegalStateException("Invalid durable source offset; reconcile before resuming", failed);
        }
    }

    static void closeQuietly(AutoCloseable engine) {
        try {
            engine.close();
        } catch (Exception failure) {
            System.err.println("CDC engine close failed: " + failure.getClass().getSimpleName());
        }
    }
}

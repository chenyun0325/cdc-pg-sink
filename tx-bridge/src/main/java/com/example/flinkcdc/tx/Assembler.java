package com.example.flinkcdc.tx;

import io.debezium.engine.DebeziumEngine;
import io.debezium.engine.RecordChangeEvent;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;

final class Assembler implements DebeziumEngine.ChangeConsumer<RecordChangeEvent<SourceRecord>> {
    interface Apply {
        void accept(String txId, String position, Protocol.Marker marker, List<Protocol.Change> rows) throws Exception;
    }

    private final BridgeConfig cfg;
    private final Apply apply;
    private String txId;
    private Protocol.Marker marker;
    private final List<Protocol.Change> rows = new ArrayList<>();
    private long observed, bytes;

    Assembler(BridgeConfig cfg, Apply apply) {
        this.cfg = cfg;
        this.apply = apply;
    }

    @Override
    public void handleBatch(List<RecordChangeEvent<SourceRecord>> records,
            DebeziumEngine.RecordCommitter<RecordChangeEvent<SourceRecord>> committer) throws InterruptedException {
        try {
            for (RecordChangeEvent<SourceRecord> event : records) {
                if (accept(event.record())) {
                    committer.markProcessed(event);
                }
            }
            committer.markBatchFinished();
        } catch (InterruptedException interrupted) {
            throw interrupted;
        } catch (Exception failed) {
            throw new IllegalStateException("Transaction application stopped at last committed source position", failed);
        }
    }

    // No offset inside an open source transaction is acknowledged.
    boolean accept(SourceRecord record) throws Exception {
        if (!(record.value() instanceof Struct)) {
            return false;
        }
        Struct envelope = (Struct) record.value();
        if (envelope.schema().field("status") != null && envelope.schema().field("id") != null) {
            return boundary(record, envelope);
        }
        if (envelope.schema().field("op") == null) {
            return false;
        }
        String op = envelope.getString("op");
        if (!List.of("c", "u", "d").contains(op) || txId == null || envelope.schema().field("transaction") == null) {
            throw new IllegalStateException("Unexpected snapshot, operation or missing transaction boundary");
        }
        Struct tx = envelope.getStruct("transaction");
        if (tx == null || !txId.equals(tx.getString("id")) || tx.getInt64("total_order") != ++observed) {
            throw new IllegalStateException("Transaction row missing, out of order, or belongs to a different transaction");
        }
        if (observed > cfg.maxRows) {
            throw new IllegalStateException("Transaction exceeds configured row limit");
        }
        Struct src = envelope.getStruct("source");
        String schema = src.getString(cfg.source.equals("mysql") ? "db" : "schema");
        String table = schema + "." + src.getString("table");
        if (table.equals(Protocol.CONTEXT)) {
            if (!op.equals("c") || marker != null) {
                throw new IllegalStateException("Exactly one append-only marker per transaction is supported");
            }
            marker = new Protocol.Marker(read(envelope.getStruct("after"), List.of(
                    "scope_namespace", "marker_id", "root_tx_id", "writer_side", "apply_stage", "uid", "epoch", "barrier_id")));
            return false;
        }
        BridgeConfig.Table mapping = cfg.tables.get(table);
        if (mapping == null) {
            throw new IllegalStateException("Unexpected captured table: " + table);
        }
        Protocol.Change row = new Protocol.Change(table, op,
                read(envelope.getStruct("before"), mapping.columns),
                read(envelope.getStruct("after"), mapping.columns));
        bytes += Protocol.JSON.writeValueAsBytes(row.digestFields()).length;
        if (bytes > cfg.maxBytes) {
            throw new IllegalStateException("Transaction exceeds configured byte limit");
        }
        rows.add(row);
        return false;
    }

    private boolean boundary(SourceRecord record, Struct envelope) throws Exception {
        String id = envelope.getString("id");
        switch (envelope.getString("status")) {
            case "BEGIN":
                if (txId != null) {
                    throw new IllegalStateException("Nested or interleaved source transactions");
                }
                txId = id;
                return false;
            case "END":
                long count = envelope.getInt64("event_count");
                // MySQL can emit an END for a commit containing only excluded tables.
                if (count == 0 && observed == 0 && (txId == null || id.equals(txId))) {
                    txId = null;
                    return false;
                }
                if (!id.equals(txId) || observed != count || marker == null) {
                    throw new IllegalStateException("Incomplete transaction or missing marker");
                }
                String position = Protocol.JSON.writeValueAsString(new TreeMap<>(record.sourceOffset()));
                apply.accept(id, position, marker, List.copyOf(rows));
                txId = null;
                marker = null;
                observed = 0;
                bytes = 0;
                rows.clear();
                return true;
            default:
                throw new IllegalStateException("Unknown transaction boundary");
        }
    }

    private static Map<String, Object> read(Struct image, List<String> columns) {
        if (image == null) {
            return null;
        }
        Map<String, Object> result = new LinkedHashMap<>();
        for (String column : columns) {
            Object value = image.getWithoutDefault(column);
            if (value instanceof Struct || value instanceof List || value instanceof Map
                    || "__debezium_unavailable_value".equals(value)) {
                throw new IllegalStateException("Unsupported or unavailable value for " + column);
            }
            result.put(column, value);
        }
        return result;
    }
}

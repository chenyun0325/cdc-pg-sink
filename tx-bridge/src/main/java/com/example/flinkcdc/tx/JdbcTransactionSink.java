package com.example.flinkcdc.tx;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

final class JdbcTransactionSink implements Assembler.Apply, AutoCloseable {
    private final BridgeConfig cfg;
    private final Connection db;
    private final String quote;

    JdbcTransactionSink(BridgeConfig cfg) throws SQLException {
        this.cfg = cfg;
        db = DriverManager.getConnection(cfg.targetUrl, cfg.targetUser, cfg.targetPassword);
        db.setAutoCommit(false);
        quote = cfg.targetUrl.startsWith("jdbc:postgresql:") ? "\"" : "`";
    }

    void registerStartup(boolean haveOffset) throws SQLException {
        String lock = cfg.targetUrl.startsWith("jdbc:postgresql:")
                ? "SELECT pg_try_advisory_lock(hashtextextended(?, 0))"
                : "SELECT GET_LOCK(SHA2(?, 256), 0)";
        try (PreparedStatement p = statement(lock, "uid-cdc-v2:" + cfg.channel); ResultSet r = p.executeQuery()) {
            if (!r.next() || !r.getBoolean(1)) {
                throw new IllegalStateException("Another target session owns channel " + cfg.channel);
            }
        }
        try (PreparedStatement p = statement(
                "SELECT source_stream_id,started FROM cdc_meta.apply_progress WHERE channel=? FOR UPDATE", cfg.channel);
                ResultSet r = p.executeQuery()) {
            if (!r.next() || !cfg.stream.equals(r.getString(1))) {
                throw new IllegalStateException("Channel is not registered with the configured source stream");
            }
            if (r.getBoolean(2) != haveOffset) {
                throw new IllegalStateException("Channel startup and durable offset diverged; reconcile before resuming");
            }
            update("UPDATE cdc_meta.apply_progress SET started=true WHERE channel=?", cfg.channel);
            db.commit();
        } catch (RuntimeException | SQLException failure) {
            db.rollback();
            throw failure;
        }
    }

    @Override
    public void accept(String txId, String position, Protocol.Marker marker, List<Protocol.Change> rows) throws Exception {
        if (!cfg.namespace.equals(marker.namespace)) {
            if (rows.isEmpty()) {
                return; // Shared context table can carry markers for disjoint capture sets.
            }
            throw new IllegalStateException("Wrong transaction namespace");
        }
        boolean apply = cfg.rootWriter.equals(marker.writer) && cfg.acceptedStage.equals(marker.stage);
        boolean echo = !cfg.rootWriter.equals(marker.writer) && cfg.echoStage.equals(marker.stage);
        if ((!apply && !echo) || (marker.barrier != null && !rows.isEmpty())
                || (marker.barrier == null && rows.isEmpty())) {
            throw new IllegalStateException("Unexpected transaction origin, stage or barrier payload");
        }
        List<Object> data = new ArrayList<>();
        data.add(List.of(marker.id, marker.rootId, marker.writer, marker.stage, marker.uid, marker.epoch,
                marker.barrier == null ? "" : marker.barrier));
        for (Protocol.Change row : rows) {
            BridgeConfig.Table table = cfg.tables.get(row.table);
            if (table == null) {
                throw new IllegalStateException("Unmapped business table");
            }
            checkImages(row, table, marker.uid);
            data.add(row.digestFields());
        }
        String digest = Protocol.sha256(data);
        // PG transaction IDs may wrap. Source commit position is part of the identity.
        String key = Protocol.sha256(List.of(txId, position));
        try {
            lockProgress();
            if (alreadyApplied(key, digest)) {
                db.commit();
                return;
            }
            if (apply) {
                lockOwnership(marker);
                for (Protocol.Change row : rows) {
                    write(cfg.tables.get(row.table), row);
                }
                update("INSERT INTO cdc_meta.tx_context(marker_id,scope_namespace,root_tx_id,writer_side,apply_stage,uid,epoch,barrier_id)"
                                + " VALUES(?,?,?,?,?,?,?,?)",
                        UUID.randomUUID().toString(), marker.namespace, marker.rootId, marker.writer,
                        cfg.outputStage, marker.uid, marker.epoch, marker.barrier);
                if (marker.barrier != null) {
                    update("INSERT INTO cdc_meta.cutover_step(barrier_id,channel,scope_namespace,uid,epoch,source_position)"
                                    + " VALUES(?,?,?,?,?,?)",
                            marker.barrier, cfg.channel, cfg.namespace, marker.uid, marker.epoch, position);
                }
            }
            update("INSERT INTO cdc_meta.applied_tx(channel,source_stream_id,source_tx_key,payload_hash,result)"
                            + " VALUES(?,?,?,?,?)", cfg.channel, cfg.stream, key, digest, apply ? "APPLIED" : "ECHO");
            update("UPDATE cdc_meta.apply_progress SET committed_position=? WHERE channel=? AND source_stream_id=?",
                    position, cfg.channel, cfg.stream);
            db.commit();
        } catch (Exception failure) {
            try {
                db.rollback();
            } catch (SQLException rollback) {
                failure.addSuppressed(rollback);
            }
            throw failure;
        }
    }

    private void lockProgress() throws SQLException {
        try (PreparedStatement p = statement(
                "SELECT source_stream_id FROM cdc_meta.apply_progress WHERE channel=? FOR UPDATE", cfg.channel);
                ResultSet r = p.executeQuery()) {
            if (!r.next() || !cfg.stream.equals(r.getString(1))) {
                throw new IllegalStateException("Channel is not registered with the configured source stream");
            }
        }
    }

    private boolean alreadyApplied(String key, String digest) throws SQLException {
        try (PreparedStatement p = statement(
                "SELECT payload_hash FROM cdc_meta.applied_tx WHERE channel=? AND source_stream_id=? AND source_tx_key=?",
                cfg.channel, cfg.stream, key);
                ResultSet r = p.executeQuery()) {
            if (!r.next()) {
                return false;
            }
            if (!digest.equals(r.getString(1))) {
                throw new IllegalStateException("Source transaction identity reused with different content");
            }
            return true;
        }
    }

    private void lockOwnership(Protocol.Marker marker) throws SQLException {
        try (PreparedStatement p = statement(
                "SELECT writer_side,epoch,state,barrier_id FROM cdc_meta.write_ownership WHERE scope_namespace=? AND uid=? FOR SHARE",
                marker.namespace, marker.uid);
                ResultSet r = p.executeQuery()) {
            if (!r.next() || !marker.writer.equals(r.getString(1)) || marker.epoch != r.getLong(2)) {
                throw new IllegalStateException("Writer or epoch fenced for uid=" + marker.uid);
            }
            String state = r.getString(3);
            if ("ACTIVE".equals(state) && marker.barrier == null) {
                return;
            }
            String expected = r.getString(4);
            if (!"DRAINING".equals(state) || expected == null
                    || (marker.barrier != null && !marker.barrier.equals(expected))) {
                throw new IllegalStateException("Transaction does not match the active drain barrier");
            }
            try (PreparedStatement entered = statement(
                    "SELECT barrier_id FROM cdc_meta.cutover_step WHERE barrier_id=? AND channel=?", expected, cfg.channel);
                    ResultSet done = entered.executeQuery()) {
                if (done.next()) {
                    throw new IllegalStateException("New source transaction after drain barrier");
                }
            }
        }
    }

    private static void checkImages(Protocol.Change row, BridgeConfig.Table table, long uid) {
        if ((row.op.equals("c") && (row.before != null || row.after == null))
                || (row.op.equals("u") && (row.before == null || row.after == null))
                || (row.op.equals("d") && (row.before == null || row.after != null))
                || !List.of("c", "u", "d").contains(row.op)) {
            throw new IllegalStateException("Invalid before/after images");
        }
        for (Map<String, Object> image : java.util.Arrays.asList(row.before, row.after)) {
            if (image == null) {
                continue;
            }
            if (Protocol.integer(image.get(table.uid), table.uid) != uid) {
                throw new IllegalStateException("Row UID differs from transaction scope");
            }
            for (String key : table.keys) {
                if (image.get(key) == null) {
                    throw new IllegalStateException("Missing key in row image: " + key);
                }
            }
        }
    }

    private void write(BridgeConfig.Table table, Protocol.Change row) throws SQLException {
        String target = java.util.Arrays.stream(table.to.split("\\.")).map(this::q).collect(Collectors.joining("."));
        if (row.op.equals("c")) {
            String columns = table.columns.stream().map(this::q).collect(Collectors.joining(","));
            String params = String.join(",", Collections.nCopies(table.columns.size(), "?"));
            requireOne(update("INSERT INTO " + target + " (" + columns + ") VALUES (" + params + ")",
                    table.columns.stream().map(row.after::get).toArray()), table.to);
            return;
        }
        List<String> match = new ArrayList<>(table.keys);
        if (!match.contains(table.uid)) {
            match.add(table.uid);
        }
        String where = match.stream().map(k -> q(k) + "=?").collect(Collectors.joining(" AND "));
        List<Object> bind = new ArrayList<>();
        if (row.op.equals("u")) {
            String set = table.columns.stream().map(k -> q(k) + "=?").collect(Collectors.joining(","));
            table.columns.forEach(k -> bind.add(row.after.get(k)));
            match.forEach(k -> bind.add(row.before.get(k)));
            requireOne(update("UPDATE " + target + " SET " + set + " WHERE " + where, bind.toArray()), table.to);
            return;
        }
        match.forEach(k -> bind.add(row.before.get(k)));
        requireOne(update("DELETE FROM " + target + " WHERE " + where, bind.toArray()), table.to);
    }

    private static void requireOne(int count, String target) {
        if (count != 1) {
            throw new IllegalStateException("Target baseline or key differs for " + target + " (affected=" + count + ")");
        }
    }

    private String q(String name) {
        return quote + Protocol.identifier(name) + quote;
    }

    private PreparedStatement statement(String sql, Object... values) throws SQLException {
        PreparedStatement p = db.prepareStatement(sql);
        try {
            p.setQueryTimeout(30);
            for (int i = 0; i < values.length; i++) {
                Object value = values[i];
                if (value instanceof java.nio.ByteBuffer) {
                    java.nio.ByteBuffer buffer = ((java.nio.ByteBuffer) value).duplicate();
                    byte[] bytes = new byte[buffer.remaining()];
                    buffer.get(bytes);
                    p.setBytes(i + 1, bytes);
                } else {
                    p.setObject(i + 1, value);
                }
            }
            return p;
        } catch (SQLException failed) {
            p.close();
            throw failed;
        }
    }

    private int update(String sql, Object... values) throws SQLException {
        try (PreparedStatement p = statement(sql, values)) {
            return p.executeUpdate();
        }
    }

    @Override
    public void close() throws SQLException {
        db.close();
    }
}

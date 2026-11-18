package com.example.flinkcdc.tx;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Pattern;

final class Protocol {
    static final ObjectMapper JSON = new ObjectMapper();
    private static final Pattern IDENT = Pattern.compile("[a-zA-Z_][a-zA-Z0-9_]{0,62}");
    static final String CONTEXT = "cdc_meta.tx_context";

    private Protocol() {}

    static String identifier(String name) {
        if (name == null || !IDENT.matcher(name).matches()) {
            throw new IllegalArgumentException("Invalid SQL identifier");
        }
        return name;
    }

    static String text(Object value, String field) {
        if (value == null || value.toString().isBlank()) {
            throw new IllegalArgumentException("Missing " + field);
        }
        return value.toString();
    }

    static long integer(Object value, String field) {
        return new java.math.BigDecimal(text(value, field)).longValueExact();
    }

    static String sha256(Object value) throws Exception {
        byte[] bytes = MessageDigest.getInstance("SHA-256")
                .digest(JSON.writeValueAsString(value).getBytes(StandardCharsets.UTF_8));
        StringBuilder result = new StringBuilder(bytes.length * 2);
        for (byte b : bytes) {
            result.append(Character.forDigit((b >>> 4) & 15, 16));
            result.append(Character.forDigit(b & 15, 16));
        }
        return result.toString();
    }

    static final class Marker {
        final String namespace, id, rootId, writer, stage, barrier;
        final long uid, epoch;

        Marker(Map<String, Object> row) {
            namespace = text(row.get("scope_namespace"), "scope_namespace");
            id = text(row.get("marker_id"), "marker_id");
            rootId = text(row.get("root_tx_id"), "root_tx_id");
            writer = text(row.get("writer_side"), "writer_side");
            stage = text(row.get("apply_stage"), "apply_stage");
            barrier = row.get("barrier_id") == null ? null : text(row.get("barrier_id"), "barrier_id");
            uid = integer(row.get("uid"), "uid");
            epoch = integer(row.get("epoch"), "epoch");
            if (uid < 0 || epoch <= 0 || !(writer.equals("MYSQL") || writer.equals("PG"))) {
                throw new IllegalArgumentException("Invalid writer scope");
            }
        }
    }

    static final class Change {
        final String table, op;
        final Map<String, Object> before, after;

        Change(String table, String op, Map<String, Object> before, Map<String, Object> after) {
            this.table = table;
            this.op = op;
            this.before = before;
            this.after = after;
        }

        Object digestFields() {
            return List.of(table, op, before == null ? Map.of() : new TreeMap<>(before),
                    after == null ? Map.of() : new TreeMap<>(after));
        }
    }
}

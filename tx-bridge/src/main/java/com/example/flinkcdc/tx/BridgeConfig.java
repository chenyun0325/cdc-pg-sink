package com.example.flinkcdc.tx;

import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.stream.Collectors;
import org.yaml.snakeyaml.LoaderOptions;
import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.constructor.SafeConstructor;

final class BridgeConfig {
    final String channel, namespace, stream, source, targetUrl, targetUser, targetPassword;
    final String rootWriter, acceptedStage, echoStage, outputStage;
    final Map<String, Table> tables = new LinkedHashMap<>();
    final Properties sourceProperties = new Properties();
    final int maxRows;
    final long maxBytes;

    @SuppressWarnings("unchecked")
    static Map<String, Object> mapping(Object value) {
        if (!(value instanceof Map)) {
            throw new IllegalArgumentException("Expected a YAML mapping");
        }
        return (Map<String, Object>) value;
    }

    static BridgeConfig load(Path file) throws Exception {
        LoaderOptions options = new LoaderOptions();
        options.setAllowDuplicateKeys(false);
        try (InputStream in = Files.newInputStream(file)) {
            return new BridgeConfig(mapping(new Yaml(new SafeConstructor(options)).load(in)));
        }
    }

    BridgeConfig(Map<String, Object> values) {
        channel = get(values, "channel");
        namespace = get(values, "namespace");
        stream = get(values, "source-stream-id");
        Map<String, Object> src = mapping(values.get("source"));
        Map<String, Object> dest = mapping(values.get("sink"));
        source = get(src, "type");
        targetUrl = get(dest, "url");
        targetUser = get(dest, "username");
        targetPassword = secret(get(dest, "password-env"));
        if (source.equals("mysql") && targetUrl.startsWith("jdbc:postgresql:")) {
            rootWriter = "MYSQL";
            acceptedStage = "native";
            echoStage = "mysql-sink";
            outputStage = "pg-sink";
        } else if (source.equals("postgres") && targetUrl.startsWith("jdbc:mysql:")) {
            rootWriter = "PG";
            acceptedStage = "pgcat-reverse";
            echoStage = "pg-sink";
            outputStage = "mysql-sink";
        } else {
            throw new IllegalArgumentException("Unsupported bridge direction");
        }
        maxRows = Math.toIntExact(Protocol.integer(values.getOrDefault("max-transaction-rows", 20000), "max-transaction-rows"));
        maxBytes = Protocol.integer(values.getOrDefault("max-transaction-bytes", 32 * 1024 * 1024), "max-transaction-bytes");
        if (maxRows <= 0 || maxBytes <= 0) {
            throw new IllegalArgumentException("Transaction bounds must be positive");
        }
        for (Object entry : (List<?>) values.get("tables")) {
            Table table = new Table(mapping(entry));
            if (tables.putIfAbsent(table.from, table) != null || table.from.equals(Protocol.CONTEXT)
                    || table.to.equals(Protocol.CONTEXT)) {
                throw new IllegalArgumentException("Duplicate or reserved table");
            }
        }
        if (tables.isEmpty()) {
            throw new IllegalArgumentException("At least one business table is required");
        }
        for (Map.Entry<String, Object> entry : mapping(src.get("properties")).entrySet()) {
            if (entry.getKey().equals("transforms") || entry.getKey().startsWith("transforms.")
                    || entry.getKey().equals("predicates") || entry.getKey().startsWith("predicates.")
                    || entry.getKey().equals("skipped.operations") || entry.getKey().startsWith("column.")
                    || entry.getKey().startsWith("event.processing.failure.handling")
                    || entry.getKey().startsWith("event.deserialization.failure.handling")) {
                throw new IllegalArgumentException("Source field or event filtering is incompatible with the transaction protocol");
            }
            sourceProperties.setProperty(entry.getKey(), Protocol.text(entry.getValue(), entry.getKey()));
        }
        get(mapping(src.get("properties")), "database.server.name");
        // These options are protocol invariants, not tuning knobs.
        sourceProperties.setProperty("name", channel);
        sourceProperties.setProperty("connector.class", source.equals("mysql")
                ? "io.debezium.connector.mysql.MySqlConnector" : "io.debezium.connector.postgresql.PostgresConnector");
        sourceProperties.setProperty("database.password", secret(get(src, "password-env")));
        sourceProperties.setProperty("provide.transaction.metadata", "true");
        sourceProperties.setProperty("table.include.list", java.util.stream.Stream.concat(tables.keySet().stream(),
                java.util.stream.Stream.of(Protocol.CONTEXT)).map(java.util.regex.Pattern::quote).collect(Collectors.joining(",")));
        sourceProperties.setProperty("offset.storage", "org.apache.kafka.connect.storage.FileOffsetBackingStore");
        sourceProperties.setProperty("offset.storage.file.filename", get(src, "offset-file"));
        sourceProperties.setProperty("offset.flush.interval.ms", "0");
        sourceProperties.setProperty("tombstones.on.delete", "false");
        sourceProperties.setProperty("decimal.handling.mode", "precise");
        sourceProperties.setProperty("heartbeat.interval.ms", "0");
        sourceProperties.setProperty("snapshot.mode", source.equals("mysql") ? "schema_only" : "never");
        sourceProperties.setProperty("include.schema.changes", "false");
        if (source.equals("mysql")) {
            sourceProperties.setProperty("database.history", "io.debezium.relational.history.FileDatabaseHistory");
            sourceProperties.setProperty("database.history.file.filename", get(src, "history-file"));
            sourceProperties.setProperty("database.include.list", java.util.stream.Stream.concat(
                    tables.keySet().stream().map(table -> table.split("\\.")[0]), java.util.stream.Stream.of("cdc_meta"))
                    .distinct().map(java.util.regex.Pattern::quote).collect(Collectors.joining(",")));
        } else {
            sourceProperties.setProperty("plugin.name", "pgoutput");
            sourceProperties.setProperty("publication.autocreate.mode", "disabled");
            sourceProperties.setProperty("slot.drop.on.stop", "false");
        }
    }

    private static String secret(String env) {
        // Empty is valid for a local disposable instance. Unset is an error.
        String value = System.getenv(env);
        if (value == null) {
            throw new IllegalArgumentException("Required environment variable is unset: " + env);
        }
        return value;
    }

    static String get(Map<String, Object> map, String name) {
        return Protocol.text(map.get(name), name);
    }

    static String qualified(String value) {
        String[] parts = value.split("\\.", -1);
        if (parts.length != 2) {
            throw new IllegalArgumentException("Expected schema.table");
        }
        return Protocol.identifier(parts[0]) + "." + Protocol.identifier(parts[1]);
    }

    static final class Table {
        final String from, to, uid;
        final List<String> keys, columns;

        Table(Map<String, Object> row) {
            from = qualified(get(row, "source"));
            to = qualified(get(row, "target"));
            uid = Protocol.identifier(get(row, "uid"));
            columns = names(row, "columns");
            keys = names(row, "keys");
            if (!columns.containsAll(keys) || !columns.contains(uid)) {
                throw new IllegalArgumentException("Keys and UID must be mapped columns");
            }
        }

        private static List<String> names(Map<String, Object> row, String field) {
            List<String> fields = ((List<?>) row.get(field)).stream()
                    .map(Object::toString).map(Protocol::identifier).collect(Collectors.toList());
            if (fields.isEmpty() || fields.stream().distinct().count() != fields.size()) {
                throw new IllegalArgumentException("Empty or duplicate columns in " + field);
            }
            return List.copyOf(fields);
        }
    }
}

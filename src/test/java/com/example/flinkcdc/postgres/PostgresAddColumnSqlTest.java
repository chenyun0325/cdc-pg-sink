package com.example.flinkcdc.postgres;

import org.apache.flink.cdc.common.event.AddColumnEvent;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Column;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.types.DataTypes;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

class PostgresAddColumnSqlTest {
    @Test
    void safelyAddsAndBackfillsNonNullColumnOnMergedTable() {
        Column column = Column.physicalColumn(
                "outbound_ticket_id", DataTypes.INT().notNull(), null, "'0'");
        AddColumnEvent.ColumnWithPosition positioned =
                new AddColumnEvent.ColumnWithPosition(
                        column, AddColumnEvent.ColumnPosition.AFTER, "_pk_id");

        List<String> sql = PostgresSqlUtils.addColumnStatements(
                config(), TableId.tableId("StoreServerHaV2", "sys_warehouse_outbound_m"),
                positioned);

        assertEquals(List.of(
                "ALTER TABLE \"StoreServerHaV2\".\"sys_warehouse_outbound_m\" "
                        + "ADD COLUMN IF NOT EXISTS \"outbound_ticket_id\" INTEGER DEFAULT 0",
                "ALTER TABLE \"StoreServerHaV2\".\"sys_warehouse_outbound_m\" "
                        + "ALTER COLUMN \"outbound_ticket_id\" SET DEFAULT 0",
                "UPDATE \"StoreServerHaV2\".\"sys_warehouse_outbound_m\" "
                        + "SET \"outbound_ticket_id\"=0 WHERE \"outbound_ticket_id\" IS NULL",
                "ALTER TABLE \"StoreServerHaV2\".\"sys_warehouse_outbound_m\" "
                        + "ALTER COLUMN \"outbound_ticket_id\" SET NOT NULL"), sql);
    }

    @Test
    void nullableColumnNeedsNoBackfill() {
        Column column = Column.physicalColumn("remark", DataTypes.VARCHAR(64));
        AddColumnEvent.ColumnWithPosition positioned =
                new AddColumnEvent.ColumnWithPosition(
                        column, AddColumnEvent.ColumnPosition.LAST, null);

        List<String> sql = PostgresSqlUtils.addColumnStatements(
                config(), TableId.tableId("warehouse", "orders_m"), positioned);

        assertEquals(List.of(
                "ALTER TABLE \"warehouse\".\"orders_m\" "
                        + "ADD COLUMN IF NOT EXISTS \"remark\" VARCHAR(64)"), sql);
    }

    @Test
    void mergedSchemaUsesLastDuplicateColumnOnlyOnce() {
        Schema original = Schema.newBuilder()
                .physicalColumn("id", DataTypes.INT().notNull())
                .physicalColumn("outbound_ticket_id", DataTypes.INT().notNull())
                .primaryKey("id")
                .build();
        Schema schema = original.copy(List.of(
                original.getColumns().get(0),
                original.getColumns().get(1),
                Column.physicalColumn(
                        "outbound_ticket_id", DataTypes.BIGINT().notNull())));

        assertEquals(List.of(0, 2), PostgresSqlUtils.uniqueColumnIndexes(schema));
        assertEquals(
                "INSERT INTO \"warehouse\".\"orders_m\" "
                        + "(\"id\",\"outbound_ticket_id\") VALUES (?,?) "
                        + "ON CONFLICT (\"id\") DO UPDATE SET "
                        + "\"outbound_ticket_id\"=EXCLUDED.\"outbound_ticket_id\"",
                PostgresSqlUtils.upsert(
                        config(), TableId.tableId("warehouse", "orders_m"), schema));
    }

    private static PostgresSinkConfig config() {
        Map<String, String> options = new HashMap<>();
        options.put("hostname", "localhost");
        options.put("database-name", "target");
        options.put("username", "user");
        return PostgresSinkConfig.from(options);
    }
}

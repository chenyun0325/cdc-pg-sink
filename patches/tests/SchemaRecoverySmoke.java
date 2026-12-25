import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.SchemaChangeEvent;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.pipeline.RouteMode;
import org.apache.flink.cdc.common.pipeline.SchemaChangeBehavior;
import org.apache.flink.cdc.common.route.RouteRule;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.sink.MetadataApplier;
import org.apache.flink.cdc.common.types.DataTypes;
import org.apache.flink.cdc.runtime.operators.schema.common.CoordinationResponseUtils;
import org.apache.flink.cdc.runtime.operators.schema.regular.SchemaCoordinator;
import org.apache.flink.cdc.runtime.operators.schema.regular.event.SchemaChangeRequest;
import org.apache.flink.cdc.runtime.operators.schema.regular.event.SchemaChangeResponse;
import org.apache.flink.runtime.operators.coordination.CoordinationResponse;
import org.apache.flink.runtime.operators.coordination.OperatorCoordinator;

import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;

public final class SchemaRecoverySmoke {
    private static final TableId SOURCE = TableId.tableId("src", "orders");
    private static final TableId PRESENT = TableId.tableId("dest", "present");
    private static final TableId MISSING = TableId.tableId("dest", "missing");
    private static final Schema SCHEMA =
            Schema.newBuilder().physicalColumn("id", DataTypes.INT().notNull())
                    .primaryKey("id").build();

    public static void main(String[] args) throws Exception {
        checkRecovery(List.of(), List.of(), List.of(SOURCE));
        checkRecovery(
                List.of(new RouteRule("src.orders", "dest.present"),
                        new RouteRule("src.orders", "dest.missing")),
                List.of(PRESENT), List.of(MISSING));
        System.out.println("PASS: checkpoint round-trip, one-to-one repair, selective fan-out, duplicate replay");
    }

    private static void checkRecovery(
            List<RouteRule> routes, List<TableId> initiallyPresent, List<TableId> expected)
            throws Exception {
        List<SchemaChangeEvent> applied = new ArrayList<>();
        try (TestCoordinator coordinator = new TestCoordinator(routes, applied::add)) {
            coordinator.start();
            coordinator.emplaceOriginalSchema(SOURCE, SCHEMA);
            initiallyPresent.forEach(id -> coordinator.emplaceEvolvedSchema(id, SCHEMA));
            coordinator.roundTripCheckpoint();

            SchemaChangeResponse response = applyCreate(coordinator);
            if (applied.size() != expected.size()
                    || !applied.stream().allMatch(e -> expected.contains(e.tableId()))) {
                throw new AssertionError("Unexpected applied events: " + applied);
            }
            for (TableId id : expected) {
                if (!SCHEMA.equals(response.getEvolvedSchemas().get(id))) {
                    throw new AssertionError("Missing evolved schema for " + id);
                }
            }
            if (!applyCreate(coordinator).getAppliedSchemaChangeEvents().isEmpty()) {
                throw new AssertionError("Repeated CREATE should be skipped after repair");
            }
        }
    }

    private static SchemaChangeResponse applyCreate(TestCoordinator coordinator) throws Exception {
        CompletableFuture<CoordinationResponse> future = new CompletableFuture<>();
        coordinator.handleSchemaChangeRequest(
                new SchemaChangeRequest(SOURCE, new CreateTableEvent(SOURCE, SCHEMA), 0), future);
        Method method = SchemaCoordinator.class.getDeclaredMethod("applySchemaChange", int.class);
        method.setAccessible(true);
        method.invoke(coordinator, 0);
        return CoordinationResponseUtils.unwrap(future.get());
    }

    private static final class TestCoordinator extends SchemaCoordinator implements AutoCloseable {
        private TestCoordinator(List<RouteRule> routes, MetadataApplier applier) {
            super("schema-recovery-test", context(), Executors.newSingleThreadExecutor(), applier,
                    routes, RouteMode.ALL_MATCH, SchemaChangeBehavior.TRY_EVOLVE,
                    Duration.ofSeconds(5));
        }

        private void roundTripCheckpoint() throws Exception {
            CompletableFuture<byte[]> bytes = new CompletableFuture<>();
            snapshot(bytes);
            resetToCheckpoint(29, bytes.get());
        }

        private static OperatorCoordinator.Context context() {
            return (OperatorCoordinator.Context) Proxy.newProxyInstance(
                    SchemaRecoverySmoke.class.getClassLoader(),
                    new Class<?>[] {OperatorCoordinator.Context.class},
                    (proxy, method, args) -> {
                        if ("currentParallelism".equals(method.getName())) {
                            return 1;
                        }
                        if ("failJob".equals(method.getName())) {
                            throw new AssertionError((Throwable) args[0]);
                        }
                        return method.getReturnType() == boolean.class ? false : null;
                    });
        }
    }
}

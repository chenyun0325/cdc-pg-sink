package com.example.flinkcdc.postgres;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PostgresEventSinkFunctionTest {
    @Test
    void startsNewBatchBeforeRepeatedPrimaryKey() {
        PostgresEventSinkFunction.UpsertBatchKeyTracker tracker =
                new PostgresEventSinkFunction.UpsertBatchKeyTracker(
                        Collections.singletonList(0));

        assertFalse(tracker.requiresNewBatch(new Object[] {171784, "first"}));
        assertFalse(tracker.requiresNewBatch(new Object[] {171816, "first"}));
        assertTrue(tracker.requiresNewBatch(new Object[] {171784, "second"}));

        // The repeated row starts the new batch, so another key can follow it.
        assertFalse(tracker.requiresNewBatch(new Object[] {171816, "second"}));
        assertTrue(tracker.requiresNewBatch(new Object[] {171784, "third"}));
    }

    @Test
    void comparesAllCompositePrimaryKeyColumns() {
        PostgresEventSinkFunction.UpsertBatchKeyTracker tracker =
                new PostgresEventSinkFunction.UpsertBatchKeyTracker(
                        Arrays.asList(0, 2));

        assertFalse(tracker.requiresNewBatch(new Object[] {"orders", "v1", 10L}));
        assertFalse(tracker.requiresNewBatch(new Object[] {"orders", "v2", 11L}));
        assertTrue(tracker.requiresNewBatch(new Object[] {"orders", "v3", 10L}));
    }

    @Test
    void comparesArrayPrimaryKeysByValueAndCanBeCleared() {
        PostgresEventSinkFunction.UpsertBatchKeyTracker tracker =
                new PostgresEventSinkFunction.UpsertBatchKeyTracker(
                        Collections.singletonList(1));

        assertFalse(tracker.requiresNewBatch(new Object[] {"v1", new byte[] {1, 2}}));
        assertTrue(tracker.requiresNewBatch(new Object[] {"v2", new byte[] {1, 2}}));

        tracker.clear();
        assertFalse(tracker.requiresNewBatch(new Object[] {"v3", new byte[] {1, 2}}));
    }
}

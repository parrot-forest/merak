package merak.graph;

import merak.MerakEngine;
import merak.MerakConfigurator;

import merak.api.MerakTaskContext;
import merak.api.Values;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.*;

class TaskContextTest {
    @Test
    void exposesSnapshotsAndSeparateOutputAndResult() {
        UUID id = UUID.randomUUID();
        Map<String, Values> inputs = new HashMap<>(Map.of("parent", Values.of("x", 1)));
        MerakTaskContext context =
                new MerakTaskContext(id, "node", Values.of("p", 2), inputs, () -> false);
        inputs.clear();
        assertEquals(id, context.jobId());
        assertEquals("node", context.nodeId());
        assertEquals(2, context.parameters().require("p", Integer.class));
        assertEquals(1, context.input("parent").require("x", Integer.class));
        assertThrows(NoSuchElementException.class, () -> context.input("other"));
        assertThrows(UnsupportedOperationException.class, () -> context.inputs().clear());
        context.setOutput("x", 3);
        Values snapshot = context.output();
        context.setOutput("x", 4);
        context.setResult("done", true);
        assertEquals(3, snapshot.require("x", Integer.class));
        assertEquals(4, context.output().require("x", Integer.class));
        assertTrue(context.result().require("done", Boolean.class));
        assertTrue(context.result().get("x").isEmpty());
        assertThrows(NullPointerException.class, () -> context.setOutput(null, 1));
        assertThrows(NullPointerException.class, () -> context.setResult("x", null));
    }

    @Test
    void checksCancellationAndInterruption() throws Exception {
        AtomicBoolean cancelled = new AtomicBoolean();
        MerakTaskContext context =
                new MerakTaskContext(
                        UUID.randomUUID(), "node", Values.empty(), Map.of(), cancelled::get);
        context.checkCancelled();
        assertFalse(context.isCancelled());
        cancelled.set(true);
        assertTrue(context.isCancelled());
        assertThrows(InterruptedException.class, context::checkCancelled);
        cancelled.set(false);
        Thread.currentThread().interrupt();
        try {
            assertThrows(InterruptedException.class, context::checkCancelled);
        } finally {
            Thread.interrupted();
        }
    }
}

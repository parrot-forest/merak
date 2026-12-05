package merak.internal;

import merak.metrics.Metrics;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.helpers.BasicMDCAdapter;
import org.mockito.ArgumentCaptor;
import java.util.Map;
import java.util.UUID;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class DiagnosticContractTest {
    @Test
    void contextRestoresHostValuesAndRemovesTaskValuesOnSuccessOrFailure() {
        var adapter = new BasicMDCAdapter();
        adapter.put("host", "original");
        var id = UUID.randomUUID();
        assertThrows(
                IllegalStateException.class,
                () -> {
                    try (var scope = new DiagnosticScope(adapter, id, "n".repeat(10000))) {
                        assertEquals(id.toString(), adapter.get("merak.runId"));
                        assertEquals(64, adapter.get("merak.nodeId").length());
                        adapter.put("host", "changed");
                        adapter.put("private", "task data");
                        throw new IllegalStateException("failure");
                    }
                });
        assertEquals(Map.of("host", "original"), adapter.getCopyOfContextMap());
        adapter.clear();
        var scope = new DiagnosticScope(adapter, id, "next");
        scope.close();
        assertNull(adapter.getCopyOfContextMap());
        adapter.put("after", "keep");
        scope.close();
        assertEquals("keep", adapter.get("after"));
    }

    @Test
    void eachRunEmitsAtMostThirtyTwoBoundedEventsAndCountsSuppressedEvents() {
        Logger logger = mock(Logger.class);
        when(logger.isDebugEnabled()).thenReturn(true);
        var metrics = Metrics.create();
        var log = new DiagnosticLog(UUID.randomUUID(), metrics, logger);
        for (int i = 0; i < 100; i++) log.event("n".repeat(10000), "p".repeat(10000), i);
        var arguments = ArgumentCaptor.forClass(Object[].class);
        verify(logger, times(32))
                .debug(eq("run={} node={} phase={} elapsedNanos={}"), arguments.capture());
        for (Object[] event : arguments.getAllValues()) {
            assertEquals(64, ((String) event[1]).length());
            assertEquals(32, ((String) event[2]).length());
        }
        assertEquals(68, metrics.snapshot().diagnosticDrops());
    }

    @Test
    void disabledDebugDoesNotConsumeTheEventBudgetOrBuildLogMessages() {
        Logger logger = mock(Logger.class);
        var metrics = Metrics.create();
        var log = new DiagnosticLog(UUID.randomUUID(), metrics, logger);
        for (int i = 0; i < 100; i++) log.event(null, null, 0);
        assertEquals(0, metrics.snapshot().diagnosticDrops());
        verify(logger, times(100)).isDebugEnabled();
        verifyNoMoreInteractions(logger);
    }

    @Test
    void aBrokenLoggingBackendDoesNotBreakNodeExecution() {
        Logger logger = mock(Logger.class);
        when(logger.isDebugEnabled()).thenThrow(new IllegalStateException("backend failure"));
        var metrics = Metrics.create();
        assertDoesNotThrow(
                () ->
                        new DiagnosticLog(UUID.randomUUID(), metrics, logger)
                                .event("node", "started", 0));
        assertEquals(1, metrics.snapshot().diagnosticDrops());
    }

    @Test
    void frameworkDataDiagnosticsNeverCallPayloadToString() {
        var payload =
                new Object() {
                    @Override
                    public String toString() {
                        throw new AssertionError("payload rendered");
                    }
                };
        var map = new merak.core.base.ValueMap();
        map.setObject(payload);
        map.setObject("secret key", payload);
        assertEquals("ValueMap{size=1, hasDefault=true, frozen=false}", map.toString());
        assertEquals("Values{size=1, hasDefault=true}", merak.api.Values.from(map).toString());
        assertTrue(map.getInteger("missing").isEmpty());
        assertTrue(map.getInteger("secret key").isEmpty());
    }
}

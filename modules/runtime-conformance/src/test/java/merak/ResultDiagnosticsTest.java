package merak;

import merak.api.MerakJobResult;
import merak.api.Values;
import merak.util.TimeUtil;
import org.junit.jupiter.api.Test;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import static org.junit.jupiter.api.Assertions.*;

class ResultDiagnosticsTest {
    @Test
    void terminalSnapshotIsReusableAndDiagnosticTextDoesNotRenderPayloadsOrErrors() {
        var payload =
                new Object() {
                    @Override
                    public String toString() {
                        throw new AssertionError("payload rendered");
                    }
                };
        var outputs = new LinkedHashMap<String, Values>();
        outputs.put("node", Values.of("private", payload));
        var result =
                MerakJobResult.completed(
                        UUID.randomUUID(),
                        "secret name",
                        MerakJobResult.Status.FAILED,
                        outputs,
                        Values.of("private", payload),
                        new IllegalStateException("secret error"),
                        Duration.ofMillis(13),
                        Duration.ofSeconds(1));
        outputs.clear();
        assertEquals(1, result.outputs().size());
        Values first = result.result();
        assertSame(first, result.result());
        assertSame(payload, first.require("private", Object.class));
        var text = result.toString();
        assertTrue(text.contains("FAILED"));
        assertTrue(text.contains("PT0.013S"));
        assertTrue(text.contains(result.jobId().toString()));
        assertTrue(text.contains("java.lang.IllegalStateException"));
        assertFalse(text.contains("secret"));
        assertFalse(text.contains("private"));
        assertTrue(text.length() < 512);
        var copy = result.result().toValueMap();
        copy.setInteger("private", 9);
        assertSame(payload, result.result().require("private", Object.class));
    }

    @Test
    void terminalResultKeepsAnIndependentSnapshotOfMutableCallerData() {
        var source = new merak.core.base.ValueMap();
        source.setInteger("n", 1);
        var value =
                MerakJobResult.completed(
                        UUID.randomUUID(),
                        "snapshot",
                        MerakJobResult.Status.SUCCEEDED,
                        Map.of(),
                        Values.from(source),
                        null,
                        Duration.ZERO,
                        null);
        var before = value.result();
        source.setInteger("n", 2);
        assertEquals(1, before.require("n", Integer.class));
        assertEquals(1, value.result().require("n", Integer.class));
        assertSame(before, value.result());
    }

    @Test
    void elapsedCalculationSupportsNegativeNanoOriginsAndSignedWrap() {
        assertEquals(Duration.ZERO, TimeUtil.elapsedBetween(-10, -10));
        assertEquals(Duration.ofNanos(20), TimeUtil.elapsedBetween(-10, 10));
        assertEquals(
                Duration.ofNanos(11),
                TimeUtil.elapsedBetween(Long.MAX_VALUE - 5, Long.MIN_VALUE + 5));
        assertThrows(IllegalArgumentException.class, () -> TimeUtil.elapsedBetween(10, 9));
        assertFalse(TimeUtil.elapsedSince(TimeUtil.currentNanoTime()).isNegative());
    }
}

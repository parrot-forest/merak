package merak;

import merak.api.MerakJobResult;
import merak.api.Values;
import merak.core.base.ValueMap;
import org.junit.jupiter.api.Test;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import static org.junit.jupiter.api.Assertions.*;

public class MerakJobResultTest {
    private static MerakJobResult terminal(
            MerakJobResult.Status status, Values data, Throwable cause) {
        return MerakJobResult.completed(
                UUID.randomUUID(), "result", status, Map.of(), data, cause, Duration.ZERO, null);
    }

    @Test
    public void isSucceed() {
        MerakJobResult result = terminal(MerakJobResult.Status.SUCCEEDED, Values.empty(), null);
        assertTrue(result.isSucceed());
        assertFalse(result.isFailed());
        ValueMap payload = new ValueMap();
        payload.setInteger(23);
        ValueMap data = new ValueMap();
        data.setObject(payload);
        result = terminal(MerakJobResult.Status.SUCCEEDED, Values.from(data), null);
        assertEquals(23, ((ValueMap) result.result().defaultValue()).getInteger().get());
        payload.setString("abcd");
        assertEquals("abcd", ((ValueMap) result.result().defaultValue()).getString().get());
        assertTrue(terminal(MerakJobResult.Status.SUCCEEDED, Values.empty(), null).isSucceed());
        assertNull(
                terminal(MerakJobResult.Status.SUCCEEDED, Values.empty(), null)
                        .result()
                        .defaultValue());
    }

    @Test
    public void isFailed() {
        MerakJobResult result = terminal(MerakJobResult.Status.FAILED, Values.empty(), null);
        assertTrue(result.isFailed());
        assertFalse(result.isSucceed());
        assertNull(result.cause());
        Exception exception = new Exception("abcd");
        result = terminal(MerakJobResult.Status.FAILED, Values.empty(), exception);
        assertSame(exception, result.cause());
        assertInstanceOf(Exception.class, result.cause());
        assertNull(result.result().defaultValue());
    }

    @Test
    public void getResultData() {
        ValueMap source = new ValueMap();
        assertNull(
                terminal(MerakJobResult.Status.SUCCEEDED, Values.from(source), null)
                        .result()
                        .defaultValue());
        source.setObject(List.of(1, 2, 3, 4));
        source.setString("named", "independent");
        var value = terminal(MerakJobResult.Status.SUCCEEDED, Values.from(source), null);
        assertEquals(List.of(1, 2, 3, 4), value.result().defaultValue());
        assertEquals("independent", value.result().require("named", String.class));
        source.setString("changed source");
        source.setString("named", "changed source");
        assertEquals(List.of(1, 2, 3, 4), value.result().defaultValue());
        assertEquals("independent", value.result().require("named", String.class));
    }
}

package merak.internal;

import merak.api.Values;
import org.junit.jupiter.api.Test;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

class ExpansionValuesTest {
    @Test
    void measuredLimitMatchesActualUtf8JsonAtTheExactBoundary() throws Exception {
        var values = ExpansionValues.freeze(Values.of("text", "中文\n\"\\"));
        var document = ExpansionValues.document(values);
        int actual =
                new com.fasterxml.jackson.databind.ObjectMapper()
                        .writeValueAsBytes(document)
                        .length;
        assertEquals(actual, ExpansionValues.bytes(document, actual));
        assertThrows(
                IllegalArgumentException.class, () -> ExpansionValues.bytes(document, actual - 1));
        assertEquals(2, ExpansionValues.bytes(List.of(), 2));
        assertThrows(IllegalArgumentException.class, () -> ExpansionValues.bytes(List.of(), 1));
    }

    @Test
    void arbitraryGettersAndToStringAreNeverInvokedWhileRejectingNonJsonInput() {
        var calls = new AtomicInteger();
        var object =
                new Object() {
                    public String getSecret() {
                        calls.incrementAndGet();
                        throw new AssertionError("Getter invoked");
                    }

                    @Override
                    public String toString() {
                        calls.incrementAndGet();
                        throw new AssertionError("toString invoked");
                    }
                };
        assertThrows(
                IllegalArgumentException.class,
                () -> ExpansionValues.freeze(Values.of("object", object)));
        assertEquals(0, calls.get());
        var cycle = new ArrayList<Object>();
        cycle.add(cycle);
        assertThrows(
                IllegalArgumentException.class,
                () -> ExpansionValues.freeze(Values.of("cycle", cycle)));
    }
}

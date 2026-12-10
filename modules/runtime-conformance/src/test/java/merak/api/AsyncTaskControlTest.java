package merak.api;

import org.junit.jupiter.api.Test;
import java.util.*;
import java.util.concurrent.atomic.*;
import static org.junit.jupiter.api.Assertions.*;

class AsyncTaskControlTest {
    @Test
    void controlRetainsIdentityAndCancellationCapabilitiesWithoutRequestValues() throws Exception {
        var cancelled = new AtomicBoolean();
        var acknowledged = new AtomicInteger();
        var action = new AtomicReference<Runnable>();
        var attempt =
                new AttemptIdentity(
                        new NodeIdentity(UUID.randomUUID(), "/", "n", 0, 0),
                        1,
                        UUID.randomUUID(),
                        0,
                        1);
        var context =
                new AsyncTaskContext(
                        attempt,
                        Values.of("payload", new byte[1_000_000]),
                        Values.empty(),
                        Map.of(),
                        Values.empty(),
                        Values.empty(),
                        Values.empty(),
                        cancelled::get,
                        callback -> {
                            action.set(callback);
                            return () -> action.set(null);
                        },
                        () -> acknowledged.incrementAndGet() == 1,
                        java.util.Set.of(),
                        java.util.Map.of(),
                        java.util.Optional.empty(),
                        java.util.Set.of(),
                        java.util.Set.of(),
                        merak.api.TaskEventSink.unavailable());
        var control = context.control();
        assertEquals(attempt, control.attemptIdentity());
        assertFalse(control.isCancelled());
        assertFalse(control.acknowledgeCancellation());
        var invoked = new AtomicInteger();
        var registration = control.onCancellation(invoked::incrementAndGet);
        cancelled.set(true);
        action.get().run();
        assertEquals(1, invoked.get());
        assertTrue(control.isCancelled());
        assertThrows(InterruptedException.class, control::checkCancelled);
        assertTrue(control.acknowledgeCancellation());
        assertFalse(control.acknowledgeCancellation());
        registration.close();
        assertNull(action.get());
        assertTrue(
                Arrays.stream(AsyncTaskControl.class.getDeclaredFields())
                        .noneMatch(
                                field ->
                                        field.getType() == Values.class
                                                || field.getType() == AsyncTaskContext.class
                                                || Map.class.isAssignableFrom(field.getType())));
    }
}

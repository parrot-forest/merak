package merak.internal;

import merak.api.RunSnapshot;
import merak.api.RunState;
import org.junit.jupiter.api.Test;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import static org.junit.jupiter.api.Assertions.*;

class RunLifecycleTest {
    @Test
    void acceptedCompilingRunningWaitingAndTerminalAreOneIrreversibleContract() {
        var reference = new AtomicReference<>(RunSnapshot.accepted(UUID.randomUUID()));
        var accepted = reference.get();
        assertTrue(RunLifecycle.move(reference, RunState.COMPILING));
        assertTrue(RunLifecycle.move(reference, RunState.RUNNING));
        assertTrue(RunLifecycle.move(reference, RunState.WAITING));
        assertFalse(reference.get().state().terminal());
        assertTrue(RunLifecycle.move(reference, RunState.RUNNING));
        assertTrue(RunLifecycle.move(reference, RunState.SUCCEEDED));
        var terminal = reference.get();
        assertEquals(5, terminal.transitionCount());
        assertEquals(0, accepted.transitionCount());
        assertEquals(RunState.ACCEPTED, accepted.state());
        for (var next : RunState.values()) assertFalse(RunLifecycle.move(reference, next));
        assertSame(terminal, reference.get());
    }

    @Test
    void everyActiveStateCanFailCancelOrTimeOutAndTerminalCannotBeRestored() {
        for (var active :
                List.of(
                        RunState.ACCEPTED,
                        RunState.COMPILING,
                        RunState.RUNNING,
                        RunState.WAITING)) {
            for (var end : List.of(RunState.FAILED, RunState.CANCELLED, RunState.TIMED_OUT)) {
                var reference =
                        new AtomicReference<>(new RunSnapshot(UUID.randomUUID(), active, 4));
                assertTrue(RunLifecycle.move(reference, end));
                assertEquals(5, reference.get().transitionCount());
                assertFalse(RunLifecycle.move(reference, RunState.RUNNING));
                assertEquals(end, reference.get().state());
            }
        }
    }

    @Test
    void invalidTransitionsDoNotPublishAndSnapshotRejectsInvalidArguments() {
        for (var active : List.of(RunState.ACCEPTED, RunState.COMPILING)) {
            var reference = new AtomicReference<>(new RunSnapshot(UUID.randomUUID(), active, 0));
            var before = reference.get();
            assertThrows(
                    IllegalStateException.class,
                    () -> RunLifecycle.move(reference, RunState.SUCCEEDED));
            assertThrows(
                    IllegalStateException.class,
                    () -> RunLifecycle.move(reference, RunState.WAITING));
            assertThrows(IllegalStateException.class, () -> RunLifecycle.move(reference, active));
            assertThrows(NullPointerException.class, () -> RunLifecycle.move(reference, null));
            assertSame(before, reference.get());
        }
        assertThrows(NullPointerException.class, () -> RunSnapshot.accepted(null));
        assertThrows(NullPointerException.class, () -> new RunSnapshot(UUID.randomUUID(), null, 0));
        assertThrows(
                IllegalArgumentException.class,
                () -> new RunSnapshot(UUID.randomUUID(), RunState.RUNNING, -1));
    }
}

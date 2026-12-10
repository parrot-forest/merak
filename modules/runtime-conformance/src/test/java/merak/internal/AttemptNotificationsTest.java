package merak.internal;

import merak.api.AttemptIdentity;
import merak.api.NodeIdentity;
import merak.api.Values;
import merak.support.MailboxCellRef;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.RejectedExecutionException;

import static org.junit.jupiter.api.Assertions.*;

class AttemptNotificationsTest {
    private AttemptIdentity attempt() {
        return new AttemptIdentity(
                NodeIdentity.root(UUID.randomUUID(), "node"), 1, UUID.randomUUID(), 0, 1);
    }

    @Test
    void attemptAndProgressBatchesRejectWithoutKeepingPartialCredits() {
        var tooSmall = new MailboxCellRef<ExecutionProtocol.JobCommand>(1);
        assertThrows(RejectedExecutionException.class, () -> new AttemptNotifications(tooSmall));
        assertEquals(0, tooSmall.mailbox().snapshot().occupied());
        var address = new MailboxCellRef<ExecutionProtocol.JobCommand>(5);
        try (var notifications = new AttemptNotifications(address)) {
            assertThrows(RejectedExecutionException.class, () -> notifications.progress(true));
            assertEquals(2, address.mailbox().snapshot().reserved());
        }
        assertEquals(0, address.mailbox().snapshot().occupied());
    }

    @Test
    void fullOrdinaryMailboxCannotRejectAnyAdmittedAttemptOrContinuationSignal() {
        var address = new MailboxCellRef<ExecutionProtocol.JobCommand>(6);
        var attempt = attempt();
        var deadline = new ContinuationDeadline(System.nanoTime(), Duration.ofSeconds(5));
        var completed =
                new ExecutionProtocol.NodeCompleted(
                        UUID.randomUUID(), attempt, Values.empty(), Values.empty(), null);
        try (var notifications = new AttemptNotifications(address)) {
            var progress = notifications.progress(true);
            assertThrows(RejectedExecutionException.class, address::reserve);
            notifications.started(attempt);
            progress.waiting(attempt);
            progress.queued(attempt, deadline);
            progress.resumed(attempt, deadline);
            notifications.completed(completed);
            notifications.completed(completed);
            assertEquals(6, address.mailbox().snapshot().queued());
        }
        List<Class<?>> types = new ArrayList<>();
        while (address.mailbox().snapshot().queued() != 0) {
            try (var delivery = address.mailbox().poll()) {
                types.add(delivery.message().getClass());
            }
        }
        assertEquals(
                List.of(
                        ExecutionProtocol.NodeStarted.class,
                        ExecutionProtocol.NodeWaiting.class,
                        ExecutionProtocol.ContinuationQueued.class,
                        ExecutionProtocol.ContinuationStarted.class,
                        ExecutionProtocol.NodeWaiting.class,
                        ExecutionProtocol.NodeCompleted.class),
                types);
        assertEquals(0, address.mailbox().snapshot().occupied());
    }

    @Test
    void closingUnusedStepCreditsPreservesAlreadyPublishedProgress() {
        var address = new MailboxCellRef<ExecutionProtocol.JobCommand>(6);
        try (var notifications = new AttemptNotifications(address)) {
            var progress = notifications.progress(true);
            progress.waiting(attempt());
            progress.close();
            progress.close();
            assertEquals(3, address.mailbox().snapshot().occupied());
            assertEquals(1, address.mailbox().snapshot().queued());
        }
        assertEquals(1, address.mailbox().snapshot().occupied());
        try (var delivery = address.mailbox().poll()) {
            assertTrue(((ExecutionProtocol.NodeWaiting) delivery.message()).waiting());
        }
        assertEquals(0, address.mailbox().snapshot().occupied());
    }

    @Test
    void eachAsyncStepHasFreshCreditsAndNoDeadlineUsesOnlyTwoSignals() {
        var address = new MailboxCellRef<ExecutionProtocol.JobCommand>(4);
        var attempt = attempt();
        try (var notifications = new AttemptNotifications(address)) {
            for (int step = 0; step < 20; step++) {
                var progress = notifications.progress(false);
                progress.waiting(attempt);
                progress.resumed(attempt, null);
                for (int signal = 0; signal < 2; signal++) {
                    try (var delivery = address.mailbox().poll()) {
                        assertInstanceOf(ExecutionProtocol.NodeWaiting.class, delivery.message());
                    }
                }
                assertEquals(2, address.mailbox().snapshot().occupied());
            }
        }
        assertEquals(0, address.mailbox().snapshot().occupied());
    }
}

package merak.internal;

import merak.api.AttemptIdentity;
import merak.api.NodeIdentity;
import merak.api.Values;
import merak.support.MailboxCellRef;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.RejectedExecutionException;

import static org.junit.jupiter.api.Assertions.*;

class RunNotificationsTest {
    private ExecutionProtocol.NodeCompleted pending() {
        var attempt =
                new AttemptIdentity(
                        NodeIdentity.root(UUID.randomUUID(), "node"), 1, UUID.randomUUID(), 1, 1);
        return new ExecutionProtocol.NodeCompleted(
                UUID.randomUUID(), attempt, Values.empty(), Values.empty(), null);
    }

    private RunNotifications notifications(MailboxCellRef<ExecutionProtocol.JobCommand> address) {
        var initial = address.reserve(2);
        return new RunNotifications(address, initial.get(0), initial.get(1));
    }

    @Test
    void admittedControlCompletionSurvivesFullAndSealedMailboxExactlyOnce() {
        var address = new MailboxCellRef<ExecutionProtocol.JobCommand>(3);
        var pending = pending();
        try (var notifications = notifications(address)) {
            notifications.registerCompletion(pending.attempt());
            notifications.registerCompletion(pending.attempt());
            assertEquals(3, address.mailbox().snapshot().occupied());
            assertThrows(RejectedExecutionException.class, address::reserve);
            address.mailbox().seal();
            assertTrue(notifications.complete(pending));
            assertFalse(notifications.complete(pending));
        }
        assertEquals(1, address.mailbox().snapshot().occupied());
        try (var delivery = address.mailbox().poll()) {
            assertEquals(
                    new ExecutionProtocol.DeferredCompletion(pending.eventId()),
                    delivery.message());
        }
        assertTrue(address.mailbox().snapshot().drained());
    }

    @Test
    void recoveryBatchRejectsAtomicallyAndCanRetryAfterUnrelatedReservationIsReleased() {
        var address = new MailboxCellRef<ExecutionProtocol.JobCommand>(5);
        var recovery = new RunRecovery();
        var pending = List.of(pending(), pending(), pending());
        pending.forEach(message -> recovery.pending.put(message.eventId(), message));
        var unrelated = address.reserve();
        try (var notifications = notifications(address)) {
            assertThrows(
                    RejectedExecutionException.class,
                    () -> notifications.prepareRecovery(recovery, false, 0));
            assertEquals(3, address.mailbox().snapshot().occupied());
            unrelated.close();
            notifications.prepareRecovery(recovery, false, 0);
            notifications.prepareRecovery(recovery, false, 0);
            assertEquals(5, address.mailbox().snapshot().occupied());
            assertThrows(RejectedExecutionException.class, address::reserve);
            pending.forEach(message -> assertTrue(notifications.complete(message)));
        }
        for (var message : pending) {
            try (var delivery = address.mailbox().poll()) {
                assertEquals(
                        new ExecutionProtocol.DeferredCompletion(message.eventId()),
                        delivery.message());
            }
        }
        assertEquals(0, address.mailbox().snapshot().occupied());
    }

    @Test
    void cancelledControlReleasesOnlyItsOwnUnusedContinuation() {
        var address = new MailboxCellRef<ExecutionProtocol.JobCommand>(4);
        var first = pending();
        var second = pending();
        try (var notifications = notifications(address)) {
            notifications.registerCompletion(first.attempt());
            notifications.registerCompletion(second.attempt());
            notifications.retireAttempt(first.attempt());
            notifications.retireAttempt(first.attempt());
            assertEquals(3, address.mailbox().snapshot().occupied());
            assertFalse(notifications.complete(first));
            assertTrue(notifications.complete(second));
        }
        try (var delivery = address.mailbox().poll()) {
            assertEquals(
                    new ExecutionProtocol.DeferredCompletion(second.eventId()), delivery.message());
        }
        assertEquals(0, address.mailbox().snapshot().occupied());
    }
}

package merak.runtime.control;

import merak.runtime.BackendId;
import merak.runtime.RuntimeConfiguration;
import merak.runtime.akka.AkkaBackend;
import merak.runtime.executor.ExecutorBackend;
import merak.runtime.spi.RuntimeBackendProvider;
import merak.runtime.spi.CellFactory;
import merak.runtime.spi.CellHandler;
import merak.runtime.spi.CellPlacement;
import merak.runtime.spi.CellRef;
import merak.runtime.spi.CellSystem;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/** 独立承载共享同一引擎额度，预创建、失败、关闭及真实清理均不复制或提前归还信用。 */
@Timeout(15)
class SharedControlCapacityTest {
    private record Start(
            CellPlacement<Object> placement,
            CellFactory<Object> factory,
            CompletableFuture<CellRef<Object>> reply) {}

    private record Probe(CompletableFuture<Void> reply) {}

    private static RuntimeConfiguration configuration(BackendId backend, int capacity) {
        return new RuntimeConfiguration(backend, Set.of(backend), 2, 16, capacity, 1);
    }

    private static CellSystem<Object> start(
            ControlCapacity capacity, AtomicInteger factories, RuntimeBackendProvider backend) {
        return backend.start(
                context -> {
                    factories.incrementAndGet();
                    return new CellHandler<>() {
                        @Override
                        public void onMessage(Object message) {
                            if (message instanceof Start start) {
                                start.reply()
                                        .complete(
                                                start.placement().start(start.factory(), "child"));
                            } else if (message instanceof Probe probe) {
                                probe.reply().complete(null);
                            }
                        }

                        @Override
                        public void onStop() {}
                    };
                },
                "shared-capacity-" + UUID.randomUUID(),
                configuration(backend.descriptor().id(), capacity.snapshot().capacity()),
                capacity);
    }

    private static void ready(CellSystem<Object> system) throws Exception {
        var reply = new CompletableFuture<Void>();
        system.tell(new Probe(reply));
        reply.get(5, TimeUnit.SECONDS);
    }

    private static void stop(CellSystem<?> system) throws Exception {
        system.terminate();
        system.termination().toCompletableFuture().get(5, TimeUnit.SECONDS);
    }

    @Test
    void precreatedAddressesAcrossTwoSystemsConsumeOneGlobalLimit() throws Exception {
        var capacity = new ControlCapacity(3);
        var factories = new AtomicInteger();
        var left = start(capacity, factories, new AkkaBackend());
        var right = start(capacity, factories, new ExecutorBackend());
        try {
            ready(left);
            ready(right);
            assertEquals(2, factories.get());
            try (var held = left.prepareChild(new Object())) {
                assertEquals(3, capacity.snapshot().occupied());
                assertThrows(
                        RejectedExecutionException.class, () -> right.prepareChild(new Object()));
                assertEquals(2, factories.get(), "A rejected placement must not run a factory");
            }
            assertEquals(2, capacity.snapshot().occupied());
            try (var admitted = right.prepareChild(new Object())) {
                assertNotNull(admitted.reference());
                assertEquals(3, capacity.snapshot().occupied());
            }
        } finally {
            stop(left);
            stop(right);
            capacity.close();
        }
        assertTrue(capacity.snapshot().drained());
    }

    @Test
    void oneSystemCannotReturnTheOtherSystemsOrBlockedCleanupCredit() throws Exception {
        var capacity = new ControlCapacity(3);
        var factories = new AtomicInteger();
        var left = start(capacity, factories, new ExecutorBackend());
        var right = start(capacity, factories, new AkkaBackend());
        var cleaning = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var initialized = new CompletableFuture<Void>();
        try {
            ready(left);
            ready(right);
            var child = left.prepareChild(new Object());
            var started = new CompletableFuture<CellRef<Object>>();
            left.tell(
                    new Start(
                            child,
                            context -> {
                                initialized.complete(null);
                                return new CellHandler<>() {
                                    @Override
                                    public void onMessage(Object message) {}

                                    @Override
                                    public void onStop() throws Exception {
                                        cleaning.countDown();
                                        assertTrue(release.await(5, TimeUnit.SECONDS));
                                    }
                                };
                            },
                            started));
            started.get(5, TimeUnit.SECONDS);
            initialized.get(5, TimeUnit.SECONDS);
            left.terminate();
            assertTrue(cleaning.await(5, TimeUnit.SECONDS));
            assertEquals(3, capacity.snapshot().occupied());
            assertFalse(left.termination().toCompletableFuture().isDone());
            assertThrows(RejectedExecutionException.class, () -> right.prepareChild(new Object()));
            release.countDown();
            left.termination().toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertEquals(1, capacity.snapshot().occupied());
            try (var first = right.prepareChild(new Object());
                    var second = right.prepareChild(new Object())) {
                assertNotNull(first.reference());
                assertNotNull(second.reference());
                assertEquals(3, capacity.snapshot().occupied());
            }
            ready(right);
        } finally {
            release.countDown();
            stop(left);
            stop(right);
            capacity.close();
        }
        assertTrue(capacity.snapshot().drained());
    }

    @Test
    void sealingGlobalAdmissionPreservesAcceptedNotificationsAndRealStop() throws Exception {
        var capacity = new ControlCapacity(1);
        var system = start(capacity, new AtomicInteger(), new ExecutorBackend());
        try {
            ready(system);
            var accepted = system.reserve();
            capacity.close();
            assertThrows(RejectedExecutionException.class, () -> system.prepareChild(new Object()));
            var completed = new CompletableFuture<Void>();
            assertTrue(accepted.publish(new Probe(completed)));
            completed.get(5, TimeUnit.SECONDS);
            assertEquals(1, capacity.snapshot().occupied());
        } finally {
            stop(system);
        }
        assertTrue(capacity.snapshot().drained());
        assertThrows(RejectedExecutionException.class, capacity::acquire);
    }

    @Test
    void failedCarrierCreationReturnsOnlyItsOwnCreditBeforeFactoryEffects() {
        var capacity = new ControlCapacity(1);
        var cells =
                new ControlCells(
                        configuration(BackendId.AKKA, 1),
                        capacity,
                        () -> {},
                        failure -> fail(failure));
        var factories = new AtomicInteger();
        var rejected = new IllegalStateException("Injected carrier creation failure");
        assertSame(
                rejected,
                assertThrows(
                        IllegalStateException.class,
                        () ->
                                cells.root(
                                        context -> {
                                            factories.incrementAndGet();
                                            return null;
                                        },
                                        "root",
                                        (cell, name) -> {
                                            throw rejected;
                                        })));
        assertEquals(0, factories.get());
        assertEquals(0, capacity.snapshot().occupied());
        try (var first = capacity.acquire()) {
            first.close();
            try (var next = capacity.acquire()) {
                first.close();
                assertEquals(1, capacity.snapshot().occupied());
            }
        }
        assertEquals(0, capacity.snapshot().occupied());
    }

    @Test
    void mismatchedCapacityIsRejectedBeforeAProviderCreatesItsSystem() {
        var capacity = new ControlCapacity(1);
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new AkkaBackend()
                                .start(
                                        context -> null,
                                        "invalid-capacity",
                                        configuration(BackendId.AKKA, 2),
                                        capacity));
        assertEquals(0, capacity.snapshot().occupied());
    }
}

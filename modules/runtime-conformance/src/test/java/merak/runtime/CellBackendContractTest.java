package merak.runtime;

import merak.runtime.akka.AkkaBackend;
import merak.runtime.executor.ExecutorBackend;
import merak.runtime.spi.RuntimeBackendProvider;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import java.util.stream.Stream;
import merak.runtime.spi.CellFactory;
import merak.runtime.spi.CellHandler;
import merak.runtime.spi.CellSystem;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.*;

/** 后端承载合同，与图/权限/预算的共享内核测试分别验收。 */
@Timeout(15)
class CellBackendContractTest {
    private record Inspect(CompletableFuture<List<Integer>> reply) {}

    private record StopChild() {}

    private record ChildStopped() {}

    private static Stream<RuntimeBackendProvider> backends() {
        return Stream.of(new AkkaBackend(), new ExecutorBackend());
    }

    private static void until(java.util.function.BooleanSupplier condition) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() >= deadline) {
                fail("Control traffic did not reach the expected state");
            }
            Thread.sleep(2);
        }
    }

    @ParameterizedTest
    @MethodSource("backends")
    void trafficIncludesUnpublishedQueuedAndProcessingMessages(RuntimeBackendProvider backend)
            throws Exception {
        var initialized = new CompletableFuture<Void>();
        var entered = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        var finished = new CompletableFuture<Void>();
        var system =
                start(
                        backend,
                        context -> {
                            initialized.complete(null);
                            return new CellHandler<>() {
                                @Override
                                public void onMessage(Object message) throws Exception {
                                    if (message.equals("blocked")) {
                                        entered.countDown();
                                        assertTrue(release.await(5, TimeUnit.SECONDS));
                                    } else if (message.equals("queued")) {
                                        finished.complete(null);
                                    }
                                }

                                @Override
                                public void onStop() {}
                            };
                        });
        try {
            initialized.get(5, TimeUnit.SECONDS);
            until(() -> system.statistics().controlTraffic().processingMessages() == 0);
            var baseline = system.statistics().controlTraffic();
            try (var blocked = system.reserve();
                    var unpublished = system.reserve();
                    var queued = system.reserve()) {
                assertEquals(
                        baseline.reservedMessages() + 3,
                        system.statistics().controlTraffic().reservedMessages());
                assertTrue(blocked.publish("blocked"));
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                assertTrue(queued.publish("queued"));
                var occupied = system.statistics().controlTraffic();
                assertEquals(baseline.reservedMessages() + 1, occupied.reservedMessages());
                assertEquals(1, occupied.queuedMessages());
                assertEquals(1, occupied.processingMessages());
                assertEquals(1, occupied.runningWakeups());
                assertEquals(0, occupied.queuedWakeups());
                assertTrue(occupied.occupiedMessages() <= occupied.messageCapacity());
                unpublished.close();
                assertEquals(
                        baseline.reservedMessages(),
                        system.statistics().controlTraffic().reservedMessages());
                release.countDown();
                finished.get(5, TimeUnit.SECONDS);
                until(() -> system.statistics().controlTraffic().processingMessages() == 0);
                var drained = system.statistics().controlTraffic();
                assertEquals(0, drained.queuedMessages());
                assertEquals(baseline.reservedMessages(), drained.reservedMessages());
                assertEquals(baseline.occupiedWakeups(), drained.occupiedWakeups());
            }
        } finally {
            release.countDown();
            system.terminate();
            system.termination().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
        var closed = system.statistics().controlTraffic();
        assertEquals(0, closed.occupiedMessages());
        assertEquals(0, closed.occupiedWakeups());
        assertEquals(0, closed.messageCapacity());
    }

    private CellSystem<Object> start(RuntimeBackendProvider backend, CellFactory<Object> factory) {
        var defaults = RuntimeConfiguration.defaults();
        var configuration =
                new RuntimeConfiguration(
                        backend.descriptor().id(),
                        Set.of(backend.descriptor().id()),
                        defaults.coordinationThreads(),
                        defaults.mailboxCapacity(),
                        defaults.controlCellCapacity(),
                        defaults.eventsPerTurn());
        return backend.start(
                factory,
                "cell-contract-" + UUID.randomUUID(),
                configuration,
                new merak.runtime.control.ControlCapacity(configuration.controlCellCapacity()));
    }

    private static <T, U> merak.runtime.spi.CellRef<U> startChild(
            merak.runtime.spi.CellContext<T> context,
            merak.runtime.spi.CellFactory<U> factory,
            String name,
            T stoppedMessage) {
        try (var placement = context.<U>prepareChild(stoppedMessage)) {
            return placement.start(factory, name);
        }
    }

    @ParameterizedTest
    @MethodSource("backends")
    void oneCellProcessesMessagesInOrderWithoutConcurrentStateMutation(
            RuntimeBackendProvider backend) throws Exception {
        AtomicBoolean receiving = new AtomicBoolean();
        CellSystem<Object> system =
                start(
                        backend,
                        context ->
                                new CellHandler<>() {
                                    private final List<Integer> received = new ArrayList<>();

                                    @Override
                                    public void onMessage(Object message) {
                                        assertTrue(receiving.compareAndSet(false, true));
                                        try {
                                            if (message instanceof Integer value) {
                                                received.add(value);
                                            } else if (message instanceof Inspect inspection) {
                                                inspection.reply().complete(List.copyOf(received));
                                            }
                                        } finally {
                                            receiving.set(false);
                                        }
                                    }

                                    @Override
                                    public void onStop() {}
                                });
        try {
            for (int value = 0; value < 100; value++) {
                system.tell(value);
            }
            CompletableFuture<List<Integer>> reply = new CompletableFuture<>();
            system.tell(new Inspect(reply));
            assertEquals(
                    java.util.stream.IntStream.range(0, 100).boxed().toList(),
                    reply.get(5, TimeUnit.SECONDS));
        } finally {
            system.terminate();
            system.termination().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    @ParameterizedTest
    @MethodSource("backends")
    void childStoppedNotificationFollowsTheChildCleanup(RuntimeBackendProvider backend)
            throws Exception {
        AtomicBoolean cleaned = new AtomicBoolean();
        CompletableFuture<Boolean> stopped = new CompletableFuture<>();
        CellSystem<Object> system =
                start(
                        backend,
                        context -> {
                            var child =
                                    startChild(
                                            context,
                                            childContext ->
                                                    new CellHandler<Object>() {
                                                        @Override
                                                        public void onMessage(Object message) {}

                                                        @Override
                                                        public void onStop() {
                                                            cleaned.set(true);
                                                        }
                                                    },
                                            "child",
                                            new ChildStopped());
                            return new CellHandler<>() {
                                @Override
                                public void onMessage(Object message) {
                                    if (message instanceof StopChild) {
                                        context.stop(child);
                                    } else if (message instanceof ChildStopped) {
                                        stopped.complete(cleaned.get());
                                    }
                                }

                                @Override
                                public void onStop() {}
                            };
                        });
        try {
            system.tell(new StopChild());
            assertTrue(stopped.get(5, TimeUnit.SECONDS));
        } finally {
            system.terminate();
            system.termination().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    @ParameterizedTest
    @MethodSource("backends")
    void keyedTimerReplacementAndCancellationCannotDeliverOldSignals(RuntimeBackendProvider backend)
            throws Exception {
        CompletableFuture<Integer> received = new CompletableFuture<>();
        CellSystem<Object> system =
                start(
                        backend,
                        context -> {
                            context.timers().startSingleTimer("step", -1, java.time.Duration.ZERO);
                            context.timers().cancel("step");
                            context.timers().startSingleTimer("step", -2, java.time.Duration.ZERO);
                            context.timers().startSingleTimer("step", 42, java.time.Duration.ZERO);
                            return new CellHandler<>() {
                                @Override
                                public void onMessage(Object message) {
                                    received.complete((Integer) message);
                                }

                                @Override
                                public void onStop() {
                                    context.timers().cancelAll();
                                }
                            };
                        });
        try {
            assertEquals(42, received.get(5, TimeUnit.SECONDS));
        } finally {
            system.terminate();
            system.termination().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    @ParameterizedTest
    @MethodSource("backends")
    void providerDescriptorFreezesCapabilitiesAndDeclaresCellContract(
            RuntimeBackendProvider backend) {
        var capabilities = java.util.EnumSet.allOf(merak.runtime.spi.CellCapability.class);
        var descriptor =
                new merak.runtime.spi.RuntimeBackendDescriptor(
                        backend.descriptor().id(), 2, 17, capabilities);
        capabilities.clear();
        assertEquals(
                java.util.EnumSet.allOf(merak.runtime.spi.CellCapability.class),
                descriptor.capabilities());
        assertThrows(UnsupportedOperationException.class, descriptor.capabilities()::clear);
        assertEquals(descriptor, backend.descriptor());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new merak.runtime.spi.RuntimeBackendDescriptor(
                                BackendId.AKKA, 0, 17, Set.of()));
        assertThrows(
                NullPointerException.class,
                () -> new merak.runtime.spi.RuntimeBackendDescriptor(BackendId.AKKA, 1, 17, null));
    }

    @Test
    void runtimeConfigurationFreezesAllowedBackendsAndRejectsInvalidDefaults() {
        var allowed = new java.util.HashSet<>(Set.of(BackendId.AKKA));
        RuntimeConfiguration configuration =
                new RuntimeConfiguration(BackendId.AKKA, allowed, 2, 32, 32, 8);
        allowed.clear();
        assertEquals(Set.of(BackendId.AKKA), configuration.allowedBackends());
        assertThrows(
                UnsupportedOperationException.class,
                () -> configuration.allowedBackends().add(BackendId.EXECUTOR));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new RuntimeConfiguration(
                                BackendId.EXECUTOR, Set.of(BackendId.AKKA), 2, 32, 32, 8));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new RuntimeConfiguration(
                                BackendId.AKKA, Set.of(BackendId.AKKA), 0, 32, 32, 8));
    }

    @ParameterizedTest
    @MethodSource("backends")
    void callbacksCanReadSelfButCannotMutateOwnerControl(RuntimeBackendProvider backend)
            throws Exception {
        CompletableFuture<merak.runtime.spi.CellContext<Object>> published =
                new CompletableFuture<>();
        CellSystem<Object> system =
                start(
                        backend,
                        context -> {
                            published.complete(context);
                            return new CellHandler<>() {
                                @Override
                                public void onMessage(Object message) {
                                    context.assertOwner();
                                }

                                @Override
                                public void onStop() {}
                            };
                        });
        try {
            var context = published.get(5, TimeUnit.SECONDS);
            assertThrows(IllegalStateException.class, context::assertOwner);
            assertThrows(IllegalStateException.class, () -> context.timers().cancelAll());
            assertDoesNotThrow(() -> context.self().tell("callback signal"));
        } finally {
            system.terminate();
            system.termination().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    @ParameterizedTest
    @MethodSource("backends")
    void acceptedCompletionIsDeliveredWhenOrdinaryMailboxIsFull(RuntimeBackendProvider backend)
            throws Exception {
        var entered = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        CompletableFuture<List<Integer>> received = new CompletableFuture<>();
        var configuration =
                new RuntimeConfiguration(
                        backend.descriptor().id(), Set.of(backend.descriptor().id()), 2, 4, 1, 1);
        CellSystem<Integer> system =
                backend.start(
                        context ->
                                new CellHandler<>() {
                                    private final List<Integer> values = new ArrayList<>();

                                    @Override
                                    public void onMessage(Integer message) throws Exception {
                                        if (message == 1) {
                                            entered.countDown();
                                            assertTrue(release.await(5, TimeUnit.SECONDS));
                                        }
                                        values.add(message);
                                        if (message == 9) {
                                            received.complete(List.copyOf(values));
                                        }
                                    }

                                    @Override
                                    public void onStop() {}
                                },
                        "bounded-cell-" + UUID.randomUUID(),
                        configuration,
                        new merak.runtime.control.ControlCapacity(
                                configuration.controlCellCapacity()));
        try {
            var completion = system.reserve();
            system.tell(1);
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            system.tell(2);
            assertThrows(
                    java.util.concurrent.RejectedExecutionException.class, () -> system.tell(3));
            assertTrue(completion.publish(9));
            release.countDown();
            assertEquals(List.of(1, 2, 9), received.get(5, TimeUnit.SECONDS));
            assertFalse(completion.publish(10));
        } finally {
            release.countDown();
            system.terminate();
            system.termination().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    @ParameterizedTest
    @MethodSource("backends")
    void fullMailboxStillAcceptsTerminationAndRunsCleanup(RuntimeBackendProvider backend)
            throws Exception {
        var entered = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        AtomicBoolean cleaned = new AtomicBoolean();
        var configuration =
                new RuntimeConfiguration(
                        backend.descriptor().id(), Set.of(backend.descriptor().id()), 2, 3, 1, 1);
        CellSystem<Integer> system =
                backend.start(
                        context ->
                                new CellHandler<>() {
                                    @Override
                                    public void onMessage(Integer message) throws Exception {
                                        if (message == 1) {
                                            entered.countDown();
                                            assertTrue(release.await(5, TimeUnit.SECONDS));
                                        }
                                    }

                                    @Override
                                    public void onStop() {
                                        cleaned.set(true);
                                    }
                                },
                        "stop-full-cell-" + UUID.randomUUID(),
                        configuration,
                        new merak.runtime.control.ControlCapacity(
                                configuration.controlCellCapacity()));
        try {
            system.tell(1);
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            system.tell(2);
            assertThrows(java.util.concurrent.RejectedExecutionException.class, system::reserve);
            system.terminate();
            assertFalse(system.termination().toCompletableFuture().isDone());
            release.countDown();
            system.termination().toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertTrue(cleaned.get());
            assertThrows(
                    java.util.concurrent.RejectedExecutionException.class, () -> system.tell(3));
        } finally {
            release.countDown();
            system.terminate();
            system.termination().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }
}

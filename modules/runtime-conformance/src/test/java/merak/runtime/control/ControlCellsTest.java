package merak.runtime.control;

import merak.runtime.BackendId;
import merak.runtime.RuntimeConfiguration;
import merak.runtime.spi.CellContext;
import merak.runtime.spi.CellFactory;
import merak.runtime.spi.CellHandler;
import merak.runtime.spi.CellRef;
import merak.runtime.spi.ScheduledSignal;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.*;

/** 无线程的受控载体交错；特别覆盖最后一轮与真实停止之间的领取屏障。 */
class ControlCellsTest {
    @Test
    void deferredMessageStaysOwnedUntilARealOwnerProcessesItAndInitializationCannotForgeAFrame() {
        Harness harness = new Harness(3, 1, 1);
        AtomicReference<merak.runtime.spi.CellDeferred<Integer>> delayed = new AtomicReference<>();
        AtomicInteger completed = new AtomicInteger();
        var root =
                harness.<Integer>start(
                        context -> {
                            assertThrows(IllegalStateException.class, () -> context.defer(-1));
                            return handler(
                                    message -> {
                                        if (message == 1) delayed.set(context.defer(11));
                                        else {
                                            assertEquals(11, delayed.get().message());
                                            delayed.get().close();
                                            completed.incrementAndGet();
                                        }
                                    },
                                    () -> {});
                        });
        harness.drain();
        root.tell(1);
        harness.drain();
        assertEquals(2, root.snapshot().reserved());
        assertThrows(IllegalStateException.class, delayed.get()::message);
        root.tell(2);
        assertThrows(RejectedExecutionException.class, root::reserve);
        harness.drain();
        assertEquals(1, completed.get());
        assertEquals(1, root.snapshot().reserved());
        root.requestStop();
        harness.drain();
        harness.assertEmpty();
    }

    @Test
    void prepaidTimerStartsWhileFullAndRejectsAnotherCellsCreditWithoutConsumingIt() {
        Harness harness = new Harness(4, 2, 1);
        List<Integer> values = new ArrayList<>();
        AtomicReference<merak.runtime.spi.CellNotification<Integer>> accepted =
                new AtomicReference<>();
        AtomicReference<merak.runtime.spi.CellNotification<Integer>> foreign =
                new AtomicReference<>();
        var first =
                harness.<Integer>start(
                        context ->
                                handler(
                                        message -> {
                                            if (message == 2) {
                                                values.add(message);
                                                return;
                                            }
                                            assertThrows(
                                                    IllegalArgumentException.class,
                                                    () ->
                                                            context.timers()
                                                                    .startReserved(
                                                                            "foreign",
                                                                            9,
                                                                            Duration.ZERO,
                                                                            foreign.get()));
                                            assertThrows(
                                                    RejectedExecutionException.class,
                                                    context.self()::reserve);
                                            context.timers()
                                                    .startReserved(
                                                            "accepted",
                                                            2,
                                                            Duration.ZERO,
                                                            accepted.get());
                                        },
                                        () -> {}));
        var second = harness.<Integer>start(context -> handler(values::add, () -> {}));
        harness.drain();
        foreign.set(second.reserve());
        accepted.set(first.reserve());
        var filler = first.reserve();
        first.tell(1);
        harness.drain();
        assertEquals(1, harness.timers.size());
        assertTrue(foreign.get().publish(7));
        harness.timers.remove(0).run();
        harness.drain();
        first.requestStop();
        second.requestStop();
        filler.close();
        harness.drain();
        assertEquals(2, values.size());
        assertEquals(Set.of(7, 2), Set.copyOf(values));
        harness.assertEmpty();
    }

    @Test
    void deferringATimerDoesNotReuseItsAlreadyConsumedGenerationClaim() {
        Harness harness = new Harness(4, 1, 1);
        List<Integer> values = new ArrayList<>();
        var root =
                harness.<Integer>start(
                        context -> {
                            context.timers().startSingleTimer("initial", 1, Duration.ZERO);
                            return handler(
                                    message -> {
                                        values.add(message);
                                        if (message == 1) assertTrue(context.defer(2).requeue(2));
                                    },
                                    () -> {});
                        });
        harness.drain();
        var elapsed = harness.timers.remove(0);
        elapsed.run();
        harness.drain();
        assertEquals(List.of(1, 2), values);
        assertEquals(1, root.snapshot().reserved());
        root.requestStop();
        harness.drain();
        harness.assertEmpty();
    }

    @Test
    void preparedMessagesStayParkedUntilTheParentStartsTheChild() {
        Harness harness = new Harness(8, 2, 1);
        AtomicInteger factories = new AtomicInteger();
        List<String> order = new ArrayList<>();
        AtomicReference<merak.runtime.spi.CellPlacement<Integer>> prepared =
                new AtomicReference<>();
        var root =
                harness.<Integer>start(
                        context ->
                                handler(
                                        message -> {
                                            if (message == 1) {
                                                var child =
                                                        prepared.get()
                                                                .start(
                                                                        childContext -> {
                                                                            factories
                                                                                    .incrementAndGet();
                                                                            order.add(
                                                                                    "initialized");
                                                                            return handler(
                                                                                    value ->
                                                                                            order
                                                                                                    .add(
                                                                                                            "message:"
                                                                                                                    + value),
                                                                                    () ->
                                                                                            order
                                                                                                    .add(
                                                                                                            "cleaned"));
                                                                        },
                                                                        "child");
                                                assertSame(prepared.get().reference(), child);
                                            }
                                        },
                                        () -> {}));
        harness.drain();
        var placement = root.<Integer>prepareChildForHost(-1);
        prepared.set(placement);
        placement.reference().tell(42);
        harness.drain();
        assertEquals(0, factories.get());
        assertEquals(1, harness.initialized.get());
        assertEquals(2, harness.cells.snapshot().occupied());
        assertEquals(0, harness.cells.snapshot().queued());
        root.tell(1);
        harness.drain();
        assertEquals(List.of("initialized", "message:42"), order);
        placement.close();
        assertEquals(2, harness.cells.snapshot().occupied());
        root.requestStop();
        harness.drain();
        assertEquals(List.of("initialized", "message:42", "cleaned"), order);
        harness.assertEmpty();
    }

    @Test
    void closingAnUnstartedPlacementReturnsBothAddressesAndInvalidatesOldNotifications() {
        Harness harness = new Harness(8, 2, 1);
        var root =
                harness.<Integer>start(
                        context -> handler(message -> fail("No stopped child exists"), () -> {}));
        harness.drain();
        var placement = root.<Integer>prepareChildForHost(-1);
        var delayed = placement.reference().reserve();
        placement.reference().tell(42);
        assertEquals(2, root.snapshot().occupied());
        assertThrows(
                IllegalStateException.class,
                () -> placement.start(context -> handler(message -> {}, () -> {}), "child"));
        placement.close();
        placement.close();
        assertFalse(delayed.publish(99));
        assertThrows(RejectedExecutionException.class, placement.reference()::reserve);
        assertEquals(1, root.snapshot().occupied());
        assertEquals(1, harness.cells.snapshot().occupied());
        root.requestStop();
        harness.drain();
        harness.assertEmpty();
    }

    @Test
    void parentTerminationRetiresPreparedChildrenWithoutInventingAChildCleanup() {
        Harness harness = new Harness(8, 2, 1);
        var root =
                harness.<Integer>start(
                        context ->
                                handler(message -> fail("Unstarted child cannot stop"), () -> {}));
        harness.drain();
        var placement = root.<Integer>prepareChildForHost(-1);
        var delayed = placement.reference().reserve();
        root.requestStop();
        assertFalse(delayed.publish(42));
        harness.drain();
        assertEquals(1, harness.initialized.get());
        placement.close();
        assertThrows(RejectedExecutionException.class, () -> root.prepareChildForHost(-1));
        harness.assertEmpty();
    }

    @Test
    void placementCanStartOnceAndHostAdmissionUsesTheSameGlobalCapacity() {
        Harness harness = new Harness(8, 2, 1);
        AtomicReference<merak.runtime.spi.CellPlacement<Integer>> prepared =
                new AtomicReference<>();
        AtomicInteger factories = new AtomicInteger();
        var root =
                harness.<Integer>start(
                        context ->
                                handler(
                                        message -> {
                                            if (message != 1) return;
                                            var placement = prepared.get();
                                            placement.start(
                                                    child -> {
                                                        factories.incrementAndGet();
                                                        return handler(value -> {}, () -> {});
                                                    },
                                                    "child");
                                            assertThrows(
                                                    IllegalStateException.class,
                                                    () ->
                                                            placement.start(
                                                                    child ->
                                                                            handler(
                                                                                    value -> {},
                                                                                    () -> {}),
                                                                    "duplicate"));
                                        },
                                        () -> {}));
        harness.drain();
        prepared.set(root.prepareChildForHost(-1));
        assertThrows(RejectedExecutionException.class, () -> root.prepareChildForHost(-2));
        assertEquals(2, root.snapshot().occupied());
        root.tell(1);
        harness.drain();
        assertEquals(1, factories.get());
        root.requestStop();
        harness.drain();
        harness.assertEmpty();
    }

    @Test
    void hostPreparationAndParentStopRaceWithoutLeakingPendingAddresses() throws Exception {
        var callers = java.util.concurrent.Executors.newFixedThreadPool(2);
        try {
            for (int iteration = 0; iteration < 300; iteration++) {
                Harness harness = new Harness(8, 2, 1);
                var root =
                        harness.<Integer>start(
                                context -> handler(message -> fail("No child started"), () -> {}));
                harness.drain();
                var start = new java.util.concurrent.CyclicBarrier(2);
                var prepare =
                        callers.submit(
                                () -> {
                                    start.await(5, java.util.concurrent.TimeUnit.SECONDS);
                                    try {
                                        return root.<Integer>prepareChildForHost(-1);
                                    } catch (RejectedExecutionException closed) {
                                        return null;
                                    }
                                });
                var stop =
                        callers.submit(
                                () -> {
                                    start.await(5, java.util.concurrent.TimeUnit.SECONDS);
                                    root.requestStop();
                                    return null;
                                });
                var placement = prepare.get(5, java.util.concurrent.TimeUnit.SECONDS);
                stop.get(5, java.util.concurrent.TimeUnit.SECONDS);
                if (placement != null) {
                    placement.close();
                    assertThrows(RejectedExecutionException.class, placement.reference()::reserve);
                }
                harness.drain();
                assertTrue(harness.failures.isEmpty());
                harness.assertEmpty();
            }
        } finally {
            callers.shutdownNow();
            assertTrue(callers.awaitTermination(5, java.util.concurrent.TimeUnit.SECONDS));
        }
    }

    private static final class Harness implements ControlCells.Owner {
        private final ArrayDeque<Runnable> nativeSignals = new ArrayDeque<>();
        private final List<Throwable> failures = new ArrayList<>();
        private final List<Runnable> timers = new ArrayList<>();
        private final ControlCells cells;
        private final AtomicInteger initialized = new AtomicInteger();
        private final AtomicInteger stopped = new AtomicInteger();
        private boolean rejectLaunch;

        private Harness(int mailbox, int ready, int events) {
            RuntimeConfiguration configuration =
                    new RuntimeConfiguration(
                            BackendId.AKKA, Set.of(BackendId.AKKA), 2, mailbox, ready, events);
            cells =
                    new ControlCells(
                            configuration,
                            new ControlCapacity(configuration.controlCellCapacity()),
                            () -> nativeSignals.addLast(() -> cells().dispatchReady()),
                            failures::add);
        }

        private ControlCells cells() {
            return cells;
        }

        private <T> ControlCells.Cell<T> start(CellFactory<T> factory) {
            return cells.root(factory, "root", this);
        }

        @Override
        public ControlCells.Carrier launch(ControlCells.Cell<?> cell, String name) {
            if (rejectLaunch) {
                throw new RejectedExecutionException("injected launch rejection");
            }
            return new ControlCells.Carrier() {
                @Override
                public void initialize() {
                    nativeSignals.addLast(
                            () -> {
                                initialized.incrementAndGet();
                                cell.initialize(Harness.this);
                            });
                }

                @Override
                public void dispatch(ControlPump.Dispatch dispatch) {
                    nativeSignals.addLast(
                            () -> {
                                try {
                                    cell.run(dispatch);
                                } catch (Exception failure) {
                                    throw new AssertionError(failure);
                                }
                                if (cell.readyToStop()) {
                                    // 故意把PostStop延迟至其它泵唤醒之后，暴露最后一轮的重复领取。
                                    nativeSignals.addLast(
                                            () -> {
                                                cell.stopped();
                                                stopped.incrementAndGet();
                                            });
                                }
                            });
                }
            };
        }

        @Override
        public ScheduledSignal schedule(Duration delay, Runnable elapsed) {
            timers.add(elapsed);
            return () -> timers.remove(elapsed);
        }

        private void drain() {
            int signals = 0;
            while (!nativeSignals.isEmpty()) {
                assertTrue(++signals < 10000, "Control carrier must become idle");
                nativeSignals.removeFirst().run();
            }
        }

        private void assertEmpty() {
            assertEquals(0, cells.snapshot().occupied());
            assertEquals(initialized.get(), stopped.get());
            assertTrue(nativeSignals.isEmpty());
            assertTrue(timers.isEmpty());
        }
    }

    private static <T> CellHandler<T> handler(Consumer<T> receive, Runnable cleanup) {
        return new CellHandler<>() {
            @Override
            public void onMessage(T message) {
                receive.accept(message);
            }

            @Override
            public void onStop() {
                cleanup.run();
            }
        };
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

    @Test
    void rootAndSelfShareCapacityIncludingTheReservedStopCredit() {
        Harness harness = new Harness(4, 1, 1);
        AtomicReference<CellContext<Integer>> owner = new AtomicReference<>();
        List<Integer> received = new ArrayList<>();
        var root =
                harness.<Integer>start(
                        context -> {
                            owner.set(context);
                            return handler(received::add, () -> {});
                        });
        harness.drain();
        assertSame(root, owner.get().self());
        var completion = root.reserve();
        root.tell(1);
        owner.get().self().tell(2);
        assertThrows(RejectedExecutionException.class, () -> root.tell(3));
        assertTrue(completion.publish(9));
        harness.drain();
        assertEquals(List.of(1, 2, 9), received);
        assertEquals(1, root.snapshot().occupied());
        root.requestStop();
        harness.drain();
        assertFalse(completion.publish(10));
        assertThrows(RejectedExecutionException.class, root::reserve);
        harness.assertEmpty();
    }

    @Test
    void fullMailboxStillStopsAndDoesNotDispatchAgainBeforePhysicalCleanup() {
        Harness harness = new Harness(4, 1, 1);
        AtomicInteger cleanup = new AtomicInteger();
        List<Integer> received = new ArrayList<>();
        var root =
                harness.<Integer>start(context -> handler(received::add, cleanup::incrementAndGet));
        harness.drain();
        var late = root.reserve();
        root.tell(1);
        root.requestStop();
        assertTrue(late.publish(2));
        harness.drain();
        assertEquals(List.of(1), received);
        assertEquals(1, cleanup.get());
        harness.assertEmpty();
    }

    @Test
    void childCleanupAndItsParentNotificationAreAdmittedBeforeInitialization() {
        Harness harness = new Harness(4, 2, 1);
        List<String> order = new ArrayList<>();
        var root =
                harness.<String>start(
                        context -> {
                            var child =
                                    startChild(
                                            context,
                                            childContext ->
                                                    handler(
                                                            message -> {},
                                                            () -> order.add("child-cleanup")),
                                            "child",
                                            "child-stopped");
                            context.stop(child);
                            return handler(order::add, () -> order.add("parent-cleanup"));
                        });
        harness.drain();
        assertEquals(List.of("child-cleanup", "child-stopped"), order);
        root.requestStop();
        harness.drain();
        assertEquals(List.of("child-cleanup", "child-stopped", "parent-cleanup"), order);
        harness.assertEmpty();
    }

    @Test
    void parentTerminationWaitsForAllDescendantCleanupEvenWhenChildCleanupFails() {
        Harness harness = new Harness(8, 3, 1);
        List<String> cleanup = new ArrayList<>();
        var root =
                harness.<String>start(
                        context -> {
                            startChild(
                                    context,
                                    childContext -> {
                                        startChild(
                                                childContext,
                                                grandchild ->
                                                        handler(
                                                                message -> {},
                                                                () -> {
                                                                    cleanup.add("grandchild");
                                                                    throw new IllegalStateException(
                                                                            "injected cleanup failure");
                                                                }),
                                                "grandchild",
                                                "grandchild-stopped");
                                        return handler(
                                                message ->
                                                        fail(
                                                                "No business messages during stopping"),
                                                () -> cleanup.add("child"));
                                    },
                                    "child",
                                    "child-stopped");
                            return handler(
                                    message -> fail("No business messages during stopping"),
                                    () -> cleanup.add("root"));
                        });
        harness.drain();
        root.requestStop();
        harness.drain();
        assertEquals(List.of("grandchild", "child", "root"), cleanup);
        assertEquals(1, harness.failures.size());
        harness.assertEmpty();
    }

    @Test
    void childAdmissionFailureNeverRunsFactoryAndRollsBackParentWatchCredit() {
        Harness harness = new Harness(4, 1, 1);
        AtomicInteger childFactories = new AtomicInteger();
        var root =
                harness.<Integer>start(
                        context -> {
                            assertThrows(
                                    RejectedExecutionException.class,
                                    () ->
                                            startChild(
                                                    context,
                                                    childContext -> {
                                                        childFactories.incrementAndGet();
                                                        return handler(message -> {}, () -> {});
                                                    },
                                                    "child",
                                                    -1));
                            return handler(message -> {}, () -> {});
                        });
        harness.drain();
        assertEquals(0, childFactories.get());
        assertEquals(1, root.snapshot().occupied());
        root.requestStop();
        harness.drain();
        harness.assertEmpty();
    }

    @Test
    void carrierCreationFailureRollsBackBothAddressesWithoutAFalseStoppedNotification() {
        Harness harness = new Harness(6, 2, 1);
        var root =
                harness.<Integer>start(
                        context ->
                                handler(
                                        message -> {
                                            harness.rejectLaunch = true;
                                            assertThrows(
                                                    RejectedExecutionException.class,
                                                    () ->
                                                            startChild(
                                                                    context,
                                                                    child ->
                                                                            handler(
                                                                                    value -> {},
                                                                                    () -> {}),
                                                                    "child",
                                                                    -1));
                                            harness.rejectLaunch = false;
                                        },
                                        () -> {}));
        harness.drain();
        root.tell(1);
        harness.drain();
        assertEquals(1, root.snapshot().occupied());
        assertEquals(1, harness.cells.snapshot().occupied());
        root.requestStop();
        harness.drain();
        harness.assertEmpty();
    }

    @Test
    void initializationFailureStillCleansSpawnedChildrenAndNotifiesTheParent() {
        Harness harness = new Harness(8, 3, 1);
        List<String> order = new ArrayList<>();
        var root =
                harness.<String>start(
                        context -> {
                            startChild(
                                    context,
                                    childContext -> {
                                        startChild(
                                                childContext,
                                                grandchild ->
                                                        handler(
                                                                message -> {},
                                                                () -> order.add("grandchild")),
                                                "grandchild",
                                                "grandchild-stopped");
                                        throw new IllegalArgumentException(
                                                "injected initialization failure");
                                    },
                                    "child",
                                    "child-stopped");
                            return handler(order::add, () -> order.add("root"));
                        });
        harness.drain();
        assertEquals(List.of("grandchild", "child-stopped"), order);
        assertEquals(1, harness.failures.size());
        root.requestStop();
        harness.drain();
        harness.assertEmpty();
    }

    @Test
    void handlerFailureStopsTheTreeWithoutProcessingRemainingBusinessMessages() {
        Harness harness = new Harness(8, 1, 8);
        AtomicInteger mutations = new AtomicInteger();
        AtomicInteger cleanup = new AtomicInteger();
        var root =
                harness.<Integer>start(
                        context ->
                                handler(
                                        message -> {
                                            mutations.incrementAndGet();
                                            throw new IllegalStateException(
                                                    "injected handler failure");
                                        },
                                        cleanup::incrementAndGet));
        harness.drain();
        root.tell(1);
        root.tell(2);
        harness.drain();
        assertEquals(1, mutations.get());
        assertEquals(1, cleanup.get());
        assertEquals(1, harness.failures.size());
        harness.assertEmpty();
    }

    @Test
    void stoppingAnotherRuntimeChildIsRejectedBeforeAnyMutation() {
        Harness first = new Harness(6, 2, 1);
        Harness second = new Harness(6, 2, 1);
        AtomicReference<CellRef<Integer>> child = new AtomicReference<>();
        var firstRoot =
                first.<Integer>start(
                        context -> {
                            child.set(
                                    startChild(
                                            context,
                                            childContext -> handler(message -> {}, () -> {}),
                                            "child",
                                            -1));
                            return handler(message -> {}, () -> {});
                        });
        first.drain();
        var secondRoot =
                second.<Integer>start(
                        context -> {
                            assertThrows(
                                    IllegalArgumentException.class,
                                    () -> context.stop(child.get()));
                            return handler(message -> {}, () -> {});
                        });
        second.drain();
        firstRoot.requestStop();
        secondRoot.requestStop();
        first.drain();
        second.drain();
        first.assertEmpty();
        second.assertEmpty();
    }

    @Test
    void oneShotCancellationRemovesTheNotificationAndCannotCancelTwice() {
        Harness harness = new Harness(4, 1, 1);
        var root =
                harness.<Integer>start(
                        context -> {
                            var scheduled = context.scheduleOnce(Duration.ZERO, 1);
                            assertTrue(scheduled.cancel());
                            assertFalse(scheduled.cancel());
                            return handler(
                                    message -> fail("Cancelled timer cannot deliver"), () -> {});
                        });
        harness.drain();
        assertEquals(1, root.snapshot().occupied());
        root.requestStop();
        harness.drain();
        harness.assertEmpty();
    }
}

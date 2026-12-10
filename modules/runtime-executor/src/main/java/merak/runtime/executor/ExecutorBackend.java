package merak.runtime.executor;

import merak.runtime.BackendId;
import merak.runtime.RuntimeConfiguration;
import merak.runtime.control.ControlCapacity;
import merak.runtime.control.ControlCells;
import merak.runtime.control.ControlPump;
import merak.runtime.spi.CellCapability;
import merak.runtime.spi.CellFactory;
import merak.runtime.spi.CellNotification;
import merak.runtime.spi.CellPlacement;
import merak.runtime.spi.CellSystem;
import merak.runtime.spi.RuntimeBackendDescriptor;
import merak.runtime.spi.RuntimeBackendProvider;
import merak.runtime.spi.ScheduledSignal;

import java.time.Duration;
import java.util.EnumSet;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/** 执行器只承载共享cell的串行时间片、初始化和真实停止，不实现第二份图或Agent状态机。 */
public final class ExecutorBackend implements RuntimeBackendProvider {
    private static final System.Logger LOGGER = System.getLogger(ExecutorBackend.class.getName());

    public ExecutorBackend() {}

    @Override
    public RuntimeBackendDescriptor descriptor() {
        return new RuntimeBackendDescriptor(
                BackendId.EXECUTOR, SPI_VERSION, 17, EnumSet.allOf(CellCapability.class));
    }

    @Override
    public <T> CellSystem<T> start(
            CellFactory<T> factory,
            String name,
            RuntimeConfiguration configuration,
            ControlCapacity controlCapacity) {
        Objects.requireNonNull(factory, "factory");
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(configuration, "configuration");
        Objects.requireNonNull(controlCapacity, "controlCapacity");
        if (controlCapacity.snapshot().capacity() != configuration.controlCellCapacity()) {
            throw new IllegalArgumentException(
                    "Control capacity differs from engine configuration");
        }
        return new BackendSystem<>(factory, name, configuration, controlCapacity);
    }

    private static final class BackendSystem<T> implements CellSystem<T> {
        private final ThreadPoolExecutor coordinators;
        private final ScheduledThreadPoolExecutor clock;
        private final CompletableFuture<Void> termination;
        private final ControlCells cells;
        private final ControlCells.Cell<T> root;
        private final int configuredThreads;

        private BackendSystem(
                CellFactory<T> factory,
                String name,
                RuntimeConfiguration configuration,
                ControlCapacity controlCapacity) {
            configuredThreads = configuration.coordinationThreads();
            var coordinatorStopped = new CompletableFuture<Void>();
            var clockStopped = new CompletableFuture<Void>();
            termination = CompletableFuture.allOf(coordinatorStopped, clockStopped);
            var number = new AtomicInteger();
            coordinators =
                    new ThreadPoolExecutor(
                            configuration.coordinationThreads(),
                            configuration.coordinationThreads(),
                            0,
                            TimeUnit.MILLISECONDS,
                            new ArrayBlockingQueue<>(configuration.controlCellCapacity()),
                            action -> {
                                var thread =
                                        new Thread(
                                                action,
                                                "merak-executor-"
                                                        + name
                                                        + "-"
                                                        + number.incrementAndGet());
                                thread.setDaemon(true);
                                return thread;
                            },
                            new ThreadPoolExecutor.AbortPolicy()) {
                        @Override
                        protected void terminated() {
                            coordinatorStopped.complete(null);
                        }
                    };
            clock =
                    new ScheduledThreadPoolExecutor(
                            1,
                            action -> {
                                var thread = new Thread(action, "merak-executor-clock-" + name);
                                thread.setDaemon(true);
                                return thread;
                            }) {
                        @Override
                        protected void terminated() {
                            clockStopped.complete(null);
                        }
                    };
            clock.setRemoveOnCancelPolicy(true);
            clock.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
            clock.setContinueExistingPeriodicTasksAfterShutdownPolicy(false);
            cells =
                    new ControlCells(
                            configuration,
                            controlCapacity,
                            () -> clock.execute(this::dispatchReady),
                            failure ->
                                    LOGGER.log(
                                            System.Logger.Level.ERROR,
                                            "Control cell failed",
                                            failure));
            try {
                root = cells.root(factory, "root", (cell, childName) -> new Carrier(cell, true));
            } catch (RuntimeException | Error failure) {
                coordinators.shutdownNow();
                clock.shutdownNow();
                throw failure;
            }
        }

        private void dispatchReady() {
            cells.dispatchReady();
        }

        @Override
        public CellNotification<T> reserve() {
            return root.reserve();
        }

        @Override
        public List<CellNotification<T>> reserve(int count) {
            return root.reserve(count);
        }

        @Override
        public <U> CellPlacement<U> prepareChild(T stoppedMessage) {
            return root.prepareChildForHost(stoppedMessage);
        }

        @Override
        public merak.api.BackendStatistics statistics() {
            return new merak.api.BackendStatistics(
                    BackendId.EXECUTOR,
                    configuredThreads,
                    coordinators.getPoolSize(),
                    clock.getPoolSize(),
                    0,
                    cells.materializedCellCount(),
                    cells.trafficStatistics(),
                    cells.dispatchSnapshot().inFlight(),
                    0,
                    termination.isDone());
        }

        @Override
        public void terminate() {
            root.requestStop();
        }

        @Override
        public CompletionStage<Void> termination() {
            return termination.minimalCompletionStage();
        }

        /** 一个cell最多登记一个初始化及一个已领取时间片；物理队列仍按全局cell额度有界。 */
        private final class Carrier implements ControlCells.Carrier, ControlCells.Owner {
            private final ControlCells.Cell<?> cell;
            private final boolean systemRoot;
            private boolean initializationPending;
            private boolean initialized;
            private boolean scheduled;
            private boolean stopping;
            private ControlPump.Dispatch pending;

            private Carrier(ControlCells.Cell<?> cell, boolean systemRoot) {
                this.cell = cell;
                this.systemRoot = systemRoot;
            }

            @Override
            public synchronized void initialize() {
                if (initialized || initializationPending || stopping) {
                    throw new IllegalStateException("Control carrier already initialized");
                }
                initializationPending = true;
                enqueue();
            }

            @Override
            public synchronized void dispatch(ControlPump.Dispatch dispatch) {
                Objects.requireNonNull(dispatch, "dispatch");
                if (pending != null || stopping) {
                    throw new IllegalStateException("Control carrier cannot accept another turn");
                }
                pending = dispatch;
                enqueue();
            }

            private void enqueue() {
                if (scheduled) {
                    return;
                }
                scheduled = true;
                try {
                    coordinators.execute(this::runOne);
                } catch (RejectedExecutionException failure) {
                    scheduled = false;
                    throw new IllegalStateException(
                            "Accepted control work lost its carrier capacity", failure);
                }
            }

            private void runOne() {
                boolean initialize;
                ControlPump.Dispatch dispatch;
                synchronized (this) {
                    initialize = initializationPending;
                    if (initialize) {
                        initializationPending = false;
                        dispatch = null;
                    } else {
                        dispatch = pending;
                        pending = null;
                    }
                }
                try {
                    if (initialize) {
                        cell.initialize(this);
                    } else if (dispatch != null) {
                        cell.run(dispatch);
                    } else {
                        throw new IllegalStateException("Control carrier has no accepted work");
                    }
                } catch (Throwable failure) {
                    LOGGER.log(System.Logger.Level.ERROR, "Control carrier failed", failure);
                    cell.requestStop();
                } finally {
                    boolean stop;
                    synchronized (this) {
                        if (initialize) {
                            initialized = true;
                        }
                        scheduled = false;
                        stop = !initialize && cell.readyToStop() && pending == null;
                        if (stop) {
                            stopping = true;
                        } else if (initializationPending || pending != null) {
                            enqueue();
                        }
                    }
                    if (stop) {
                        try {
                            cell.stopped();
                        } finally {
                            if (systemRoot) {
                                coordinators.shutdown();
                                clock.shutdown();
                            }
                        }
                    }
                }
            }

            @Override
            public ControlCells.Carrier launch(ControlCells.Cell<?> child, String name) {
                cell.assertOwner();
                return new Carrier(child, false);
            }

            @Override
            public ScheduledSignal schedule(Duration delay, Runnable elapsed) {
                cell.assertOwner();
                var future = clock.schedule(elapsed, delay.toNanos(), TimeUnit.NANOSECONDS);
                return () -> future.cancel(false);
            }
        }
    }
}

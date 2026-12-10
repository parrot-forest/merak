package merak.runtime.akka;

import akka.actor.typed.ActorRef;
import akka.actor.typed.ActorSystem;
import akka.actor.typed.Behavior;
import akka.actor.typed.PostStop;
import akka.actor.typed.javadsl.AbstractBehavior;
import akka.actor.typed.javadsl.ActorContext;
import akka.actor.typed.javadsl.Behaviors;
import akka.actor.typed.javadsl.Receive;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import merak.runtime.BackendId;
import merak.runtime.RuntimeConfiguration;
import merak.runtime.control.ControlCells;
import merak.runtime.control.ControlCapacity;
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
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/** Akka只承载共享cell的唤醒、有限在途时间片与真实停止，不另存业务消息。 */
public final class AkkaBackend implements RuntimeBackendProvider {
    private enum SystemSignal {
        WAKE,
        ROOT_STOPPED
    }

    private enum Initialize {
        INSTANCE
    }

    public AkkaBackend() {}

    @Override
    public RuntimeBackendDescriptor descriptor() {
        return new RuntimeBackendDescriptor(
                BackendId.AKKA, SPI_VERSION, 17, EnumSet.allOf(CellCapability.class));
    }

    @Override
    public <T> CellSystem<T> start(
            CellFactory<T> factory,
            String name,
            RuntimeConfiguration configuration,
            ControlCapacity controlCapacity) {
        Objects.requireNonNull(factory, "factory");
        Objects.requireNonNull(configuration, "configuration");
        Objects.requireNonNull(controlCapacity, "controlCapacity");
        if (controlCapacity.snapshot().capacity() != configuration.controlCellCapacity()) {
            throw new IllegalArgumentException(
                    "Control capacity differs from engine configuration");
        }
        Config dispatcher =
                ConfigFactory.parseString(
                        "akka.actor.default-dispatcher { executor = thread-pool-executor, "
                                + "thread-pool-executor.fixed-pool-size = "
                                + configuration.coordinationThreads()
                                + ", throughput = 1 }");
        CompletableFuture<ControlCells.Cell<T>> registered = new CompletableFuture<>();
        var registry = new java.util.concurrent.atomic.AtomicReference<ControlCells>();
        ActorSystem<SystemSignal> system =
                ActorSystem.create(
                        Behaviors.setup(
                                context -> {
                                    try {
                                        var signals = context.getSelf();
                                        var logger = context.getLog();
                                        ControlCells cells =
                                                new ControlCells(
                                                        configuration,
                                                        controlCapacity,
                                                        () -> signals.tell(SystemSignal.WAKE),
                                                        failure ->
                                                                logger.error(
                                                                        "Control cell failed",
                                                                        failure));
                                        registry.set(cells);
                                        var root =
                                                cells.root(
                                                        factory,
                                                        "root",
                                                        (cell, childName) -> {
                                                            NativeCarrier carrier =
                                                                    launch(
                                                                            context, cell,
                                                                            childName);
                                                            context.watchWith(
                                                                    carrier.actor(),
                                                                    SystemSignal.ROOT_STOPPED);
                                                            return carrier;
                                                        });
                                        registered.complete(root);
                                        return Behaviors.receive(SystemSignal.class)
                                                .onMessageEquals(
                                                        SystemSignal.WAKE,
                                                        () -> {
                                                            cells.dispatchReady();
                                                            return Behaviors.same();
                                                        })
                                                .onMessageEquals(
                                                        SystemSignal.ROOT_STOPPED,
                                                        Behaviors::stopped)
                                                .build();
                                    } catch (RuntimeException | Error failure) {
                                        registered.completeExceptionally(failure);
                                        return Behaviors.stopped();
                                    }
                                }),
                        name,
                        dispatcher
                                .withFallback(
                                        ConfigFactory.parseString(
                                                """
                        akka.loglevel = "WARNING"
                        akka.jvm-exit-on-fatal-error = off
                        """))
                                .withFallback(ConfigFactory.defaultReference()));
        ControlCells.Cell<T> root;
        try {
            root = registered.join();
        } catch (RuntimeException | Error failure) {
            system.terminate();
            throw failure;
        }
        return new CellSystem<>() {
            @Override
            public CellNotification<T> reserve() {
                return root.reserve();
            }

            @Override
            public java.util.List<CellNotification<T>> reserve(int count) {
                return root.reserve(count);
            }

            @Override
            public <U> CellPlacement<U> prepareChild(T stoppedMessage) {
                return root.prepareChildForHost(stoppedMessage);
            }

            @Override
            public merak.api.BackendStatistics statistics() {
                var cells = registry.get();
                var threads = threadCounts(system.name());
                int materialized = cells.materializedCellCount();
                boolean terminated = system.getWhenTerminated().toCompletableFuture().isDone();
                return new merak.api.BackendStatistics(
                        BackendId.AKKA,
                        configuration.coordinationThreads(),
                        threads[0],
                        threads[1],
                        threads[2],
                        materialized,
                        cells.trafficStatistics(),
                        cells.dispatchSnapshot().inFlight(),
                        materialized + (terminated ? 0 : 1),
                        terminated);
            }

            @Override
            public void terminate() {
                root.requestStop();
            }

            @Override
            public CompletionStage<Void> termination() {
                return system.getWhenTerminated().thenApply(done -> null);
            }
        };
    }

    /** 只读取线程名和存活元数据，不抓取线程栈；只计本ActorSystem的线程。 */
    private static int[] threadCounts(String systemName) {
        var threads = java.lang.management.ManagementFactory.getThreadMXBean();
        int[] result = new int[3];
        for (var thread : threads.getThreadInfo(threads.getAllThreadIds())) {
            if (thread == null || !thread.getThreadName().startsWith(systemName + "-")) continue;
            String name = thread.getThreadName();
            if (name.startsWith(systemName + "-akka.actor.default-dispatcher-")) result[0]++;
            else if (name.startsWith(systemName + "-scheduler-")) result[1]++;
            else result[2]++;
        }
        return result;
    }

    private record NativeCarrier(ActorRef<Object> actor) implements ControlCells.Carrier {
        @Override
        public void initialize() {
            actor.tell(Initialize.INSTANCE);
        }

        @Override
        public void dispatch(ControlPump.Dispatch dispatch) {
            actor.tell(dispatch);
        }
    }

    private static NativeCarrier launch(
            ActorContext<?> parent, ControlCells.Cell<?> cell, String name) {
        return new NativeCarrier(
                parent.spawn(Behaviors.setup(context -> new Adapter(context, cell)), name));
    }

    private static final class Adapter extends AbstractBehavior<Object>
            implements ControlCells.Owner {
        private final ControlCells.Cell<?> cell;

        private Adapter(ActorContext<Object> context, ControlCells.Cell<?> cell) {
            super(context);
            this.cell = cell;
        }

        @Override
        public Receive<Object> createReceive() {
            return newReceiveBuilder()
                    .onMessageEquals(
                            Initialize.INSTANCE,
                            () -> {
                                cell.initialize(this);
                                return this;
                            })
                    .onMessage(
                            ControlPump.Dispatch.class,
                            dispatch -> {
                                cell.run(dispatch);
                                return cell.readyToStop() ? Behaviors.stopped() : this;
                            })
                    .onSignal(
                            PostStop.class,
                            signal -> {
                                cell.stopped();
                                return this;
                            })
                    .build();
        }

        @Override
        public ControlCells.Carrier launch(ControlCells.Cell<?> child, String name) {
            return AkkaBackend.launch(getContext(), child, name);
        }

        @Override
        public ScheduledSignal schedule(Duration delay, Runnable elapsed) {
            var scheduled =
                    getContext()
                            .getSystem()
                            .scheduler()
                            .scheduleOnce(delay, elapsed, getContext().getExecutionContext());
            return scheduled::cancel;
        }
    }
}

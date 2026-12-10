package merak.runtime.control;

import merak.runtime.RuntimeConfiguration;
import merak.runtime.spi.CellContext;
import merak.runtime.spi.CellDeferred;
import merak.runtime.spi.CellFactory;
import merak.runtime.spi.CellHandler;
import merak.runtime.spi.CellNotification;
import merak.runtime.spi.CellPlacement;
import merak.runtime.spi.CellRef;
import merak.runtime.spi.CellTimers;
import merak.runtime.spi.ScheduledSignal;

import java.time.Duration;
import java.util.LinkedHashSet;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/** 共享逻辑cell、树生命周期及可靠控制承载；后端只提供唤醒、串行载体和时钟。 */
public final class ControlCells {
    /** 创建必须不执行factory；initialize只能异步唤醒刚创建的载体。 */
    @FunctionalInterface
    public interface Launcher {
        Carrier launch(Cell<?> cell, String name);
    }

    public interface Carrier {
        void initialize();

        /** 已准入时间片不得拒绝、内联执行或丢弃。 */
        void dispatch(ControlPump.Dispatch dispatch);
    }

    /** 仅在对应载体owner内使用；不在业务发送者线程运行factory或处理器。 */
    public interface Owner extends Launcher, ControlTimers.Carrier {}

    private enum Phase {
        NEW,
        ACTIVE,
        STOPPING,
        STOPPED
    }

    private record Envelope<T>(T message, Cell<?> stoppedChild, boolean stop) {}

    private final RuntimeConfiguration configuration;
    private final ControlCapacity capacity;
    private final Consumer<Throwable> failures;
    private final ConcurrentHashMap<ControlScheduler.Inbox<?>, Cell<?>> cells =
            new ConcurrentHashMap<>();
    private final ControlPump pump;

    public ControlCells(
            RuntimeConfiguration configuration,
            ControlCapacity capacity,
            Runnable wake,
            Consumer<Throwable> failures) {
        this.configuration = Objects.requireNonNull(configuration, "configuration");
        this.capacity = Objects.requireNonNull(capacity, "capacity");
        if (capacity.snapshot().capacity() != configuration.controlCellCapacity()) {
            throw new IllegalArgumentException(
                    "Control capacity differs from engine configuration");
        }
        this.failures = Objects.requireNonNull(failures, "failures");
        pump =
                new ControlPump(
                        configuration.controlCellCapacity(),
                        configuration.eventsPerTurn(),
                        configuration.coordinationThreads(),
                        wake,
                        this::dispatch);
    }

    public <T> Cell<T> root(CellFactory<T> factory, String name, Launcher launcher) {
        Cell<T> cell = new Cell<>(Objects.requireNonNull(factory, "factory"), null, ignored -> {});
        try {
            attach(cell, name, launcher);
            return cell;
        } catch (RuntimeException | Error failure) {
            cell.rejectCreation();
            throw failure;
        }
    }

    private void attach(Cell<?> cell, String name, Launcher launcher) {
        cell.carrier = Objects.requireNonNull(launcher.launch(cell, name), "carrier");
        cells.put(cell.address.inbox(), cell);
        cell.carrier.initialize();
        cell.address.unpark();
    }

    public void dispatchReady() {
        pump.dispatchReady();
    }

    public ControlScheduler.Snapshot snapshot() {
        return pump.scheduler().snapshot();
    }

    public ControlPump.Snapshot dispatchSnapshot() {
        return pump.snapshot();
    }

    public int materializedCellCount() {
        return cells.size();
    }

    /** 只观察账本，不领取消息或时间片，也不在发送者线程执行处理器。 */
    public merak.api.ControlTrafficStatistics trafficStatistics() {
        long messageCapacity = 0;
        long reservedMessages = 0;
        long queuedMessages = 0;
        long processingMessages = 0;
        for (var cell : cells.values()) {
            var mailbox = cell.snapshot();
            messageCapacity += mailbox.capacity();
            reservedMessages += mailbox.reserved();
            queuedMessages += mailbox.queued();
            processingMessages += mailbox.processing();
        }
        var wakeups = snapshot();
        return new merak.api.ControlTrafficStatistics(
                messageCapacity,
                reservedMessages,
                queuedMessages,
                processingMessages,
                wakeups.reserved(),
                wakeups.queued(),
                wakeups.running());
    }

    private void dispatch(ControlPump.Dispatch dispatch) {
        Cell<?> cell = cells.get(dispatch.inbox());
        if (cell == null) {
            throw new IllegalStateException("Accepted control dispatch has no carrier");
        }
        cell.carrier.dispatch(dispatch);
    }

    private void report(Throwable failure) {
        try {
            failures.accept(failure);
        } catch (Throwable rejected) {
            // 诊断失败不得破坏生命周期结算。后端应提供不会抛出的诊断接收器。
            if (rejected != failure) {
                failure.addSuppressed(rejected);
            }
        }
    }

    /** root、self和父持有同一逻辑地址；停止信用属于本邮箱，不能绕过容量账本。 */
    public final class Cell<T> implements CellRef<T>, CellContext<T> {
        private CellFactory<T> factory;
        private final Cell<?> parent;
        private final Consumer<Cell<?>> notifyParent;
        private final ControlAddress<Envelope<T>> address;
        private final ControlCapacity.Lease capacityLease;
        private final ControlAddress<Envelope<T>>.Notification stopNotification;
        private final AtomicBoolean stopRequested = new AtomicBoolean();
        private final Set<Cell<?>> children = new LinkedHashSet<>();
        private final Object admissionLock = new Object();
        private final Set<Placement<?>> placements = new LinkedHashSet<>();
        private boolean admissionClosed;
        private final AtomicReference<Thread> ownerThread = new AtomicReference<>();
        private Carrier carrier;
        private Owner owner;
        private ControlTimers<Envelope<T>> timers;
        private CellHandler<T> handler;
        private Phase phase = Phase.NEW;

        private Cell(CellFactory<T> factory, Cell<?> parent, Consumer<Cell<?>> notifyParent) {
            this.factory = factory;
            this.parent = parent;
            this.notifyParent = notifyParent;
            capacityLease = capacity.acquire();
            try {
                address =
                        new ControlAddress<>(
                                ControlCells.this,
                                pump,
                                configuration.mailboxCapacity(),
                                this::receive);
                // 整个生命期持有一个停止通知信用，满载时仍可关闭，无无界旁路。
                address.park();
                stopNotification = address.reserve();
            } catch (RuntimeException | Error failure) {
                capacityLease.close();
                throw failure;
            }
        }

        public ControlMailbox.Snapshot snapshot() {
            return address.snapshot();
        }

        public void initialize(Owner selectedOwner) {
            enter();
            try {
                if (phase != Phase.NEW) {
                    throw new IllegalStateException("Cell has already initialized");
                }
                owner = Objects.requireNonNull(selectedOwner, "owner");
                timers = new ControlTimers<>(address, owner, this::assertOwner);
                phase = Phase.ACTIVE;
                try {
                    handler = Objects.requireNonNull(factory.create(this), "cellHandler");
                } catch (Throwable failure) {
                    report(failure);
                    beginStop();
                }
            } finally {
                leave();
            }
        }

        /** 只能由载体在自己的owner轮次执行；每个Dispatch必定执行一次。 */
        public void run(ControlPump.Dispatch dispatch) throws Exception {
            enter();
            try {
                dispatch.run();
            } finally {
                leave();
            }
        }

        /** 当前时间片结束后，载体才可物理停止。 */
        public boolean readyToStop() {
            return phase == Phase.STOPPING && children.isEmpty();
        }

        /** 原生载体真实PostStop；子停止通知只能在本地清理完成之后发布。 */
        public void stopped() {
            enter();
            try {
                if (phase == Phase.STOPPED) {
                    return;
                }
                phase = Phase.STOPPED;
                address.seal();
                try {
                    if (handler != null) {
                        handler.onStop();
                    }
                } catch (Throwable failure) {
                    report(failure);
                } finally {
                    try {
                        if (timers != null) {
                            timers.close();
                        }
                    } catch (Throwable failure) {
                        report(failure);
                    } finally {
                        try {
                            address.retirePending();
                        } finally {
                            cells.remove(address.inbox(), this);
                            try {
                                capacityLease.close();
                            } finally {
                                notifyParent.accept(this);
                            }
                        }
                    }
                }
            } finally {
                leave();
            }
        }

        public void requestStop() {
            if (stopRequested.compareAndSet(false, true)) {
                java.util.List<Placement<?>> pending;
                synchronized (admissionLock) {
                    admissionClosed = true;
                    address.seal();
                    pending = java.util.List.copyOf(placements);
                }
                pending.forEach(Placement::close);
                stopNotification.publish(new Envelope<>(null, null, true));
            }
        }

        private void beginStop() {
            if (phase == Phase.STOPPED || phase == Phase.STOPPING) {
                return;
            }
            phase = Phase.STOPPING;
            requestStop();
            children.forEach(Cell::requestStop);
        }

        private void receive(Envelope<T> envelope) {
            assertOwner();
            try {
                if (envelope.stoppedChild() != null) {
                    if (!children.remove(envelope.stoppedChild())) {
                        throw new IllegalStateException("Unknown stopped child");
                    }
                    if (phase == Phase.ACTIVE) {
                        receiveMessage(envelope.message());
                    }
                } else if (envelope.stop()) {
                    beginStop();
                } else if (phase == Phase.ACTIVE) {
                    receiveMessage(envelope.message());
                }
            } finally {
                if (readyToStop()) {
                    address.park();
                }
            }
        }

        private void receiveMessage(T message) {
            try {
                handler.onMessage(message);
            } catch (Throwable failure) {
                report(failure);
                beginStop();
            }
        }

        @Override
        public CellNotification<T> reserve() {
            return wrap(address.reserve());
        }

        @Override
        public java.util.List<CellNotification<T>> reserve(int count) {
            return address.reserve(count).stream().map(this::wrap).toList();
        }

        private CellNotification<T> wrap(ControlAddress<Envelope<T>>.Notification notification) {
            return new Notification(notification);
        }

        private final class Notification implements CellNotification<T> {
            private final ControlAddress<Envelope<T>>.Notification notification;

            private Notification(ControlAddress<Envelope<T>>.Notification notification) {
                this.notification = notification;
            }

            private Cell<T> cell() {
                return Cell.this;
            }

            @Override
            public boolean publish(T message) {
                return notification.publish(
                        new Envelope<>(Objects.requireNonNull(message, "message"), null, false));
            }

            @Override
            public boolean cancel() {
                return notification.cancel();
            }

            @Override
            public void close() {
                notification.close();
            }
        }

        @Override
        public void assertOwner() {
            if (Thread.currentThread() != ownerThread.get()) {
                throw new IllegalStateException("Cell control accessed outside its owner turn");
            }
        }

        private void enter() {
            if (!ownerThread.compareAndSet(null, Thread.currentThread())) {
                throw new IllegalStateException("Concurrent or reentrant cell owner");
            }
        }

        private void leave() {
            ownerThread.set(null);
        }

        @Override
        public CellRef<T> self() {
            return this;
        }

        @Override
        public CellDeferred<T> defer(T message) {
            assertOwner();
            var delayed =
                    address.deferCurrent(
                            new Envelope<>(
                                    Objects.requireNonNull(message, "message"), null, false));
            return new CellDeferred<>() {
                @Override
                public T message() {
                    assertOwner();
                    return delayed.message().message();
                }

                @Override
                public boolean requeue(T continuation) {
                    assertOwner();
                    return delayed.requeue(
                            new Envelope<>(
                                    Objects.requireNonNull(continuation, "message"), null, false));
                }

                @Override
                public void close() {
                    assertOwner();
                    delayed.close();
                }
            };
        }

        @Override
        public <U> CellPlacement<U> prepareChild(T stoppedMessage) {
            assertOwner();
            if (phase != Phase.ACTIVE) {
                throw new IllegalStateException("Cell is not active");
            }
            return prepare(stoppedMessage);
        }

        /** 只供根CellSystem的宿主入口，不执行owner业务状态转换。 */
        public <U> CellPlacement<U> prepareChildForHost(T stoppedMessage) {
            if (parent != null) {
                throw new IllegalStateException("Only a root cell accepts host placements");
            }
            return prepare(stoppedMessage);
        }

        private <U> CellPlacement<U> prepare(T stoppedMessage) {
            Objects.requireNonNull(stoppedMessage, "stoppedMessage");
            synchronized (admissionLock) {
                if (admissionClosed || stopRequested.get()) {
                    throw new java.util.concurrent.RejectedExecutionException(
                            "Cell admission is closed");
                }
                var death = address.reserve();
                Cell<U> child;
                try {
                    child =
                            new Cell<>(
                                    null,
                                    this,
                                    selected ->
                                            death.publish(
                                                    new Envelope<>(
                                                            stoppedMessage, selected, false)));
                } catch (RuntimeException | Error failure) {
                    death.close();
                    throw failure;
                }
                var placement = new Placement<>(child, death);
                placements.add(placement);
                return placement;
            }
        }

        private final class Placement<U> implements CellPlacement<U> {
            private final Cell<U> child;
            private final ControlAddress<Envelope<T>>.Notification death;
            private boolean started;
            private boolean closed;

            private Placement(Cell<U> child, ControlAddress<Envelope<T>>.Notification death) {
                this.child = child;
                this.death = death;
            }

            @Override
            public CellRef<U> reference() {
                return child;
            }

            @Override
            public CellRef<U> start(CellFactory<U> childFactory, String name) {
                assertOwner();
                Objects.requireNonNull(childFactory, "factory");
                Objects.requireNonNull(name, "name");
                synchronized (admissionLock) {
                    if (closed || started || admissionClosed || phase != Phase.ACTIVE) {
                        throw new IllegalStateException("Cell placement cannot start");
                    }
                    started = true;
                    placements.remove(this);
                    children.add(child);
                    child.factory = childFactory;
                }
                try {
                    attach(child, name, owner);
                } catch (RuntimeException | Error failure) {
                    children.remove(child);
                    child.rejectCreation();
                    death.close();
                    throw failure;
                }
                return child;
            }

            @Override
            public void close() {
                synchronized (admissionLock) {
                    if (closed || started) return;
                    closed = true;
                    placements.remove(this);
                }
                child.rejectCreation();
                death.close();
            }
        }

        private void rejectCreation() {
            try {
                address.retirePending();
            } finally {
                cells.remove(address.inbox(), this);
                capacityLease.close();
            }
        }

        @Override
        public void stop(CellRef<?> reference) {
            assertOwner();
            if (!(reference instanceof ControlCells.Cell<?> child)
                    || child.parent != this
                    || !children.contains(child)) {
                throw new IllegalArgumentException("Cell is not a live child of this owner");
            }
            child.requestStop();
        }

        @Override
        public ScheduledSignal scheduleOnce(Duration delay, T message) {
            assertOwner();
            Object key = new Object();
            timers.start(
                    key,
                    new Envelope<>(Objects.requireNonNull(message, "message"), null, false),
                    delay);
            return () -> {
                assertOwner();
                return timers.cancel(key);
            };
        }

        @Override
        public CellTimers<T> timers() {
            return new CellTimers<>() {
                @Override
                public void startSingleTimer(Object key, T message, Duration delay) {
                    assertOwner();
                    timers.start(
                            key,
                            new Envelope<>(Objects.requireNonNull(message, "message"), null, false),
                            delay);
                }

                @Override
                @SuppressWarnings("unchecked")
                public void startReserved(
                        Object key, T message, Duration delay, CellNotification<T> notification) {
                    assertOwner();
                    if (!(notification instanceof ControlCells.Cell<?>.Notification reserved)
                            || reserved.cell() != Cell.this)
                        throw new IllegalArgumentException(
                                "Timer notification belongs to another cell");
                    Notification accepted = (Notification) notification;
                    try {
                        timers.start(
                                key,
                                new Envelope<>(
                                        Objects.requireNonNull(message, "message"), null, false),
                                delay,
                                accepted.notification);
                    } catch (RuntimeException | Error failure) {
                        accepted.close();
                        throw failure;
                    }
                }

                @Override
                public void cancel(Object key) {
                    timers.cancel(key);
                }

                @Override
                public void cancelAll() {
                    timers.cancelAll();
                }
            };
        }
    }
}

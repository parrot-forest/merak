package merak.runtime.control;

import java.util.Objects;

/**
 * 有限在途时间片的共享派发泵，不创建线程或持有第二份业务队列。
 *
 * <p>承载方收到唯一唤醒后调用dispatchReady，将返回的Dispatch投递到对应cell。时间片保持全局FIFO领取；
 * 每个cell的单owner和队尾让出由ControlScheduler负责。唤醒仅登记后台调度，不能在发送者线程内联调用dispatchReady。
 */
public final class ControlPump {
    @FunctionalInterface
    public interface Carrier {
        /** 交给仍存活的后端；不得内联执行、拒绝或丢弃已准入时间片。 */
        void dispatch(Dispatch dispatch);
    }

    public record Snapshot(int parallelism, int inFlight, boolean wakePending) {}

    private final int parallelism;
    private final Runnable wake;
    private final Carrier carrier;
    private final ControlScheduler scheduler;
    private int inFlight;
    private boolean wakePending;
    private boolean dispatching;

    public ControlPump(
            int capacity, int eventsPerTurn, int parallelism, Runnable wake, Carrier carrier) {
        if (parallelism < 1) {
            throw new IllegalArgumentException("Control parallelism must be positive");
        }
        this.parallelism = parallelism;
        this.wake = Objects.requireNonNull(wake, "wake");
        this.carrier = Objects.requireNonNull(carrier, "carrier");
        scheduler = new ControlScheduler(capacity, eventsPerTurn, this::signalReady);
    }

    public ControlScheduler scheduler() {
        return scheduler;
    }

    public synchronized Snapshot snapshot() {
        return new Snapshot(parallelism, inFlight, wakePending);
    }

    private void signalReady() {
        boolean signal;
        synchronized (this) {
            signal = !wakePending && inFlight < parallelism;
            if (signal) {
                wakePending = true;
            }
        }
        if (signal) {
            wake.run();
        }
    }

    /** 只由承载方的串行泵处理器调用；不运行cell业务回调。 */
    public void dispatchReady() {
        synchronized (this) {
            if (dispatching) {
                throw new IllegalStateException("Control pump is already dispatching");
            }
            dispatching = true;
            wakePending = false;
        }
        try {
            while (true) {
                synchronized (this) {
                    if (inFlight == parallelism) {
                        return;
                    }
                    inFlight++;
                }
                var turn = scheduler.poll();
                if (turn == null) {
                    synchronized (this) {
                        inFlight--;
                    }
                    return;
                }
                carrier.dispatch(new Dispatch(turn));
            }
        } finally {
            synchronized (this) {
                dispatching = false;
            }
            signalIfReady();
        }
    }

    private void signalIfReady() {
        // 不在持有pump锁时读取scheduler，避免与发布时的scheduler→pump顺序相反。
        if (scheduler.snapshot().queued() > 0) {
            signalReady();
        }
    }

    public final class Dispatch {
        private final ControlScheduler.Turn<?> turn;
        private boolean started;

        private Dispatch(ControlScheduler.Turn<?> turn) {
            this.turn = turn;
        }

        public ControlScheduler.Inbox<?> inbox() {
            return turn.inbox();
        }

        /** 对应cell的owner执行一次；处理异常仍释放派发份额并唤醒其它已接受工作。 */
        public void run() throws Exception {
            synchronized (this) {
                if (started) {
                    throw new IllegalStateException("Control dispatch has already been consumed");
                }
                started = true;
            }
            try {
                turn.run();
            } finally {
                synchronized (ControlPump.this) {
                    inFlight--;
                }
                signalIfReady();
            }
        }
    }
}

package merak.runtime.control;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.RejectedExecutionException;

/**
 * 后端共享的有界唤醒账本与串行时间片。
 *
 * <p>一个非空邮箱持有一个唤醒额度，覆盖尚未发布、排队和执行中的通知。首次预留同时取得邮箱和唤醒额度，
 * 任一额度不足都在业务效果前拒绝；已接受的发布及时间片让出不再竞争额度。空闲邮箱不占额度，也不保留在全局登记表。
 *
 * <p>本组件不创建线程。承载方在协调线程上领取并执行Turn，不得在业务提交线程上内联执行。所有计数转换共用一把锁，
 * 消息处理在锁外执行；一个邮箱同时只有一个Turn，其处理结束后才可交给下一owner。
 */
public final class ControlScheduler {
    @FunctionalInterface
    public interface MessageHandler<T> {
        void onMessage(T message) throws Exception;
    }

    private enum Phase {
        IDLE,
        RESERVED,
        QUEUED,
        RUNNING
    }

    /** reserved包含尚无可处理消息但已承担通知义务的邮箱，running包含整个已领取时间片。 */
    public record Snapshot(int capacity, int reserved, int queued, int running, boolean sealed) {
        public int occupied() {
            return reserved + queued + running;
        }

        public boolean drained() {
            return sealed && occupied() == 0;
        }
    }

    private final int capacity;
    private final int eventsPerTurn;
    private final Runnable readySignal;
    private final ArrayDeque<Inbox<?>> ready = new ArrayDeque<>();
    private int occupied;
    private int running;
    private boolean sealed;

    public ControlScheduler(int capacity, int eventsPerTurn) {
        this(capacity, eventsPerTurn, () -> {});
    }

    /** readySignal只登记承载方唤醒，不得内联执行时间片、业务处理或阻塞等待。 */
    public ControlScheduler(int capacity, int eventsPerTurn, Runnable readySignal) {
        if (capacity < 1 || eventsPerTurn < 1) {
            throw new IllegalArgumentException("Control scheduling limits must be positive");
        }
        this.capacity = capacity;
        this.eventsPerTurn = eventsPerTurn;
        this.readySignal = Objects.requireNonNull(readySignal, "readySignal");
    }

    /** 只创建逻辑地址；第一次消息预留时才取得全局唤醒额度。 */
    public <T> Inbox<T> inbox(int mailboxCapacity, MessageHandler<T> handler) {
        return new Inbox<>(mailboxCapacity, Objects.requireNonNull(handler, "handler"));
    }

    /** 非阻塞领取；空队列返回null。领取后承载方必须执行返回的时间片。 */
    public synchronized Turn<?> poll() {
        Inbox<?> inbox = ready.peekFirst();
        if (inbox == null) {
            return null;
        }
        return claim(inbox);
    }

    /** 协调worker使用；等待期间不占owner。封闭且全部通知排空后返回null。 */
    public synchronized Turn<?> take() throws InterruptedException {
        while (ready.isEmpty() && !(sealed && occupied == 0)) {
            wait();
        }
        return poll();
    }

    private <T> Turn<T> claim(Inbox<T> inbox) {
        Turn<T> turn = new Turn<>(inbox);
        ready.removeFirst();
        inbox.phase = Phase.RUNNING;
        inbox.turn = turn;
        running++;
        return turn;
    }

    /** 关闭新准入，保留已预留通知的发布、唤醒、处理及归还路径。 */
    public synchronized void seal() {
        sealed = true;
        notifyAll();
    }

    public synchronized Snapshot snapshot() {
        return new Snapshot(
                capacity, occupied - ready.size() - running, ready.size(), running, sealed);
    }

    /** 一个逻辑cell使用一个Inbox，所有地址引用共享它；不向调用方暴露底层邮箱的绕过入口。 */
    public final class Inbox<T> {
        private final ControlMailbox<T> mailbox;
        private final MessageHandler<T> handler;
        private Phase phase = Phase.IDLE;
        private Turn<T> turn;
        private boolean parked;
        private ControlMailbox<T>.Delivery currentDelivery;

        private Inbox(int mailboxCapacity, MessageHandler<T> handler) {
            mailbox = new ControlMailbox<>(mailboxCapacity);
            this.handler = handler;
        }

        public Reservation reserve() {
            synchronized (ControlScheduler.this) {
                requireAdmission();
                Reservation reservation = new Reservation(mailbox.reserve());
                activate();
                return reservation;
            }
        }

        /** 首次预留的两个额度在同一锁内准入，批量失败不占用其中任何一个。 */
        public List<Reservation> reserve(int count) {
            synchronized (ControlScheduler.this) {
                requireAdmission();
                List<Reservation> result = new ArrayList<>();
                for (var reservation : mailbox.reserve(count)) {
                    result.add(new Reservation(reservation));
                }
                activate();
                return List.copyOf(result);
            }
        }

        private void requireAdmission() {
            if (sealed || (phase == Phase.IDLE && occupied == capacity)) {
                throw new RejectedExecutionException("Control ready capacity unavailable");
            }
        }

        private void activate() {
            if (phase == Phase.IDLE) {
                occupied++;
                phase = Phase.RESERVED;
            }
        }

        public void seal() {
            synchronized (ControlScheduler.this) {
                mailbox.seal();
            }
        }

        /** 不退休通知或提前归还额度，只阻止下一次载体领取。 */
        public void park() {
            synchronized (ControlScheduler.this) {
                parked = true;
                if (phase == Phase.QUEUED) {
                    ready.remove(this);
                    phase = Phase.RESERVED;
                }
            }
        }

        /** 载体已经登记并收到初始化后，才允许领取预创建地址中接受的消息。 */
        public void unpark() {
            synchronized (ControlScheduler.this) {
                parked = false;
                if (phase == Phase.RESERVED && mailbox.snapshot().queued() > 0) {
                    enqueue();
                }
            }
        }

        /** 真实cell停止清理后的通知退休；在途Turn仍须由承载方执行结束以归还owner。 */
        public int retirePending() {
            synchronized (ControlScheduler.this) {
                int retired = mailbox.retirePending();
                settlePending();
                return retired;
            }
        }

        public ControlMailbox.Snapshot snapshot() {
            synchronized (ControlScheduler.this) {
                return mailbox.snapshot();
            }
        }

        /** 由已验证的cell owner调用；不能为初始化或重复转移伪造处理帧。 */
        public Deferred deferCurrent(T replacement) {
            synchronized (ControlScheduler.this) {
                if (currentDelivery == null) {
                    throw new IllegalStateException("No current control delivery");
                }
                return new Deferred(currentDelivery.defer(replacement));
            }
        }

        public final class Deferred implements AutoCloseable {
            private final ControlMailbox<T>.Deferred message;

            private Deferred(ControlMailbox<T>.Deferred message) {
                this.message = message;
            }

            public T message() {
                synchronized (ControlScheduler.this) {
                    return message.message();
                }
            }

            public boolean requeue(T replacement) {
                synchronized (ControlScheduler.this) {
                    if (!message.requeue(replacement)) return false;
                    if (phase == Phase.RESERVED && !parked) enqueue();
                    return true;
                }
            }

            @Override
            public void close() {
                synchronized (ControlScheduler.this) {
                    message.close();
                    settlePending();
                }
            }
        }

        private void enqueue() {
            ready.addLast(this);
            phase = Phase.QUEUED;
            ControlScheduler.this.notifyAll();
            readySignal.run();
        }

        private void settlePending() {
            if (phase == Phase.IDLE || phase == Phase.RUNNING) {
                return;
            }
            var messages = mailbox.snapshot();
            if (messages.queued() == 0) {
                if (phase == Phase.QUEUED) {
                    ready.remove(this);
                }
                phase = Phase.RESERVED;
                if (messages.occupied() == 0) {
                    occupied--;
                    phase = Phase.IDLE;
                    ControlScheduler.this.notifyAll();
                }
            }
        }

        /** 业务开始前取得的单次通知；取消不能解除已产生效果的结算义务。 */
        public final class Reservation implements AutoCloseable {
            private final ControlMailbox<T>.Reservation notification;

            private Reservation(ControlMailbox<T>.Reservation notification) {
                this.notification = notification;
            }

            public boolean publish(T message) {
                synchronized (ControlScheduler.this) {
                    if (!notification.publish(message)) {
                        return false;
                    }
                    if (phase == Phase.RESERVED && !parked) {
                        enqueue();
                    }
                    return true;
                }
            }

            public boolean cancel() {
                synchronized (ControlScheduler.this) {
                    if (!notification.cancel()) {
                        return false;
                    }
                    settlePending();
                    return true;
                }
            }

            /** 自动关闭只回滚未发布预留，不撤回已经接受的消息或唤醒义务。 */
            @Override
            public void close() {
                synchronized (ControlScheduler.this) {
                    notification.close();
                    settlePending();
                }
            }
        }
    }

    /** 一次领取只能执行一次；最后一条消息结束前，取消或队列变空均不提前交出owner。 */
    public final class Turn<T> {
        private final Inbox<T> inbox;
        private boolean started;

        private Turn(Inbox<T> inbox) {
            this.inbox = inbox;
        }

        /** 逻辑地址身份；承载方据此选择对应Actor或执行器cell，不复制业务消息。 */
        public Inbox<T> inbox() {
            return inbox;
        }

        /** 执行有限条消息，finally中归还处理帧并原子让出/重新排队。返回实际处理条数。 */
        public int run() throws Exception {
            synchronized (ControlScheduler.this) {
                if (started || inbox.turn != this) {
                    throw new IllegalStateException("Control turn has already been consumed");
                }
                started = true;
            }
            int processed = 0;
            try {
                while (processed < eventsPerTurn) {
                    ControlMailbox<T>.Delivery delivery;
                    synchronized (ControlScheduler.this) {
                        if (inbox.parked) {
                            break;
                        }
                        delivery = inbox.mailbox.poll();
                        inbox.currentDelivery = delivery;
                    }
                    if (delivery == null) {
                        break;
                    }
                    try {
                        inbox.handler.onMessage(delivery.message());
                        processed++;
                    } finally {
                        synchronized (ControlScheduler.this) {
                            delivery.close();
                            inbox.currentDelivery = null;
                        }
                    }
                }
                return processed;
            } finally {
                synchronized (ControlScheduler.this) {
                    running--;
                    inbox.turn = null;
                    var messages = inbox.mailbox.snapshot();
                    if (messages.queued() > 0 && !inbox.parked) {
                        inbox.enqueue();
                    } else {
                        inbox.phase = Phase.RESERVED;
                        inbox.settlePending();
                    }
                }
            }
        }
    }
}

package merak.runtime.control;

import java.util.List;
import java.util.Objects;
import java.util.function.BooleanSupplier;

/** 一个逻辑cell的唯一消息地址；根引用、self及父单元引用共同持有同一对象。 */
public final class ControlAddress<T> {
    private record Message<T>(T value, BooleanSupplier claim) {}

    private final Object runtimeIdentity;
    private final ControlScheduler.Inbox<Message<T>> inbox;

    public ControlAddress(
            Object runtimeIdentity,
            ControlPump pump,
            int capacity,
            ControlScheduler.MessageHandler<T> handler) {
        this.runtimeIdentity = Objects.requireNonNull(runtimeIdentity, "runtimeIdentity");
        Objects.requireNonNull(handler, "handler");
        inbox =
                Objects.requireNonNull(pump, "pump")
                        .scheduler()
                        .inbox(
                                capacity,
                                message -> {
                                    if (message.claim().getAsBoolean()) {
                                        handler.onMessage(message.value());
                                    }
                                });
    }

    public boolean belongsTo(Object identity) {
        return runtimeIdentity == identity;
    }

    /** 后端只用作时间片路由键，不直接投递业务消息。 */
    public ControlScheduler.Inbox<?> inbox() {
        return inbox;
    }

    public Notification reserve() {
        return new Notification(inbox.reserve());
    }

    public List<Notification> reserve(int count) {
        return inbox.reserve(count).stream().map(Notification::new).toList();
    }

    public void seal() {
        inbox.seal();
    }

    /** 最后一个owner轮次中停止后续领取，保留容量直至载体真实停止。 */
    public void park() {
        inbox.park();
    }

    public void unpark() {
        inbox.unpark();
    }

    /** 仅在cell的真实停止清理完成后调用，不用作取消业务或外部操作的证明。 */
    public int retirePending() {
        return inbox.retirePending();
    }

    public ControlMailbox.Snapshot snapshot() {
        return inbox.snapshot();
    }

    public Deferred deferCurrent(T replacement) {
        return new Deferred(
                inbox.deferCurrent(
                        new Message<>(Objects.requireNonNull(replacement, "message"), () -> true)));
    }

    public final class Deferred implements AutoCloseable {
        private final ControlScheduler.Inbox<Message<T>>.Deferred notification;

        private Deferred(ControlScheduler.Inbox<Message<T>>.Deferred notification) {
            this.notification = notification;
        }

        public T message() {
            return notification.message().value();
        }

        public boolean requeue(T replacement) {
            return notification.requeue(
                    new Message<>(Objects.requireNonNull(replacement, "message"), () -> true));
        }

        @Override
        public void close() {
            notification.close();
        }
    }

    public final class Notification implements AutoCloseable {
        private final ControlScheduler.Inbox<Message<T>>.Reservation reservation;

        private Notification(ControlScheduler.Inbox<Message<T>>.Reservation reservation) {
            this.reservation = reservation;
        }

        public boolean publish(T message) {
            return publish(message, () -> true);
        }

        boolean publish(T message, BooleanSupplier claim) {
            return reservation.publish(
                    new Message<>(
                            Objects.requireNonNull(message, "message"),
                            Objects.requireNonNull(claim, "claim")));
        }

        /** 仅可撤回尚未领取的通知；不是外部操作停止证明。 */
        public boolean cancel() {
            return reservation.cancel();
        }

        @Override
        public void close() {
            reservation.close();
        }
    }
}

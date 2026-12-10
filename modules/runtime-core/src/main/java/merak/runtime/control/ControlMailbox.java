package merak.runtime.control;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.RejectedExecutionException;

/**
 * 一个逻辑控制单元唯一的容量账本与消息队列。
 *
 * <p>容量覆盖尚未发布的预留、排队消息和正在处理的消息。生产者必须先预留，再产生需要通知的操作；
 * 预留发布不再次竞争容量。停止准入后，已经预留的通知仍可发布和处理。
 *
 * <p>本组件不创建线程或唤醒后端，不执行用户回调。承载方必须保证已接受消息的唤醒义务，并在owner处理结束后关闭Delivery。
 */
public final class ControlMailbox<T> {
    private enum Phase {
        RESERVED,
        QUEUED,
        PROCESSING,
        HELD,
        RELEASED
    }

    /** 同一锁内读取的容量投影，三个计数之和始终不超过capacity。 */
    public record Snapshot(int capacity, int reserved, int queued, int processing, boolean sealed) {
        public int occupied() {
            return reserved + queued + processing;
        }

        public boolean drained() {
            return sealed && occupied() == 0;
        }
    }

    private final int capacity;
    private final ArrayDeque<Reservation> queue = new ArrayDeque<>();
    private final Set<Reservation> outstanding = new HashSet<>();
    private int reserved;
    private Delivery processing;
    private boolean sealed;

    public ControlMailbox(int capacity) {
        if (capacity < 1) {
            throw new IllegalArgumentException("Mailbox capacity must be positive");
        }
        this.capacity = capacity;
    }

    /** 业务效果前调用；拒绝不改变账本。 */
    public synchronized Reservation reserve() {
        requireCapacity(1);
        Reservation reservation = new Reservation();
        outstanding.add(reservation);
        reserved++;
        return reservation;
    }

    /** 一次操作需要多个通知时原子预留，不向调用者暴露部分成功的结果。 */
    public synchronized List<Reservation> reserve(int count) {
        if (count < 1) {
            throw new IllegalArgumentException("Reservation count must be positive");
        }
        requireCapacity(count);
        List<Reservation> result = new ArrayList<>(count);
        for (int index = 0; index < count; index++) {
            result.add(new Reservation());
        }
        List<Reservation> reservations = List.copyOf(result);
        outstanding.addAll(reservations);
        reserved += count;
        return reservations;
    }

    private void requireCapacity(int count) {
        if (sealed || count > capacity - reserved - queue.size() - (processing == null ? 0 : 1)) {
            throw new RejectedExecutionException("Control mailbox capacity unavailable");
        }
    }

    /** 停止新准入，保留已接受通知及真实处理结束后的归还路径；重复调用幂等。 */
    public synchronized void seal() {
        sealed = true;
    }

    /**
     * cell已执行停止清理后退休待处理通知。调用方须先结算/取消原操作、收口回复与效果账本。
     *
     * <p>此操作不证明业务worker或SDK退出。正在处理的帧仍占容量，直到实际处理结束；已发布和未发布的
     * 其它通知失效，旧句柄不能再发布或归还额度。普通关闭准入必须使用seal，不能用本方法丢弃已接受结果。
     */
    public synchronized int retirePending() {
        sealed = true;
        int retired = 0;
        var iterator = outstanding.iterator();
        while (iterator.hasNext()) {
            var reservation = iterator.next();
            if (reservation.phase == Phase.PROCESSING) {
                continue;
            }
            reservation.phase = Phase.RELEASED;
            reservation.message = null;
            iterator.remove();
            retired++;
        }
        reserved = 0;
        queue.clear();
        return retired;
    }

    public synchronized Snapshot snapshot() {
        return new Snapshot(capacity, reserved, queue.size(), processing == null ? 0 : 1, sealed);
    }

    /** 只允许一个在途处理帧；承载方须在finally中关闭返回的Delivery。空队列返回null。 */
    public synchronized Delivery poll() {
        if (processing != null) {
            throw new IllegalStateException("Previous control delivery has not completed");
        }
        Reservation reservation = queue.peekFirst();
        if (reservation == null) {
            return null;
        }
        Delivery delivery = new Delivery(reservation);
        queue.removeFirst();
        reservation.phase = Phase.PROCESSING;
        processing = delivery;
        return delivery;
    }

    /** 单次通知的唯一发布权；对象自身绑定本mailbox，不能转交给另一份容量账本。 */
    public final class Reservation implements AutoCloseable {
        private Phase phase = Phase.RESERVED;
        private T message;
        private boolean transferred;

        private Reservation() {}

        /** 发布成功后不能再次发布；null输入拒绝且不消耗预留。 */
        public boolean publish(T value) {
            Objects.requireNonNull(value, "message");
            synchronized (ControlMailbox.this) {
                if (phase != Phase.RESERVED) {
                    return false;
                }
                queue.addLast(this);
                message = value;
                phase = Phase.QUEUED;
                reserved--;
                return true;
            }
        }

        /**
         * 撤回尚未领取的通知；领取后等待Delivery关闭。
         *
         * <p>调用方只可在操作尚未开始或通知本身允许撤回时使用。取消视图不能解除已经发生的业务效果、
         * 外部费用或真实停止的结算义务，这类通知仍须发布并交给owner处理。
         */
        public boolean cancel() {
            synchronized (ControlMailbox.this) {
                if (transferred) {
                    return false;
                }
                if (phase == Phase.RESERVED) {
                    reserved--;
                } else if (phase == Phase.QUEUED) {
                    queue.remove(this);
                } else {
                    return false;
                }
                message = null;
                phase = Phase.RELEASED;
                outstanding.remove(this);
                return true;
            }
        }

        /** 自动关闭只回滚未发布预留；已发布通知须由owner处理或显式cancel撤回。 */
        @Override
        public void close() {
            synchronized (ControlMailbox.this) {
                if (phase == Phase.RESERVED) {
                    cancel();
                }
            }
        }
    }

    /** owner取得的处理帧；关闭仅归还本条消息，不增加其它引用或代际的容量。 */
    public final class Delivery implements AutoCloseable {
        private final Reservation reservation;
        private boolean completed;

        private Delivery(Reservation reservation) {
            this.reservation = reservation;
        }

        public T message() {
            synchronized (ControlMailbox.this) {
                if (completed) {
                    throw new IllegalStateException("Control delivery has completed");
                }
                return reservation.message;
            }
        }

        /** 所有权移交不归还容量，原生产者也不能再撤回后续owner工作。 */
        public Deferred defer(T message) {
            Objects.requireNonNull(message, "message");
            synchronized (ControlMailbox.this) {
                if (completed || processing != this) {
                    throw new IllegalStateException("Control delivery has already transferred");
                }
                reservation.message = message;
                reservation.phase = Phase.HELD;
                reservation.transferred = true;
                reserved++;
                completed = true;
                processing = null;
                return new Deferred(reservation);
            }
        }

        @Override
        public void close() {
            synchronized (ControlMailbox.this) {
                if (completed) {
                    return;
                }
                reservation.message = null;
                reservation.phase = Phase.RELEASED;
                outstanding.remove(reservation);
                completed = true;
                processing = null;
            }
        }
    }

    /** 一份延迟权只可处理后归还或重排一次；旧权不能回收下一轮的容量。 */
    public final class Deferred implements AutoCloseable {
        private final Reservation reservation;
        private boolean consumed;

        private Deferred(Reservation reservation) {
            this.reservation = reservation;
        }

        public T message() {
            synchronized (ControlMailbox.this) {
                if (consumed || reservation.phase != Phase.HELD) {
                    throw new IllegalStateException("Deferred control message has completed");
                }
                return reservation.message;
            }
        }

        public boolean requeue(T message) {
            Objects.requireNonNull(message, "message");
            synchronized (ControlMailbox.this) {
                if (consumed || reservation.phase != Phase.HELD) return false;
                reservation.message = message;
                reservation.phase = Phase.QUEUED;
                reserved--;
                queue.addLast(reservation);
                consumed = true;
                return true;
            }
        }

        @Override
        public void close() {
            synchronized (ControlMailbox.this) {
                if (consumed || reservation.phase != Phase.HELD) return;
                reservation.message = null;
                reservation.phase = Phase.RELEASED;
                reserved--;
                outstanding.remove(reservation);
                consumed = true;
            }
        }
    }
}

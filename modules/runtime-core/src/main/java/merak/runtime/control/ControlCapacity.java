package merak.runtime.control;

import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;

/** 引擎共享的控制单元额度，涵盖地址预创建、未来通知义务及真实停止清理。 */
public final class ControlCapacity implements AutoCloseable {
    public record Snapshot(int capacity, int occupied, boolean sealed) {
        public boolean drained() {
            return sealed && occupied == 0;
        }
    }

    private final int capacity;
    private int occupied;
    private boolean sealed;

    public ControlCapacity(int capacity) {
        if (capacity < 1) {
            throw new IllegalArgumentException("Control capacity must be positive");
        }
        this.capacity = capacity;
    }

    /** 效果前领取；任一后端都不能复制全局额度或在关闭后新建地址。 */
    public synchronized Lease acquire() {
        if (sealed || occupied == capacity) {
            throw new RejectedExecutionException("Engine control capacity unavailable");
        }
        occupied++;
        return new Lease();
    }

    public synchronized Snapshot snapshot() {
        return new Snapshot(capacity, occupied, sealed);
    }

    /** 只关闭新准入；已经接受的通知和真实清理继续持有原额度。 */
    @Override
    public synchronized void close() {
        sealed = true;
    }

    public final class Lease implements AutoCloseable {
        private final AtomicBoolean released = new AtomicBoolean();

        private Lease() {}

        @Override
        public void close() {
            if (!released.compareAndSet(false, true)) {
                return;
            }
            synchronized (ControlCapacity.this) {
                occupied--;
            }
        }
    }
}

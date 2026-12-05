package merak.api;

import java.util.Objects;
import java.util.function.BooleanSupplier;
import java.util.function.Function;

/** 停止对账的独立取消视图；不提供普通任务的输出、改图或状态写入接口。 */
public final class StopRecoveryContext {
    private final StopRecoveryRequest request;
    private final BooleanSupplier cancelled;
    private final Function<Runnable, CancellationRegistration> cancellation;
    private final BooleanSupplier acknowledgement;

    public StopRecoveryContext(
            StopRecoveryRequest request,
            BooleanSupplier cancelled,
            Function<Runnable, CancellationRegistration> cancellation) {
        this(request, cancelled, cancellation, () -> false);
    }

    public StopRecoveryContext(
            StopRecoveryRequest request,
            BooleanSupplier cancelled,
            Function<Runnable, CancellationRegistration> cancellation,
            BooleanSupplier acknowledgement) {
        this.request = Objects.requireNonNull(request);
        this.cancelled = Objects.requireNonNull(cancelled);
        this.cancellation = Objects.requireNonNull(cancellation);
        this.acknowledgement = Objects.requireNonNull(acknowledgement);
    }

    public StopRecoveryRequest request() {
        return request;
    }

    public boolean isCancelled() {
        return cancelled.getAsBoolean() || Thread.currentThread().isInterrupted();
    }

    public void checkCancelled() throws InterruptedException {
        if (isCancelled()) throw new InterruptedException("Stop recovery cancelled");
    }

    public CancellationRegistration onCancellation(Runnable action) {
        return cancellation.apply(Objects.requireNonNull(action));
    }

    /** 当前停止查询本身已被SDK取消时归还其配额，不改变原业务操作的停止证明。 */
    public boolean acknowledgeCancellation() {
        return cancelled.getAsBoolean() && acknowledgement.getAsBoolean();
    }
}

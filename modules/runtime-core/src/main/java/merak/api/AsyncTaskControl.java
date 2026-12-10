package merak.api;

import java.util.Objects;
import java.util.function.BooleanSupplier;
import java.util.function.Function;

/** 不保留输入/输出/历史的外部操作控制视图，可供长期存活的SDK取消回调使用。 */
public final class AsyncTaskControl {
    private final AttemptIdentity attempt;
    private final BooleanSupplier cancelled, acknowledgement;
    private final Function<Runnable, CancellationRegistration> cancellation;

    AsyncTaskControl(
            AttemptIdentity attempt,
            BooleanSupplier cancelled,
            Function<Runnable, CancellationRegistration> cancellation,
            BooleanSupplier acknowledgement) {
        this.attempt = attempt;
        this.cancelled = cancelled;
        this.cancellation = cancellation;
        this.acknowledgement = acknowledgement;
    }

    public AttemptIdentity attemptIdentity() {
        return attempt;
    }

    public boolean isCancelled() {
        return cancelled.getAsBoolean() || Thread.currentThread().isInterrupted();
    }

    public void checkCancelled() throws InterruptedException {
        if (isCancelled()) throw new InterruptedException("Async attempt cancelled");
    }

    public CancellationRegistration onCancellation(Runnable action) {
        return cancellation.apply(Objects.requireNonNull(action, "action"));
    }

    /**
     * SDK已经明确停止后确认取消；Future.cancel不构成确认。
     * 声明CANCEL_ACK_NO_EFFECT的写任务只能在SDK证明未提交任何效果时调用，不能将成功写入改称取消。
     */
    public boolean acknowledgeCancellation() {
        return cancelled.getAsBoolean() && acknowledgement.getAsBoolean();
    }
}

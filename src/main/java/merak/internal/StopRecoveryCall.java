package merak.internal;

import merak.api.*;
import merak.graph.TaskBinding;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.BiConsumer;

/** SDK只保留可拆离的接收器；工厂和业务状态仅由有界worker调用栈持有。 */
final class StopRecoveryCall {
    private volatile WorkScope work;
    private final CancellationScope cancellation;
    private final AtomicReference<BiConsumer<StopRecoveryStatus, Throwable>> recipient;
    private final AtomicBoolean cancelled = new AtomicBoolean();
    private volatile Future<?> worker;
    private volatile AsyncOperations.Lease operation;
    private boolean workerEnded, completed;
    private StopRecoveryStatus status;
    private Throwable failure;

    StopRecoveryCall(
            WorkScope work,
            StopRecoveryRequest request,
            BiConsumer<StopRecoveryStatus, Throwable> recipient) {
        this.work = work;
        cancellation = work.newCancellationScope(request.attempt());
        this.recipient = new AtomicReference<>(recipient);
    }

    void start(TaskBinding binding, StopRecoveryRequest request) {
        try {
            var scope = work;
            worker =
                    scope.submit(
                            () -> {
                                boolean invoked = false;
                                try {
                                    checkInvocation(request);
                                    binding.validateStopRecovery(request);
                                    checkInvocation(request);
                                    var external =
                                            scope.openOperation(binding.stopRecoveryCategory());
                                    operation = external;
                                    var context =
                                            new StopRecoveryContext(
                                                    request,
                                                    this::isCancelled,
                                                    cancellation::register,
                                                    external::acknowledgeCancellation);
                                    checkInvocation(request);
                                    invoked = true;
                                    binding.recoverStop(context).whenComplete(this::complete);
                                } catch (Throwable error) {
                                    var external = operation;
                                    if (!invoked && external != null) external.complete(null);
                                    complete(null, error);
                                } finally {
                                    work = null;
                                    worker = null;
                                    synchronized (this) {
                                        workerEnded = true;
                                    }
                                    publish();
                                }
                            });
        } catch (RuntimeException failure) {
            synchronized (this) {
                workerEnded = true;
            }
            complete(null, failure);
        }
    }

    private void checkInvocation(StopRecoveryRequest request) {
        if (isCancelled() || !java.time.Instant.now().isBefore(request.expiresAt()))
            throw new CancellationException("Stop recovery cancelled or expired before invocation");
    }

    private boolean isCancelled() {
        return cancelled.get() || cancellation.isCancelled();
    }

    private void complete(StopRecoveryStatus status, Throwable failure) {
        synchronized (this) {
            if (completed) return;
            this.status = status;
            this.failure =
                    failure == null && status == null
                            ? new NullPointerException("Stop recovery returned no status")
                            : failure;
            completed = true;
        }
        var external = operation;
        if (external != null) external.complete(failure);
        cancellation.finish();
        publish();
    }

    private void publish() {
        StopRecoveryStatus result;
        Throwable error;
        synchronized (this) {
            if (!workerEnded || !completed) return;
            result = status;
            error = failure;
        }
        var callback = recipient.getAndSet(null);
        if (callback != null) callback.accept(result, error);
        synchronized (this) {
            status = null;
            failure = null;
        }
    }

    void cancel() {
        recipient.set(null);
        cancelled.set(true);
        var external = operation;
        if (external != null) external.requestCancellation();
        cancellation.cancel();
        var task = worker;
        if (task != null) task.cancel(true);
    }
}

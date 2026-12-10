package merak.internal;

import merak.api.AttemptIdentity;
import merak.runtime.spi.CellNotification;
import merak.runtime.spi.CellRef;
import merak.runtime.spi.CellTimers;

import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.UUID;
import java.util.ArrayDeque;
import java.time.Duration;
import java.util.List;

/** 启动和控制续接的通知准入；恢复通知在取得持久owner前一次性取得。 */
final class RunNotifications implements AutoCloseable {
    private final CellRef<ExecutionProtocol.JobCommand> recipient;
    private final CellNotification<ExecutionProtocol.JobCommand> compiled;
    private final CellNotification<ExecutionProtocol.JobCommand> drain;
    private final Map<AttemptIdentity, CellNotification<ExecutionProtocol.JobCommand>> completions =
            new LinkedHashMap<>();
    private final Map<UUID, CellNotification<ExecutionProtocol.JobCommand>> stops =
            new LinkedHashMap<>();
    private boolean prepared;
    private boolean closed;
    private boolean initializing;
    private final ArrayDeque<CellNotification<ExecutionProtocol.JobCommand>> initialization =
            new ArrayDeque<>();

    RunNotifications(
            CellRef<ExecutionProtocol.JobCommand> recipient,
            CellNotification<ExecutionProtocol.JobCommand> compiled,
            CellNotification<ExecutionProtocol.JobCommand> drain) {
        this.recipient = recipient;
        this.compiled = compiled;
        this.drain = drain;
    }

    synchronized void prepareRecovery(RunRecovery recovered, boolean durable, int dispatchWindow) {
        if (closed) throw new IllegalStateException("Run notifications have closed");
        if (prepared) return;
        if (recovered != null) {
            var attempts = new LinkedHashSet<>(recovered.controls.keySet());
            recovered.pending.values().forEach(pending -> attempts.add(pending.attempt()));
            var holds = recovered.evolutionHolds;
            var stopping =
                    holds == null
                            ? java.util.List.<merak.api.PreparedEvolution>of()
                            : holds.stoppingHolds();
            int startup = durable ? initializationCapacity(recovered, dispatchWindow) : 0;
            int count = Math.addExact(Math.addExact(attempts.size(), stopping.size()), startup);
            if (count > 0) {
                var accepted = recipient.reserve(count).iterator();
                attempts.forEach(attempt -> completions.put(attempt, accepted.next()));
                stopping.forEach(hold -> stops.put(hold.leaseId(), accepted.next()));
                while (accepted.hasNext()) initialization.addLast(accepted.next());
            }
            initializing = durable;
        }
        prepared = true;
    }

    /** 恢复初始化不会派发业务；先覆盖所有可能登记的定时及首次存储结果，未用者显式关闭。 */
    private static int initializationCapacity(RunRecovery recovered, int dispatchWindow) {
        // 每个初始化派发候选预留资源唤醒及可能的新节点预算定时；候选不运行任务体。
        long dispatch = Math.addExact((long) recovered.activations.size(), dispatchWindow);
        long count =
                Math.addExact(2L, Math.multiplyExact(2L, dispatch))
                        + (recovered.budget.limited() ? 1 : 0)
                        + recovered.retryBudgets.size()
                        + recovered.retries.size()
                        + recovered.waits.size()
                        + recovered.attempts.size()
                        + recovered.continuations.size()
                        + recovered.controls.size();
        if (recovered.evolutionHolds != null)
            for (var path : recovered.scopes.keySet())
                count += recovered.evolutionHolds.inScope(path).size();
        return Math.toIntExact(count);
    }

    private final CellRef<ExecutionProtocol.JobCommand> reference =
            new CellRef<>() {
                @Override
                public CellNotification<ExecutionProtocol.JobCommand> reserve() {
                    return takeOne();
                }

                @Override
                public List<CellNotification<ExecutionProtocol.JobCommand>> reserve(int count) {
                    return take(count);
                }
            };

    CellRef<ExecutionProtocol.JobCommand> reference() {
        return reference;
    }

    private synchronized CellNotification<ExecutionProtocol.JobCommand> takeOne() {
        if (closed) throw new IllegalStateException("Run notifications have closed");
        if (!initializing) return recipient.reserve();
        if (initialization.isEmpty())
            throw new java.util.concurrent.RejectedExecutionException(
                    "Recovery initialization notification bound exceeded");
        return initialization.removeFirst();
    }

    private synchronized List<CellNotification<ExecutionProtocol.JobCommand>> take(int count) {
        if (closed) throw new IllegalStateException("Run notifications have closed");
        if (!initializing) return recipient.reserve(count);
        if (count < 1) throw new IllegalArgumentException("Notification count must be positive");
        if (count > initialization.size())
            throw new java.util.concurrent.RejectedExecutionException(
                    "Recovery initialization notification bound exceeded");
        var accepted =
                new java.util.ArrayList<CellNotification<ExecutionProtocol.JobCommand>>(count);
        for (int index = 0; index < count; index++) accepted.add(initialization.removeFirst());
        return List.copyOf(accepted);
    }

    CellTimers<ExecutionProtocol.JobCommand> timers(
            CellTimers<ExecutionProtocol.JobCommand> delegate) {
        return new CellTimers<>() {
            @Override
            public void startSingleTimer(
                    Object key, ExecutionProtocol.JobCommand message, Duration delay) {
                boolean reserved;
                synchronized (RunNotifications.this) {
                    reserved = initializing;
                }
                if (reserved) delegate.startReserved(key, message, delay, takeOne());
                else delegate.startSingleTimer(key, message, delay);
            }

            @Override
            public void startReserved(
                    Object key,
                    ExecutionProtocol.JobCommand message,
                    Duration delay,
                    CellNotification<ExecutionProtocol.JobCommand> notification) {
                delegate.startReserved(key, message, delay, notification);
            }

            @Override
            public void cancel(Object key) {
                delegate.cancel(key);
            }

            @Override
            public void cancelAll() {
                delegate.cancelAll();
            }
        };
    }

    synchronized void initialized() {
        initialization.forEach(CellNotification::close);
        initialization.clear();
        initializing = false;
    }

    CellNotification<ExecutionProtocol.JobCommand> compiled() {
        return compiled;
    }

    CellNotification<ExecutionProtocol.JobCommand> drain() {
        return drain;
    }

    /** 只用于新的控制操作，在改图、展开或其子任务生效之前调用。 */
    synchronized void registerCompletion(AttemptIdentity attempt) {
        if (closed) throw new IllegalStateException("Run notifications have closed");
        if (!completions.containsKey(attempt)) completions.put(attempt, recipient.reserve());
    }

    synchronized boolean complete(ExecutionProtocol.NodeCompleted pending) {
        var notification = completions.remove(pending.attempt());
        return notification != null
                && notification.publish(
                        new ExecutionProtocol.DeferredCompletion(pending.eventId()));
    }

    synchronized boolean stopped(UUID id) {
        var notification = stops.remove(id);
        return notification != null
                && notification.publish(new ExecutionProtocol.RecoveredStopReady(id));
    }

    synchronized void retireAttempt(AttemptIdentity attempt) {
        var notification = completions.remove(attempt);
        if (notification != null) notification.close();
    }

    synchronized void retireStop(UUID id) {
        var notification = stops.remove(id);
        if (notification != null) notification.close();
    }

    @Override
    public synchronized void close() {
        if (closed) return;
        closed = true;
        compiled.close();
        drain.close();
        completions.values().forEach(CellNotification::close);
        completions.clear();
        stops.values().forEach(CellNotification::close);
        stops.clear();
        initialized();
    }
}

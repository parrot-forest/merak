package merak.api;

import java.util.concurrent.*;

/** Run-wide owner state. Durable receipts follow the same checkpoint commit as scheduling. */
public interface TaskStateAccess {
    record Update(boolean applied, TaskStateSnapshot current) {
        public Update {
            java.util.Objects.requireNonNull(current);
        }
    }

    CompletionStage<TaskStateSnapshot> read(String key);

    CompletionStage<Update> compareAndSet(String key, long expectedRevision, Values next);

    /** 终态对账只能补业务记账，不能据此授权新的SDK调用。 */
    default boolean isTerminalReconciliation() {
        return false;
    }

    /** 创建受限结算通道，独立于本attempt结束；不允许新增状态键或授权SDK发起。 */
    default Settlement settlement() {
        throw new UnsupportedOperationException("Settlement channels are not available");
    }

    default boolean isSettlementOnly() {
        return isTerminalReconciliation();
    }

    interface Settlement extends TaskStateAccess, AutoCloseable {
        @Override
        void close();
    }

    static TaskStateAccess unavailable() {
        return Unavailable.INSTANCE;
    }

    enum Unavailable implements TaskStateAccess {
        INSTANCE;

        @Override
        public CompletionStage<TaskStateSnapshot> read(String key) {
            return CompletableFuture.failedStage(
                    new TaskStateException(TaskStateException.Reason.UNAVAILABLE));
        }

        @Override
        public CompletionStage<Update> compareAndSet(String key, long revision, Values next) {
            return CompletableFuture.failedStage(
                    new TaskStateException(TaskStateException.Reason.UNAVAILABLE));
        }
    }
}

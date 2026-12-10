package merak.internal;

import merak.runtime.spi.CellNotification;
import merak.runtime.spi.CellRef;

import java.util.List;

/** 派发前保留开始和终态通知；异步步骤各自保留有限进度通知，不重复消费信用。 */
final class AttemptNotifications implements AutoCloseable {
    private final CellRef<ExecutionProtocol.JobCommand> parent;
    private final CellNotification<ExecutionProtocol.JobCommand> started;
    private final CellNotification<ExecutionProtocol.JobCommand> completed;

    AttemptNotifications(CellRef<ExecutionProtocol.JobCommand> parent) {
        this.parent = parent;
        var notifications = parent.reserve(2);
        started = notifications.get(0);
        completed = notifications.get(1);
    }

    void started(merak.api.AttemptIdentity attempt) {
        started.publish(new ExecutionProtocol.NodeStarted(attempt));
    }

    void completed(ExecutionProtocol.NodeCompleted message) {
        completed.publish(message);
    }

    Progress progress(boolean queueDeadline) {
        return new Progress(parent.reserve(queueDeadline ? 4 : 2), queueDeadline);
    }

    @Override
    public void close() {
        started.close();
        completed.close();
    }

    static final class Progress implements AutoCloseable {
        private final List<CellNotification<ExecutionProtocol.JobCommand>> notifications;
        private final boolean queueDeadline;

        private Progress(
                List<CellNotification<ExecutionProtocol.JobCommand>> notifications,
                boolean queueDeadline) {
            this.notifications = notifications;
            this.queueDeadline = queueDeadline;
        }

        void waiting(merak.api.AttemptIdentity attempt) {
            notifications.get(0).publish(new ExecutionProtocol.NodeWaiting(attempt, true));
        }

        void resumed(merak.api.AttemptIdentity attempt, ContinuationDeadline deadline) {
            if (deadline != null) {
                if (!queueDeadline) {
                    throw new IllegalStateException("Continuation deadline lacks a notification");
                }
                notifications
                        .get(3)
                        .publish(new ExecutionProtocol.ContinuationStarted(attempt, deadline));
            }
            notifications.get(1).publish(new ExecutionProtocol.NodeWaiting(attempt, false));
            close();
        }

        void queued(merak.api.AttemptIdentity attempt, ContinuationDeadline deadline) {
            if (!queueDeadline) {
                throw new IllegalStateException("Continuation queue deadline is disabled");
            }
            notifications
                    .get(2)
                    .publish(new ExecutionProtocol.ContinuationQueued(attempt, deadline));
        }

        @Override
        public void close() {
            notifications.forEach(CellNotification::close);
        }
    }
}

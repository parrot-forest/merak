package merak.internal;

import merak.api.AsyncTask;
import merak.api.AsyncTaskContext;
import merak.api.MerakTaskContext;
import merak.api.Task;
import merak.api.TaskOutcome;
import merak.core.task.TaskOutput;

import java.util.concurrent.CompletionStage;
import java.util.function.Consumer;

/** 同步流水线和异步续接共用的任务生命周期，实例占用跨等待持有。 */
public final class TaskLifecycle {
    private TaskLifecycle() {}

    static Task prepareStrategy(merak.core.task.Task task) {
        return task instanceof AsyncTask asynchronous
                ? new AsynchronousStrategy(task, asynchronous)
                : new StrategyExecution(task);
    }

    /** 整节点覆写中的同步流水线也使用正式验证、输入、pre/body/post与输出合同。 */
    public static void executeSynchronously(merak.core.task.Task strategy, MerakTaskContext context)
            throws Throwable {
        if (strategy instanceof AsyncTask)
            throw new UnsupportedOperationException(
                    "Async strategy tasks require the unified asynchronous pipeline");
        Task task = prepareStrategy(strategy);
        boolean execute = task.preExecute(context);
        Throwable failure = null;
        try {
            if (execute) task.execute(context);
        } catch (Throwable cause) {
            failure = cause;
        }
        failure = finish(task, context, failure, ignored -> {});
        if (failure != null) throw failure;
    }

    static Throwable finish(
            Task task,
            MerakTaskContext context,
            Throwable failure,
            Consumer<Throwable> postFailure) {
        try {
            task.postExecute(context);
        } catch (Throwable post) {
            postFailure.accept(post);
            failure = combine(failure, post);
        }
        if (task instanceof StrategyExecution strategy)
            try {
                strategy.complete(context, failure == null);
            } catch (Throwable after) {
                failure = combine(failure, after);
            }
        return failure;
    }

    private static Throwable combine(Throwable failure, Throwable next) {
        if (failure == null) return next;
        if (failure != next) failure.addSuppressed(next);
        return failure;
    }

    private static class StrategyExecution implements Task {
        private final merak.core.task.Task task;
        private merak.core.task.Task.RuntimeExecution execution;

        StrategyExecution(merak.core.task.Task task) {
            this.task = task;
        }

        @Override
        public boolean preExecute(MerakTaskContext context) throws Exception {
            context.checkCancelled();
            execution = task.beginRuntimeExecution();
            boolean prepared = false;
            try {
                task.verifyBeforeExecute().get();
                task.onReceiveTaskInputs(context, context.snapshotInputs());
                boolean execute = task.preExecute(context);
                prepared = true;
                return execute;
            } finally {
                // Try失败可以携带受检异常；任意前置失败都不能泄漏任务实例占用。
                if (!prepared) execution.close();
            }
        }

        @Override
        public void execute(MerakTaskContext context) {
            task.execute(context);
        }

        @Override
        public void postExecute(MerakTaskContext context) {
            task.postExecute(context);
        }

        void complete(MerakTaskContext context, boolean succeeded) {
            try {
                if (succeeded)
                    task.onSendExecuteTaskOutput(
                            context, new TaskOutput<>(context.snapshotOutput()));
            } finally {
                execution.close();
            }
        }
    }

    private static final class AsynchronousStrategy extends StrategyExecution implements AsyncTask {
        private final AsyncTask asynchronous;

        AsynchronousStrategy(merak.core.task.Task task, AsyncTask asynchronous) {
            super(task);
            this.asynchronous = asynchronous;
        }

        @Override
        public String operationCategory() {
            return asynchronous.operationCategory();
        }

        @Override
        public CompletionStage<TaskOutcome> executeAsync(AsyncTaskContext context)
                throws Exception {
            return asynchronous.executeAsync(context);
        }
    }
}

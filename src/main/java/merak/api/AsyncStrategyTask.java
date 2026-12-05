package merak.api;

/** 保留策略验证、pre/post和输入输出钩子；异步body只接收原AsyncTaskContext快照。 */
public abstract class AsyncStrategyTask extends merak.core.task.strategy.StrategyTask
        implements AsyncTask {
    @Override
    public final void strategyExecute(merak.core.task.TaskContext context) {
        throw new UnsupportedOperationException(
                "Async strategy tasks require the unified asynchronous pipeline");
    }
}

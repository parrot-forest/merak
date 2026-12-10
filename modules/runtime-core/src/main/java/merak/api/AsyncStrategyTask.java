package merak.api;

/** 保留策略验证、pre/post和输入输出钩子；异步body只接收原AsyncTaskContext快照。 */
public abstract class AsyncStrategyTask extends merak.api.MerakStrategyTask implements AsyncTask {
    @Override
    public final void execute(merak.api.MerakTaskContext context) {
        throw new UnsupportedOperationException(
                "Async strategy tasks require the unified asynchronous pipeline");
    }
}

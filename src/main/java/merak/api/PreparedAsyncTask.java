package merak.api;

import java.util.concurrent.CompletionStage;

/** 同一attempt/外部额度内先确认纯数据准备，再回原worker发起SDK；准备阶段不得调用SDK。 */
public interface PreparedAsyncTask extends AsyncTask {
    CompletionStage<Values> prepareAsync(AsyncTaskContext context) throws Exception;

    CompletionStage<TaskOutcome> executePrepared(AsyncTaskContext context, Values prepared)
            throws Exception;

    @Override
    default CompletionStage<TaskOutcome> executeAsync(AsyncTaskContext context) {
        throw new UnsupportedOperationException(
                "Prepared tasks require the unified preparation pipeline");
    }
}

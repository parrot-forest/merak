package merak.api;

import java.util.concurrent.CompletionStage;

/** 发起在原worker执行；完成回调只提交TaskOutcome，post仍在原有界工作池执行。 */
@FunctionalInterface
public interface AsyncTask extends Task {
    CompletionStage<TaskOutcome> executeAsync(AsyncTaskContext context) throws Exception;

    /** 在worker调用；发起外部操作前同时核对本类别和引擎总额度。 */
    default String operationCategory() {
        return "default";
    }

    static void validateOperationCategory(String category) {
        if (category == null
                || category.isBlank()
                || category.length() > 128
                || !category.equals(category.trim()))
            throw new IllegalArgumentException(
                    "Async operation category must contain 1-128 characters without surrounding whitespace");
    }

    @Override
    default void execute(MerakTaskContext context) {
        throw new UnsupportedOperationException(
                "Async tasks require the unified asynchronous pipeline");
    }
}

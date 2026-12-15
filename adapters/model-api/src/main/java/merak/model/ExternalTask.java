package merak.model;

import merak.api.*;
import merak.external.*;
import java.util.Objects;
import java.util.concurrent.*;
import java.util.function.Function;

/**
 * Framework-independent task bridge, usable with native async clients or bounded synchronous
 * offloads. Awaits {@link ExternalCall#result()} so {@link CallOptions#timeout()} is enforced.
 */
public final class ExternalTask<I, O> implements AsyncTask {
    private final ExternalClient<I, O> client;
    private final CallOptions options;
    private final String category;
    private final Function<AsyncTaskContext, I> input;
    private final Function<O, TaskOutcome> output;

    public ExternalTask(
            ExternalClient<I, O> client,
            CallOptions options,
            String category,
            Function<AsyncTaskContext, I> input,
            Function<O, TaskOutcome> output) {
        this.client = Objects.requireNonNull(client);
        this.options = Objects.requireNonNull(options);
        AsyncTask.validateOperationCategory(category);
        this.category = category;
        this.input = Objects.requireNonNull(input);
        this.output = Objects.requireNonNull(output);
    }

    @Override
    public String operationCategory() {
        return category;
    }

    @Override
    public CompletionStage<TaskOutcome> executeAsync(AsyncTaskContext context) throws Exception {
        context.checkCancelled();
        var call = client.execute(input.apply(context), options);
        var registration = context.onCancellation(call::cancel);
        call.settled().whenComplete((value, error) -> registration.close());
        return call.result()
                .handle(
                        (value, error) -> {
                            if (error != null) {
                                Throwable root =
                                        error instanceof CompletionException && error.getCause() != null
                                                ? error.getCause()
                                                : error;
                                throw new CompletionException(
                                        new UncertainAsyncOperationException(root));
                            }
                            return Objects.requireNonNull(output.apply(value), "Null task outcome");
                        });
    }
}

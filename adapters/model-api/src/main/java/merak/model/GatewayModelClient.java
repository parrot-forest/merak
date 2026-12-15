package merak.model;

import merak.agent.*;
import merak.api.UncertainAsyncOperationException;
import merak.external.*;
import java.util.Objects;
import java.util.concurrent.*;

/**
 * Merak retains turn ownership. Late actual responses still reach its original settlement pipeline.
 * Failures known to have happened locally before remote invocation propagate directly rather than
 * being misclassified as {@link UncertainAsyncOperationException}.
 */
public final class GatewayModelClient implements ModelClient {
    private final ModelGateway gateway;
    private final CallOptions options;

    public GatewayModelClient(ModelGateway gateway, CallOptions options) {
        this.gateway = Objects.requireNonNull(gateway);
        this.options = Objects.requireNonNull(options);
    }

    @Override
    public CompletionStage<ModelResponse> complete(ModelRequest request, AgentCallContext context)
            throws Exception {
        context.checkCancelled();
        var call = gateway.execute(request, options.withOperationKey(context.operationKey()));
        var registration = context.onCancellation(call::cancel);
        call.settled().whenComplete((value, error) -> registration.close());
        return call.completion()
                .handle(
                        (response, failure) -> {
                            if (failure != null) {
                                Throwable root = unwrap(failure);
                                if (root instanceof BlockingModelGateway.DeterministicBeforeInvokeException det) {
                                    Throwable cause = det.getCause() != null ? det.getCause() : det;
                                    throw new CompletionException(cause);
                                }
                                throw new CompletionException(
                                        new UncertainAsyncOperationException(root));
                            }
                            return response;
                        });
    }

    private static Throwable unwrap(Throwable failure) {
        Throwable cur = failure;
        while (cur instanceof CompletionException && cur.getCause() != null) {
            cur = cur.getCause();
        }
        return cur;
    }
}

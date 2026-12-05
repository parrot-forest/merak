package merak.model;

import merak.agent.*;
import merak.api.UncertainAsyncOperationException;
import merak.external.*;
import java.util.Objects;
import java.util.concurrent.*;

/** Merak retains turn ownership. Late actual responses still reach its original settlement pipeline. */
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
                            if (failure != null)
                                throw new CompletionException(
                                        new UncertainAsyncOperationException(failure));
                            return response;
                        });
    }
}

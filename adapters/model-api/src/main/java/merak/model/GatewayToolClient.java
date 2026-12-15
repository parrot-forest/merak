package merak.model;

import merak.agent.*;
import merak.api.*;
import merak.external.*;
import java.util.Objects;
import java.util.concurrent.*;

/**
 * Optional tool transport bridge. Authorization and actual argument approval remain in Merak.
 * Awaits {@link ExternalCall#result()} so {@link CallOptions#timeout()} is enforced promptly.
 */
public final class GatewayToolClient implements ToolClient {
    private final ExternalClient<ToolCall, Values> client;
    private final CallOptions options;

    public GatewayToolClient(ExternalClient<ToolCall, Values> client, CallOptions options) {
        this.client = Objects.requireNonNull(client);
        this.options = Objects.requireNonNull(options);
    }

    @Override
    public CompletionStage<Values> invoke(ToolCall request, AgentCallContext context)
            throws Exception {
        context.checkCancelled();
        var call = client.execute(request, options.withOperationKey(context.operationKey()));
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
                            return value;
                        });
    }
}

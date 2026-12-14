package merak.agent.kit.hooks;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import merak.agent.*;
import merak.api.Values;

/** Decorators wiring {@link AgentHook} chains around Merak {@link ModelClient} and {@link ToolClient}. */
public final class HookedAgentAdapters {
    private HookedAgentAdapters() {}

    public static ModelClient wrapModel(ModelClient delegate, List<AgentHook> hooks) {
        Objects.requireNonNull(delegate, "delegate");
        List<AgentHook> chain = List.copyOf(Objects.requireNonNull(hooks, "hooks"));
        return new ModelClient() {
            @Override
            public CancellationCapability cancellationCapability() {
                return delegate.cancellationCapability();
            }

            @Override
            public CompletionStage<ModelResponse> complete(
                    ModelRequest request, AgentCallContext context) throws Exception {
                for (AgentHook hook : chain) {
                    AgentHook.HookOutcome outcome = hook.beforeTurn(request, context);
                    if (outcome.decision() == AgentHook.Decision.DENY) {
                        return CompletableFuture.failedStage(
                                new SecurityException("Turn denied by hook: " + outcome.reason()));
                    }
                }
                return delegate.complete(request, context)
                        .thenApply(
                                resp -> {
                                    for (AgentHook hook : chain) {
                                        hook.afterModel(request, resp, context);
                                    }
                                    return resp;
                                });
            }
        };
    }

    public static ToolClient wrapTool(ToolClient delegate, List<AgentHook> hooks) {
        Objects.requireNonNull(delegate, "delegate");
        List<AgentHook> chain = List.copyOf(Objects.requireNonNull(hooks, "hooks"));
        return (call, context) -> {
            for (AgentHook hook : chain) {
                AgentHook.HookOutcome outcome = hook.beforeTool(call, context);
                if (outcome.decision() == AgentHook.Decision.DENY) {
                    return CompletableFuture.failedStage(
                            new ToolAuthorizationException(ToolAuthorizationException.Reason.DENIED));
                }
            }
            return delegate.invoke(call, context)
                    .thenApply(
                            res -> {
                                for (AgentHook hook : chain) {
                                    hook.afterTool(call, res, context);
                                }
                                return res;
                            });
        };
    }
}

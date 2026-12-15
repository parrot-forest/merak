package merak.agent.kit.hooks;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import merak.agent.*;
import merak.api.Values;
import merak.graph.TaskReference;

/**
 * Decorators wiring {@link AgentHook} chains around Merak {@link ModelClient} and
 * {@link ToolClient}, preserving {@link ReconcilingModelClient} and {@link ReconcilingToolClient}
 * contracts and isolating post-hook exceptions so completed side effects are never converted into
 * false failures.
 */
public final class HookedAgentAdapters {
    private HookedAgentAdapters() {}

    public static ModelClient wrapModel(ModelClient delegate, List<AgentHook> hooks) {
        Objects.requireNonNull(delegate, "delegate");
        List<AgentHook> chain = List.copyOf(Objects.requireNonNull(hooks, "hooks"));
        if (delegate instanceof ReconcilingModelClient reconciling) {
            return new ReconcilingModelClient() {
                @Override
                public CancellationCapability cancellationCapability() {
                    return reconciling.cancellationCapability();
                }

                @Override
                public TaskReference recoveryReference() {
                    return reconciling.recoveryReference();
                }

                @Override
                public CompletionStage<ModelResponse> complete(
                        ModelRequest request, AgentCallContext context) throws Exception {
                    return completeWithHooks(reconciling, chain, request, context);
                }

                @Override
                public CompletionStage<AgentOperationResolution<ModelResponse>> reconcile(
                        ModelRequest request, AgentCallContext context) throws Exception {
                    return reconciling.reconcile(request, context);
                }
            };
        }
        return new ModelClient() {
            @Override
            public CancellationCapability cancellationCapability() {
                return delegate.cancellationCapability();
            }

            @Override
            public CompletionStage<ModelResponse> complete(
                    ModelRequest request, AgentCallContext context) throws Exception {
                return completeWithHooks(delegate, chain, request, context);
            }
        };
    }

    public static ToolClient wrapTool(ToolClient delegate, List<AgentHook> hooks) {
        Objects.requireNonNull(delegate, "delegate");
        List<AgentHook> chain = List.copyOf(Objects.requireNonNull(hooks, "hooks"));
        if (delegate instanceof ReconcilingToolClient reconciling) {
            return new ReconcilingToolClient() {
                @Override
                public TaskReference recoveryReference() {
                    return reconciling.recoveryReference();
                }

                @Override
                public CompletionStage<Values> invoke(ToolCall call, AgentCallContext context)
                        throws Exception {
                    return invokeWithHooks(reconciling, chain, call, context);
                }

                @Override
                public CompletionStage<AgentOperationResolution<Values>> reconcile(
                        ToolCall call, AgentCallContext context) throws Exception {
                    return reconciling.reconcile(call, context);
                }
            };
        }
        return (call, context) -> invokeWithHooks(delegate, chain, call, context);
    }

    private static CompletionStage<ModelResponse> completeWithHooks(
            ModelClient delegate,
            List<AgentHook> chain,
            ModelRequest request,
            AgentCallContext context)
            throws Exception {
        for (AgentHook hook : chain) {
            AgentHook.HookOutcome outcome = hook.beforeTurn(request, context);
            if (outcome == null) {
                return CompletableFuture.failedStage(
                        new SecurityException("Turn denied: hook returned null outcome"));
            }
            if (outcome.decision() == AgentHook.Decision.DENY) {
                return CompletableFuture.failedStage(
                        new SecurityException("Turn denied by hook: " + outcome.reason()));
            }
        }
        return delegate.complete(request, context)
                .whenComplete(
                        (resp, err) -> {
                            for (AgentHook hook : chain) {
                                try {
                                    if (err == null) {
                                        hook.afterModel(request, resp, context);
                                    } else {
                                        hook.onModelError(request, err, context);
                                    }
                                } catch (Throwable ignored) {
                                    // Post-hook failures must never fail an already-completed model call.
                                }
                            }
                        });
    }

    private static CompletionStage<Values> invokeWithHooks(
            ToolClient delegate,
            List<AgentHook> chain,
            ToolCall call,
            AgentCallContext context)
            throws Exception {
        for (AgentHook hook : chain) {
            AgentHook.HookOutcome outcome = hook.beforeTool(call, context);
            if (outcome == null) {
                return CompletableFuture.failedStage(
                        new ToolAuthorizationException(ToolAuthorizationException.Reason.DENIED));
            }
            if (outcome.decision() == AgentHook.Decision.DENY) {
                return CompletableFuture.failedStage(
                        new ToolAuthorizationException(ToolAuthorizationException.Reason.DENIED));
            }
        }
        return delegate.invoke(call, context)
                .whenComplete(
                        (res, err) -> {
                            for (AgentHook hook : chain) {
                                try {
                                    if (err == null) {
                                        hook.afterTool(call, res, context);
                                    } else {
                                        hook.onToolError(call, err, context);
                                    }
                                } catch (Throwable ignored) {
                                    // Post-hook failures must never fail an already-completed tool side effect.
                                }
                            }
                        });
    }
}

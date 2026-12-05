package merak.agent;

import merak.api.*;
import java.util.Objects;
import java.util.function.BooleanSupplier;

/** SDK只获得当前尝试及合作取消接口，凭证通过宿主闭包提供，不放进图数据。 */
public final class AgentCallContext {
    private final AsyncTaskControl context;
    private final BooleanSupplier acknowledged;
    private final CancellationCapability capability;
    private final String operationKey;

    AgentCallContext(AsyncTaskContext context, BooleanSupplier acknowledged) {
        this(context, acknowledged, CancellationCapability.UNSPECIFIED);
    }

    AgentCallContext(
            AsyncTaskContext context,
            BooleanSupplier acknowledged,
            CancellationCapability capability) {
        this(context, acknowledged, capability, operationKey(context.attemptIdentity().node()));
    }

    AgentCallContext(
            AsyncTaskContext context,
            BooleanSupplier acknowledged,
            CancellationCapability capability,
            String operationKey) {
        this.context = Objects.requireNonNull(context, "context").control();
        this.acknowledged = Objects.requireNonNull(acknowledged, "acknowledged");
        this.capability = Objects.requireNonNull(capability, "capability");
        AgentData.identifier(operationKey, "operation key");
        this.operationKey = operationKey;
    }

    public AttemptIdentity attempt() {
        return context.attemptIdentity();
    }

    /** 同一逻辑节点跨尝试/owner保持不变；须由宿主服务真正执行幂等或按键查询。 */
    public String operationKey() {
        return operationKey;
    }

    static String operationKey(NodeIdentity node) {
        if (node.generation() == 0)
            return "merak.operation.v1."
                    + AgentData.hash(
                            Values.copyOf(
                                    java.util.Map.of(
                                            "run",
                                            node.runId().toString(),
                                            "path",
                                            node.path(),
                                            "node",
                                            node.nodeId(),
                                            "iteration",
                                            node.iteration())));
        return "merak.operation.v2."
                + AgentData.hash(
                        Values.copyOf(
                                java.util.Map.of(
                                        "run",
                                        node.runId().toString(),
                                        "path",
                                        node.path(),
                                        "node",
                                        node.nodeId(),
                                        "iteration",
                                        node.iteration(),
                                        "generation",
                                        node.generation())));
    }

    public boolean isCancelled() {
        return context.isCancelled();
    }

    public void checkCancelled() throws InterruptedException {
        context.checkCancelled();
    }

    public CancellationRegistration onCancellation(Runnable action) {
        return context.onCancellation(action);
    }

    public CancellationCapability cancellationCapability() {
        return capability;
    }

    public boolean acknowledgeCancellation() {
        if (capability == CancellationCapability.UNSUPPORTED
                || capability == CancellationCapability.REQUEST_ONLY) return false;
        if (!context.acknowledgeCancellation()) return false;
        acknowledged.getAsBoolean();
        return true;
    }
}

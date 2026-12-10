package merak.api;

import java.util.UUID;
import java.util.concurrent.CompletionStage;

/** 提交后取得的统一运行句柄。宿主只使用此接口，不构造或选择具体句柄实现。 */
public interface JobHandle {
    UUID id();

    merak.runtime.ExecutionDescriptor executionDescriptor();

    CompletionStage<MerakJobResult> completion();

    boolean cancel();

    java.util.Optional<merak.graph.GraphPlan> plan();

    java.util.Optional<merak.graph.GraphReference> graphReference();

    EventSnapshot events();

    CleanupSnapshot cleanupDiagnostics();

    java.util.Map<String, Values> taskDiagnostics();

    java.util.Map<String, TaskStateSnapshot> taskStateSnapshots();

    java.util.Map<String, ScopeTopologySnapshot> topologySnapshots();

    java.util.Optional<GraphEvolutionUsage> graphEvolutionUsage();

    java.util.Optional<merak.graph.GraphPlan> effectivePlan(String scope);

    java.util.Optional<ScopeTopologySnapshot> topologySnapshot(String scope, long afterRevision);

    GraphEvolutionPage graphEvolutions(int limit, int maxBytes);

    GraphEvolutionPage graphEvolutions(GraphEvolutionCursor cursor, int limit, int maxBytes);

    java.util.Map<AttemptIdentity, FanOutSnapshot> fanOutSnapshots();

    java.util.Map<AttemptIdentity, LoopSnapshot> loopSnapshots();

    java.util.Map<UUID, WaitSnapshot> waitSnapshots();

    CompletionStage<EventReceipt> signal(WaitEvent event);

    EventSubscription observe(java.util.function.Consumer<RunEvent> observer);

    java.util.Optional<RunIdentitySnapshot> identitySnapshot();

    java.util.Optional<RunSnapshot> snapshot();

    java.util.Map<String, NodeSnapshot> nodeSnapshots();

    /** 等待正式终态；中断时请求取消并保留当前线程的中断标记。 */
    MerakJobResult await() throws InterruptedException;
}

package merak.internal;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import merak.internal.ExecutionProtocol.EffectKey;
import merak.internal.ExecutionProtocol.NodeCompleted;
import merak.internal.ExecutionProtocol.RetryWait;
import merak.internal.ExecutionProtocol.StopBinding;
import merak.internal.ExecutionProtocol.StopKey;

/** 接管前构造、提交给单一流程owner后释放的恢复状态容器。 */
final class RunRecovery {
    DeadlineBudget budget;
    long sourceEpoch;
    java.time.Instant savedAt;
    EvolutionOperations evolutionOperations;
    EvolutionHolds evolutionHolds;
    AttemptEffectCheckpoint.Image effects;
    final Map<String, ScopeHistoryCheckpoint.Origin> effectScopes = new LinkedHashMap<>();
    final Map<StopKey, StopBinding> stopBindings = new LinkedHashMap<>();
    final Map<EffectKey, StopBinding> historicalBindings = new LinkedHashMap<>();
    ScopeDefinitions.Image definitions;
    final Map<String, RunController.Scope> scopes = new LinkedHashMap<>();
    final Map<merak.api.AttemptIdentity, RunController.ChildControl> controls =
            new LinkedHashMap<>();
    final Map<merak.api.AttemptIdentity, ExecutionCoordinator.Activation> activations =
            new LinkedHashMap<>();
    final Map<merak.api.AttemptIdentity, AttemptDeadline> attempts = new LinkedHashMap<>();
    final Map<merak.api.NodeIdentity, DeadlineBudget> retryBudgets = new LinkedHashMap<>();
    final Map<merak.api.AttemptIdentity, RetryWait> retries = new LinkedHashMap<>();
    final Map<merak.api.AttemptIdentity, ContinuationDeadline> continuations =
            new LinkedHashMap<>();
    final Map<merak.api.AttemptIdentity, RunController.EventWaiting> waits = new LinkedHashMap<>();
    final Map<UUID, NodeCompleted> pending = new LinkedHashMap<>();
    int cursor;

    RunRecovery() {}

    void releaseTransferredState() {
        scopes.clear();
        controls.clear();
        activations.clear();
        attempts.clear();
        retryBudgets.clear();
        retries.clear();
        continuations.clear();
        waits.clear();
        pending.clear();
        effectScopes.clear();
        stopBindings.clear();
        historicalBindings.clear();
        definitions = null;
        effects = null;
        evolutionOperations = null;
        evolutionHolds = null;
        budget = null;
    }
}

package merak.internal;

import merak.MerakEngine;
import merak.api.MerakJob;
import merak.api.RunIdentitySnapshot;
import merak.api.RunSnapshot;
import merak.metrics.Metrics;
import merak.runtime.ExecutionDescriptor;
import merak.store.StoredRun;

import java.util.concurrent.atomic.AtomicReference;

/** 强杀用例的无存储效果校验：直接使用生产恢复内核，不反射已删除的私有构造入口。 */
public final class CheckpointRecoveryAssertions {
    private CheckpointRecoveryAssertions() {}

    public static void validate(MerakEngine engine, StoredRun saved, MerakJob job) {
        var configuration = engine.configuration();
        var source = DurableRunSession.execution(saved.runId(), saved);
        var target =
                ExecutionDescriptor.selected(
                        configuration.runtime().defaultBackend(),
                        source.defaultExecutionProfile(),
                        configuration.executionProfileCatalog(),
                        ExecutionDescriptor.SelectionReason.RECOVERY_DEFAULT);
        source.requireCompatibleResources(target);
        var metrics = Metrics.create();
        var hub =
                new EventHub(
                        1,
                        configuration.observerQueueCapacity(),
                        configuration.observerBufferCapacity(),
                        "recovery-validation",
                        metrics);
        try (var resources = new RuntimeResourceBudget(configuration);
                var run = resources.run(saved.runId());
                var publications =
                        new BoundedDispatcher(
                                1,
                                configuration.completionQueueCapacity(),
                                "recovery-validation-completion");
                var callbacks =
                        new BoundedDispatcher(
                                1,
                                configuration.callbackQueueCapacity(),
                                "recovery-validation-callback")) {
            var identities = new AtomicReference<>(RunIdentitySnapshot.empty(saved.runId()));
            var nodes =
                    new NodeSnapshotIndex(
                            new EventJournal(
                                    saved.runId(),
                                    hub,
                                    configuration.eventHistoryCapacity(),
                                    job.graphReference()),
                            identities,
                            configuration.eventHistoryCapacity());
            nodes.configureTaskStates(configuration, publications, callbacks, metrics);
            var fresh =
                    new ExecutionProtocol.Submit(
                            saved.runId(),
                            job,
                            System.nanoTime(),
                            identities,
                            new AtomicReference<>(RunSnapshot.accepted(saved.runId())),
                            nodes,
                            run,
                            null,
                            null,
                            target);
            RunController.restoreSubmission(
                    fresh,
                    DurableRunSession.owner(saved.runId(), saved),
                    Math.incrementExact(saved.ownerEpoch()),
                    configuration,
                    (restored, authorizations) -> {});
        } finally {
            hub.close();
        }
    }
}

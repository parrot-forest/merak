package merak.internal;

import merak.runtime.spi.CellRef;
import merak.api.MerakJob;
import merak.api.MerakJobResult;
import merak.api.Values;
import merak.api.RunSnapshot;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/** 共享控制器之间的封闭消息数据；不选择后端，也不持有控制器实例。 */
final class ExecutionProtocol {
    static final long MAX_TIMER_SLICE_NANOS = Duration.ofDays(1).toNanos();

    private ExecutionProtocol() {}

    public sealed interface Command permits AdmitRun, Shutdown, Finished, Stopped {}

    public record Submit(
            UUID id,
            MerakJob job,
            long started,
            java.util.concurrent.atomic.AtomicReference<merak.api.RunIdentitySnapshot> identities,
            java.util.concurrent.atomic.AtomicReference<RunSnapshot> snapshot,
            NodeSnapshotIndex nodes,
            RunResources resources,
            RunRecovery recovery,
            DurableRunSession durability,
            merak.runtime.ExecutionDescriptor execution) {
        public Submit {
            java.util.Objects.requireNonNull(execution, "execution");
            java.util.Objects.requireNonNull(id, "id");
            java.util.Objects.requireNonNull(job, "job");
            java.util.Objects.requireNonNull(identities, "identities");
            java.util.Objects.requireNonNull(snapshot, "snapshot");
            java.util.Objects.requireNonNull(nodes, "nodes");
            java.util.Objects.requireNonNull(resources, "resources");
        }
    }

    public record AdmitRun(Submit submission, RunAdmission admission) implements Command {
        public AdmitRun {
            java.util.Objects.requireNonNull(submission, "submission");
            java.util.Objects.requireNonNull(admission, "admission");
        }
    }

    public record Shutdown(CompletableFuture<Void> acknowledgement) implements Command {}

    record Finished(UUID id, MerakJobResult result) implements Command {}

    record Stopped(UUID id) implements Command {}

    record Running(
            Submit submission,
            RunAdmission admission,
            WorkScope work,
            WorkScope compilation,
            MerakJobResult result) {
        CellRef<JobCommand> actor() {
            return admission.reference();
        }

        void close() {
            compilation.close();
            work.close();
            admission.close();
        }

        Running finished(MerakJobResult terminal) {
            return new Running(submission, admission, work, compilation, terminal);
        }
    }

    static MerakJobResult terminal(
            Submit submission, MerakJobResult.Status status, Throwable cause) {
        if (submission.durability() != null)
            cause =
                    new merak.api.DurabilityException(
                            submission.id(), merak.api.DurabilityException.Reason.UNAVAILABLE);
        return MerakJobResult.completed(
                submission.id(),
                submission.job().name(),
                status,
                Map.of(),
                Values.empty(),
                cause,
                merak.util.TimeUtil.elapsedSince(submission.started()),
                submission.job().timeout());
    }

    interface JobCommand {}

    enum CancelJob implements JobCommand {
        INSTANCE
    }

    enum SuspendJob implements JobCommand {
        INSTANCE
    }

    enum DrainStoredMessages implements JobCommand {
        INSTANCE
    }

    record Stored(
            UUID token,
            merak.store.StoredRun run,
            CommittedRunView.Frame view,
            java.util.List<merak.api.RunEvent> events,
            Throwable failure)
            implements JobCommand {}

    record TaskStatesFinalized(
            UUID token,
            Map<String, merak.api.TaskStateSnapshot> expected,
            Map<String, Values> updates,
            Throwable failure)
            implements JobCommand {}

    record EventChecked(UUID token, ReceiveEvent message, Boolean duplicate, Throwable failure)
            implements JobCommand {}

    record StorageTimer(UUID token) implements JobCommand {}

    enum Deadline implements JobCommand {
        INSTANCE
    }

    enum ResourceAvailable implements JobCommand {
        INSTANCE
    }

    record Compiled(MerakJob job, Throwable failure) implements JobCommand {}

    record EvolutionCompiled(
            merak.api.AttemptIdentity attempt,
            UUID token,
            merak.graph.GraphEvolutionPolicy.Compiled compiled,
            merak.graph.GraphEvolutionPolicy.CompiledPatch patch,
            Throwable failure)
            implements JobCommand {}

    record EvolutionAccessRequest(EvolutionChannel.Request request) implements JobCommand {}

    record EvolutionHoldTimer(UUID leaseId) implements JobCommand {}

    record EvolutionAdmissionTimer(merak.api.AttemptIdentity attempt, UUID token)
            implements JobCommand {}

    record EvolutionAuthorized(
            merak.api.AttemptIdentity attempt, UUID token, UUID authorization, boolean allowed)
            implements JobCommand {}

    record EvolutionAuthorizationTimer(
            merak.api.AttemptIdentity attempt, UUID token, UUID authorization)
            implements JobCommand {}

    record CaptureCheckpoint(CompletableFuture<Values> reply) implements JobCommand {}

    record DeferredCompletion(UUID eventId) implements JobCommand {}

    record NodeStarted(merak.api.AttemptIdentity attempt) implements JobCommand {}

    record NodeWaiting(merak.api.AttemptIdentity attempt, boolean waiting) implements JobCommand {}

    record TaskMetadata(merak.api.AttemptIdentity attempt, TaskEventChannel.Delivery delivery)
            implements JobCommand {}

    record ContinuationQueued(merak.api.AttemptIdentity attempt, ContinuationDeadline deadline)
            implements JobCommand {}

    record ContinuationStarted(merak.api.AttemptIdentity attempt, ContinuationDeadline deadline)
            implements JobCommand {}

    record ContinuationTimer(merak.api.AttemptIdentity attempt, UUID continuation)
            implements JobCommand {}

    record NodeCompleted(
            UUID eventId,
            merak.api.AttemptIdentity attempt,
            Values output,
            Values result,
            Throwable failure,
            boolean retryEligible,
            java.util.Optional<java.util.Set<String>> selection,
            java.util.Optional<merak.api.FanOutRequest> fanOut,
            java.util.Optional<merak.api.LoopRequest> loop,
            java.util.Optional<merak.api.WaitRequest> waitForEvent,
            java.util.Optional<merak.api.GraphEvolutionRequest> evolution)
            implements JobCommand {
        NodeCompleted(
                UUID eventId,
                merak.api.AttemptIdentity attempt,
                Values output,
                Values result,
                Throwable failure,
                boolean retryEligible,
                java.util.Optional<java.util.Set<String>> selection,
                java.util.Optional<merak.api.FanOutRequest> fanOut,
                java.util.Optional<merak.api.LoopRequest> loop,
                java.util.Optional<merak.api.WaitRequest> waitForEvent) {
            this(
                    eventId,
                    attempt,
                    output,
                    result,
                    failure,
                    retryEligible,
                    selection,
                    fanOut,
                    loop,
                    waitForEvent,
                    java.util.Optional.empty());
        }

        NodeCompleted(
                UUID eventId,
                merak.api.AttemptIdentity attempt,
                Values output,
                Values result,
                Throwable failure,
                boolean retryEligible,
                java.util.Optional<java.util.Set<String>> selection,
                java.util.Optional<merak.api.FanOutRequest> fanOut,
                java.util.Optional<merak.api.LoopRequest> loop) {
            this(
                    eventId,
                    attempt,
                    output,
                    result,
                    failure,
                    retryEligible,
                    selection,
                    fanOut,
                    loop,
                    java.util.Optional.empty());
        }

        NodeCompleted(
                UUID eventId,
                merak.api.AttemptIdentity attempt,
                Values output,
                Values result,
                Throwable failure,
                boolean retryEligible,
                java.util.Optional<java.util.Set<String>> selection,
                java.util.Optional<merak.api.FanOutRequest> fanOut) {
            this(
                    eventId,
                    attempt,
                    output,
                    result,
                    failure,
                    retryEligible,
                    selection,
                    fanOut,
                    java.util.Optional.empty());
        }

        NodeCompleted(
                UUID eventId,
                merak.api.AttemptIdentity attempt,
                Values output,
                Values result,
                Throwable failure,
                boolean retryEligible,
                java.util.Optional<java.util.Set<String>> selection) {
            this(
                    eventId,
                    attempt,
                    output,
                    result,
                    failure,
                    retryEligible,
                    selection,
                    java.util.Optional.empty());
        }

        NodeCompleted(
                UUID eventId,
                merak.api.AttemptIdentity attempt,
                Values output,
                Values result,
                Throwable failure,
                boolean retryEligible) {
            this(
                    eventId,
                    attempt,
                    output,
                    result,
                    failure,
                    retryEligible,
                    java.util.Optional.empty());
        }

        NodeCompleted(
                UUID eventId,
                merak.api.AttemptIdentity attempt,
                Values output,
                Values result,
                Throwable failure) {
            this(eventId, attempt, output, result, failure, true);
        }
    }

    record NodeStopped(merak.api.AttemptIdentity attempt) implements JobCommand {}

    record StopKey(UUID leaseId, merak.api.AttemptIdentity attempt, int pipelineIndex) {}

    record EffectKey(merak.api.AttemptIdentity attempt, int pipelineIndex) {}

    record StopRecovered(
            StopKey key, UUID callId, merak.api.StopRecoveryStatus status, Throwable failure)
            implements JobCommand {}

    record RecoveredStopReady(UUID leaseId) implements JobCommand {}

    record StopBinding(merak.graph.TaskBinding binding, merak.api.StopRecoveryRequest request) {}

    record AttemptTimer(merak.api.AttemptIdentity attempt) implements JobCommand {}

    record NodeBudgetTimer(merak.api.NodeIdentity node) implements JobCommand {}

    record RetryReady(merak.api.AttemptIdentity attempt) implements JobCommand {}

    record RetryWait(DeadlineBudget delay, Throwable failure) {}

    record ReceiveEvent(
            merak.api.WaitEvent event, CompletableFuture<merak.api.EventReceipt> receipt)
            implements JobCommand {}

    record StateRequest(TaskStates.Request request) implements JobCommand {}

    record EventWaitTimer(merak.api.AttemptIdentity attempt, UUID waitId) implements JobCommand {}

    record RecoveryAuthorization(
            merak.graph.GraphEvolutionAuthorization authorization,
            merak.graph.GraphEvolutionAuthorization.Request request,
            java.util.function.LongSupplier remainingNanos) {}

    static final class TaskInstanceException extends IllegalStateException {
        private static final long serialVersionUID = 1L;

        TaskInstanceException() {
            super("Retry-enabled task factories must create a new instance for every attempt");
        }
    }

    interface NodeCommand {}

    record Execute(
            Map<String, Values> inputs,
            Values inherited,
            Map<String, Values> inputResults,
            Map<String, merak.api.InputOutcome> inputOutcomes,
            java.util.Optional<String> joinWinner)
            implements NodeCommand {}
}

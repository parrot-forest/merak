package merak.internal;

import akka.actor.typed.ActorRef;
import akka.actor.typed.Behavior;
import akka.actor.typed.PostStop;
import akka.actor.typed.javadsl.AbstractBehavior;
import akka.actor.typed.javadsl.ActorContext;
import akka.actor.typed.javadsl.Behaviors;
import akka.actor.typed.javadsl.Receive;
import akka.actor.typed.javadsl.TimerScheduler;
import merak.api.MerakJob;
import merak.api.MerakJobResult;
import merak.api.Task;
import merak.api.MerakTaskContext;
import merak.api.Values;
import merak.api.RunState;
import merak.api.RunSnapshot;
import merak.graph.ActorAgentGraph;

import java.time.Duration;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;

/** Actor protocol and execution machinery. Not a supported application API. */
public final class ExecutionActors {
    private static final long MAX_TIMER_SLICE_NANOS = Duration.ofDays(1).toNanos();

    private ExecutionActors() {}

    public interface Command {}

    public record Submit(
            UUID id,
            MerakJob job,
            long started,
            java.util.concurrent.atomic.AtomicReference<merak.api.RunIdentitySnapshot> identities,
            java.util.concurrent.atomic.AtomicReference<RunSnapshot> snapshot,
            NodeSnapshotIndex nodes,
            RunResources resources,
            Recovery recovery,
            DurableRunSession durability)
            implements Command {
        public Submit(
                UUID id,
                MerakJob job,
                long started,
                java.util.concurrent.atomic.AtomicReference<merak.api.RunIdentitySnapshot>
                        identities,
                java.util.concurrent.atomic.AtomicReference<RunSnapshot> snapshot,
                NodeSnapshotIndex nodes,
                RunResources resources,
                Recovery recovery) {
            this(id, job, started, identities, snapshot, nodes, resources, recovery, null);
        }

        public Submit(
                UUID id,
                MerakJob job,
                long started,
                java.util.concurrent.atomic.AtomicReference<merak.api.RunIdentitySnapshot>
                        identities,
                java.util.concurrent.atomic.AtomicReference<RunSnapshot> snapshot,
                NodeSnapshotIndex nodes,
                RunResources resources) {
            this(id, job, started, identities, snapshot, nodes, resources, null);
        }

        public Submit(UUID id, MerakJob job, long started) {
            this(
                    id,
                    job,
                    started,
                    new java.util.concurrent.atomic.AtomicReference<>(
                            merak.api.RunIdentitySnapshot.empty(id)));
        }

        public Submit(
                UUID id,
                MerakJob job,
                long started,
                java.util.concurrent.atomic.AtomicReference<merak.api.RunIdentitySnapshot>
                        identities) {
            this(
                    id,
                    job,
                    started,
                    identities,
                    new java.util.concurrent.atomic.AtomicReference<>(RunSnapshot.accepted(id)));
        }

        public Submit(
                UUID id,
                MerakJob job,
                long started,
                java.util.concurrent.atomic.AtomicReference<merak.api.RunIdentitySnapshot>
                        identities,
                java.util.concurrent.atomic.AtomicReference<RunSnapshot> snapshot) {
            this(id, job, started, identities, snapshot, new NodeSnapshotIndex());
        }

        public Submit(
                UUID id,
                MerakJob job,
                long started,
                java.util.concurrent.atomic.AtomicReference<merak.api.RunIdentitySnapshot>
                        identities,
                java.util.concurrent.atomic.AtomicReference<RunSnapshot> snapshot,
                NodeSnapshotIndex nodes) {
            this(id, job, started, identities, snapshot, nodes, null);
        }
    }

    public record Cancel(UUID id) implements Command {}

    public record Signal(
            UUID id, merak.api.WaitEvent event, CompletableFuture<merak.api.EventReceipt> receipt)
            implements Command {}

    public record Checkpoint(UUID id, CompletableFuture<Values> reply) implements Command {}

    public record Suspend(UUID id) implements Command {}

    public record Shutdown(CompletableFuture<Void> acknowledgement) implements Command {}

    private record Finished(UUID id, MerakJobResult result) implements Command {}

    private record Stopped(UUID id) implements Command {}

    private record Running(
            Submit submission,
            ActorRef<JobCommand> actor,
            WorkScope work,
            WorkScope compilation,
            MerakJobResult result) {
        void close() {
            compilation.close();
            work.close();
        }

        Running finished(MerakJobResult terminal) {
            return new Running(submission, actor, work, compilation, terminal);
        }
    }

    public static Behavior<Command> guardian(
            ThreadPoolExecutor workers, BiConsumer<UUID, MerakJobResult> completion) {
        return guardian(workers, completion, merak.MerakConfigurator.defaultConf());
    }

    public static Behavior<Command> guardian(
            ThreadPoolExecutor workers,
            BiConsumer<UUID, MerakJobResult> completion,
            merak.MerakConfigurator configuration) {
        return guardian(
                workers,
                completion,
                configuration,
                new java.util.concurrent.atomic.AtomicInteger());
    }

    public static Behavior<Command> guardian(
            ThreadPoolExecutor workers,
            BiConsumer<UUID, MerakJobResult> completion,
            merak.MerakConfigurator configuration,
            java.util.concurrent.atomic.AtomicInteger nodeActors) {
        return guardian(
                workers, completion, configuration, nodeActors, merak.metrics.Metrics.create());
    }

    public static Behavior<Command> guardian(
            ThreadPoolExecutor workers,
            BiConsumer<UUID, MerakJobResult> completion,
            merak.MerakConfigurator configuration,
            java.util.concurrent.atomic.AtomicInteger nodeActors,
            merak.metrics.Metrics metrics) {
        return guardian(workers, workers, completion, configuration, nodeActors, metrics);
    }

    static Behavior<Command> guardian(
            ThreadPoolExecutor workers,
            ThreadPoolExecutor compilers,
            BiConsumer<UUID, MerakJobResult> completion,
            merak.MerakConfigurator configuration,
            java.util.concurrent.atomic.AtomicInteger nodeActors,
            merak.metrics.Metrics metrics) {
        return guardian(
                workers,
                compilers,
                completion,
                configuration,
                nodeActors,
                metrics,
                new WorkCounters(),
                new WorkCounters());
    }

    static Behavior<Command> guardian(
            ThreadPoolExecutor workers,
            ThreadPoolExecutor compilers,
            BiConsumer<UUID, MerakJobResult> completion,
            merak.MerakConfigurator configuration,
            java.util.concurrent.atomic.AtomicInteger nodeActors,
            merak.metrics.Metrics metrics,
            WorkCounters workCounters,
            WorkCounters compilationCounters) {
        return guardian(
                workers,
                compilers,
                completion,
                configuration,
                nodeActors,
                metrics,
                workCounters,
                compilationCounters,
                null);
    }

    static Behavior<Command> guardian(
            ThreadPoolExecutor workers,
            ThreadPoolExecutor compilers,
            BiConsumer<UUID, MerakJobResult> completion,
            merak.MerakConfigurator configuration,
            java.util.concurrent.atomic.AtomicInteger nodeActors,
            merak.metrics.Metrics metrics,
            WorkCounters workCounters,
            WorkCounters compilationCounters,
            CancellationDispatcher cancellations) {
        return guardian(
                workers,
                compilers,
                completion,
                configuration,
                nodeActors,
                metrics,
                workCounters,
                compilationCounters,
                cancellations,
                new RuntimeResourceBudget(configuration));
    }

    static Behavior<Command> guardian(
            ThreadPoolExecutor workers,
            ThreadPoolExecutor compilers,
            BiConsumer<UUID, MerakJobResult> completion,
            merak.MerakConfigurator configuration,
            java.util.concurrent.atomic.AtomicInteger nodeActors,
            merak.metrics.Metrics metrics,
            WorkCounters workCounters,
            WorkCounters compilationCounters,
            CancellationDispatcher cancellations,
            RuntimeResourceBudget resources) {
        return guardian(
                workers,
                compilers,
                completion,
                configuration,
                nodeActors,
                metrics,
                workCounters,
                compilationCounters,
                cancellations,
                resources,
                merak.ExtensionRegistry.compatibilitySnapshot());
    }

    static Behavior<Command> guardian(
            ThreadPoolExecutor workers,
            ThreadPoolExecutor compilers,
            BiConsumer<UUID, MerakJobResult> completion,
            merak.MerakConfigurator configuration,
            java.util.concurrent.atomic.AtomicInteger nodeActors,
            merak.metrics.Metrics metrics,
            WorkCounters workCounters,
            WorkCounters compilationCounters,
            CancellationDispatcher cancellations,
            RuntimeResourceBudget resources,
            merak.ExtensionRegistry extensions) {
        return guardian(
                workers,
                compilers,
                completion,
                configuration,
                nodeActors,
                metrics,
                workCounters,
                compilationCounters,
                cancellations,
                resources,
                extensions,
                new AsyncContinuations(
                        configuration.maxMaterializedNodes(),
                        "merak-async-control-" + UUID.randomUUID()));
    }

    static Behavior<Command> guardian(
            ThreadPoolExecutor workers,
            ThreadPoolExecutor compilers,
            BiConsumer<UUID, MerakJobResult> completion,
            merak.MerakConfigurator configuration,
            java.util.concurrent.atomic.AtomicInteger nodeActors,
            merak.metrics.Metrics metrics,
            WorkCounters workCounters,
            WorkCounters compilationCounters,
            CancellationDispatcher cancellations,
            RuntimeResourceBudget resources,
            merak.ExtensionRegistry extensions,
            AsyncContinuations asynchronous) {
        return Behaviors.setup(
                context ->
                        new Guardian(
                                context,
                                workers,
                                compilers,
                                completion,
                                configuration,
                                nodeActors,
                                metrics,
                                workCounters,
                                compilationCounters,
                                cancellations,
                                resources,
                                extensions,
                                asynchronous));
    }

    private static final class Guardian extends AbstractBehavior<Command> {
        private final ThreadPoolExecutor workers;
        private final ThreadPoolExecutor compilers;
        private final WorkCounters workCounters, compilationCounters;
        private final CancellationDispatcher cancellations;
        private final AsyncContinuations asynchronous;
        private final RuntimeResourceBudget resources;
        private final merak.ExtensionRegistry extensions;
        private final BiConsumer<UUID, MerakJobResult> completion;
        private final merak.MerakConfigurator configuration;
        private final Map<UUID, Running> jobs = new HashMap<>();
        private final java.util.concurrent.atomic.AtomicInteger nodeActors;
        private final merak.metrics.Metrics metrics;
        private CompletableFuture<Void> shutdownAcknowledgement;

        private Guardian(
                ActorContext<Command> context,
                ThreadPoolExecutor workers,
                ThreadPoolExecutor compilers,
                BiConsumer<UUID, MerakJobResult> completion,
                merak.MerakConfigurator configuration,
                java.util.concurrent.atomic.AtomicInteger nodeActors,
                merak.metrics.Metrics metrics,
                WorkCounters workCounters,
                WorkCounters compilationCounters,
                CancellationDispatcher cancellations,
                RuntimeResourceBudget resources,
                merak.ExtensionRegistry extensions,
                AsyncContinuations asynchronous) {
            super(context);
            this.workers = workers;
            this.compilers = compilers;
            this.workCounters = workCounters;
            this.compilationCounters = compilationCounters;
            this.cancellations = cancellations;
            this.asynchronous = asynchronous;
            this.resources = resources;
            this.extensions = extensions;
            this.completion = completion;
            this.configuration = configuration;
            this.nodeActors = nodeActors;
            this.metrics = metrics;
        }

        @Override
        public Receive<Command> createReceive() {
            return newReceiveBuilder()
                    .onMessage(Submit.class, this::submit)
                    .onMessage(
                            Cancel.class,
                            message -> {
                                Running running = jobs.get(message.id());
                                if (running != null) running.actor().tell(CancelJob.INSTANCE);
                                return this;
                            })
                    .onMessage(
                            Suspend.class,
                            message -> {
                                var running = jobs.get(message.id());
                                if (running != null) running.actor().tell(SuspendJob.INSTANCE);
                                return this;
                            })
                    .onMessage(
                            Signal.class,
                            message -> {
                                var running = jobs.get(message.id());
                                if (running == null || running.result() != null)
                                    message.receipt()
                                            .complete(
                                                    new merak.api.EventReceipt(
                                                            message.event().eventId(),
                                                            merak.api.EventReceipt.Status
                                                                    .TERMINAL));
                                else
                                    running.actor()
                                            .tell(
                                                    new ReceiveEvent(
                                                            message.event(), message.receipt()));
                                return this;
                            })
                    .onMessage(
                            Checkpoint.class,
                            message -> {
                                var running = jobs.get(message.id());
                                if (running == null || running.result() != null)
                                    message.reply()
                                            .completeExceptionally(
                                                    new IllegalStateException("Run is not active"));
                                else running.actor().tell(new CaptureCheckpoint(message.reply()));
                                return this;
                            })
                    .onMessage(
                            Finished.class,
                            message -> {
                                Running running = jobs.get(message.id());
                                if (running != null && running.result() == null) {
                                    jobs.put(message.id(), running.finished(message.result()));
                                    running.close();
                                    getContext().stop(running.actor());
                                }
                                return this;
                            })
                    .onMessage(
                            Stopped.class,
                            message -> {
                                Running running = jobs.remove(message.id());
                                if (running != null) {
                                    running.close();
                                    running.submission().resources().close();
                                    resources.stopJobActor(message.id());
                                    completion.accept(
                                            message.id(),
                                            running.result() != null
                                                    ? running.result()
                                                    : terminal(
                                                            running.submission(),
                                                            MerakJobResult.Status.FAILED,
                                                            new IllegalStateException(
                                                                    "Job actor terminated")));
                                    acknowledgeShutdown();
                                }
                                return this;
                            })
                    .onMessage(
                            Shutdown.class,
                            message -> {
                                shutdownAcknowledgement = message.acknowledgement();
                                jobs.values()
                                        .forEach(
                                                running ->
                                                        running.actor().tell(CancelJob.INSTANCE));
                                acknowledgeShutdown();
                                return this;
                            })
                    .onSignal(
                            PostStop.class,
                            signal -> {
                                asynchronous.close();
                                return this;
                            })
                    .build();
        }

        private void acknowledgeShutdown() {
            if (shutdownAcknowledgement != null && jobs.isEmpty())
                shutdownAcknowledgement.complete(null);
        }

        private Behavior<Command> submit(Submit submission) {
            RunResources run =
                    submission.resources() == null
                            ? resources.run(submission.id())
                            : submission.resources();
            if (!run.ownedBy(resources) || !run.id().equals(submission.id())) {
                completion.accept(
                        submission.id(),
                        terminal(
                                submission,
                                MerakJobResult.Status.FAILED,
                                new IllegalArgumentException("Invalid run resource owner")));
                return this;
            }
            if (submission.recovery() != null) {
                var root = submission.recovery().scopes.get("/");
                var original = root == null ? null : root.execution;
                if (original == null
                        || !original.id().equals(submission.id())
                        || original.job() != submission.job()
                        || original.resources() != run
                        || original.nodes() != submission.nodes()
                        || original.identities() != submission.identities()
                        || original.snapshot() != submission.snapshot()) {
                    completion.accept(
                            submission.id(),
                            terminal(
                                    submission,
                                    MerakJobResult.Status.FAILED,
                                    new IllegalArgumentException("Invalid recovered run owner")));
                    return this;
                }
            }
            submission =
                    new Submit(
                            submission.id(),
                            submission.job(),
                            submission.started(),
                            submission.identities(),
                            submission.snapshot(),
                            submission.nodes(),
                            run,
                            submission.recovery(),
                            submission.durability());
            if (shutdownAcknowledgement != null) {
                run.close();
                completion.accept(
                        submission.id(),
                        terminal(
                                submission,
                                MerakJobResult.Status.CANCELLED,
                                new CancellationException("Engine closed")));
                return this;
            }
            WorkScope work =
                    new WorkScope(
                            workers,
                            workCounters,
                            cancellations,
                            asynchronous,
                            resources.operations());
            WorkScope compilation = new WorkScope(compilers, compilationCounters);
            ActorRef<Command> guardian = getContext().getSelf();
            boolean registered = false;
            try {
                if (submission.recovery() == null)
                    run.admitNodes(TaskGraphCompiler.knownNodeCount(submission.job()));
                resources.startJobActor(submission.id());
                registered = true;
                Submit accepted = submission;
                ActorRef<JobCommand> actor =
                        getContext()
                                .spawn(
                                        Behaviors.withTimers(
                                                timers ->
                                                        Behaviors.setup(
                                                                context -> {
                                                                    JobActor job =
                                                                            new JobActor(
                                                                                    context,
                                                                                    timers,
                                                                                    accepted,
                                                                                    work,
                                                                                    compilation,
                                                                                    guardian,
                                                                                    configuration,
                                                                                    nodeActors,
                                                                                    metrics,
                                                                                    extensions);
                                                                    job.start();
                                                                    return job;
                                                                })),
                                        "job-" + submission.id());
                jobs.put(submission.id(), new Running(submission, actor, work, compilation, null));
                getContext().watchWith(actor, new Stopped(submission.id()));
            } catch (RuntimeException e) {
                work.close();
                compilation.close();
                run.close();
                if (registered) resources.stopJobActor(submission.id());
                completion.accept(
                        submission.id(), terminal(submission, MerakJobResult.Status.FAILED, e));
            }
            return this;
        }
    }

    private static MerakJobResult terminal(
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

    private interface JobCommand {}

    private enum CancelJob implements JobCommand {
        INSTANCE
    }

    private enum SuspendJob implements JobCommand {
        INSTANCE
    }

    private enum DrainStoredMessages implements JobCommand {
        INSTANCE
    }

    private record Stored(
            UUID token,
            merak.store.StoredRun run,
            CommittedRunView.Frame view,
            java.util.List<merak.api.RunEvent> events,
            Throwable failure)
            implements JobCommand {}

    private record TaskStatesFinalized(
            UUID token,
            Map<String, merak.api.TaskStateSnapshot> expected,
            Map<String, Values> updates,
            Throwable failure)
            implements JobCommand {}

    private record EventChecked(
            UUID token, ReceiveEvent message, Boolean duplicate, Throwable failure)
            implements JobCommand {}

    private record StorageTimer(UUID token) implements JobCommand {}

    private enum Deadline implements JobCommand {
        INSTANCE
    }

    private enum ResourceAvailable implements JobCommand {
        INSTANCE
    }

    private record Compiled(MerakJob job, Throwable failure) implements JobCommand {}

    private record EvolutionCompiled(
            merak.api.AttemptIdentity attempt,
            UUID token,
            merak.graph.GraphEvolutionPolicy.Compiled compiled,
            merak.graph.GraphEvolutionPolicy.CompiledPatch patch,
            Throwable failure)
            implements JobCommand {}

    private record EvolutionAccessRequest(EvolutionChannel.Request request) implements JobCommand {}

    private record EvolutionHoldTimer(UUID leaseId) implements JobCommand {}

    private record EvolutionAdmissionTimer(merak.api.AttemptIdentity attempt, UUID token)
            implements JobCommand {}

    private record EvolutionAuthorized(
            merak.api.AttemptIdentity attempt, UUID token, UUID authorization, boolean allowed)
            implements JobCommand {}

    private record EvolutionAuthorizationTimer(
            merak.api.AttemptIdentity attempt, UUID token, UUID authorization)
            implements JobCommand {}

    private record CaptureCheckpoint(CompletableFuture<Values> reply) implements JobCommand {}

    private record DeferredCompletion(UUID eventId) implements JobCommand {}

    private record NodeStarted(merak.api.AttemptIdentity attempt) implements JobCommand {}

    private record NodeWaiting(merak.api.AttemptIdentity attempt, boolean waiting)
            implements JobCommand {}

    private record TaskMetadata(
            merak.api.AttemptIdentity attempt, TaskEventChannel.Delivery delivery)
            implements JobCommand {}

    private record ContinuationQueued(
            merak.api.AttemptIdentity attempt, ContinuationDeadline deadline)
            implements JobCommand {}

    private record ContinuationStarted(
            merak.api.AttemptIdentity attempt, ContinuationDeadline deadline)
            implements JobCommand {}

    private record ContinuationTimer(merak.api.AttemptIdentity attempt, UUID continuation)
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

    private record NodeStopped(merak.api.AttemptIdentity attempt) implements JobCommand {}

    private record StopKey(UUID leaseId, merak.api.AttemptIdentity attempt, int pipelineIndex) {}

    private record EffectKey(merak.api.AttemptIdentity attempt, int pipelineIndex) {}

    private record StopRecovered(
            StopKey key, UUID callId, merak.api.StopRecoveryStatus status, Throwable failure)
            implements JobCommand {}

    private record RecoveredStopReady(UUID leaseId) implements JobCommand {}

    private record StopBinding(
            merak.graph.TaskBinding binding, merak.api.StopRecoveryRequest request) {}

    private record AttemptTimer(merak.api.AttemptIdentity attempt) implements JobCommand {}

    private record NodeBudgetTimer(merak.api.NodeIdentity node) implements JobCommand {}

    private record RetryReady(merak.api.AttemptIdentity attempt) implements JobCommand {}

    private record RetryWait(DeadlineBudget delay, Throwable failure) {}

    private record ReceiveEvent(
            merak.api.WaitEvent event, CompletableFuture<merak.api.EventReceipt> receipt)
            implements JobCommand {}

    private record StateRequest(TaskStates.Request request) implements JobCommand {}

    private record EventWaitTimer(merak.api.AttemptIdentity attempt, UUID waitId)
            implements JobCommand {}

    public static final class Recovery {
        private DeadlineBudget budget;
        private long sourceEpoch;
        private java.time.Instant savedAt;
        private EvolutionOperations evolutionOperations;
        private EvolutionHolds evolutionHolds;
        private AttemptEffectCheckpoint.Image effects;
        private final Map<String, ScopeHistoryCheckpoint.Origin> effectScopes =
                new LinkedHashMap<>();
        private final Map<StopKey, StopBinding> stopBindings = new LinkedHashMap<>();
        private final Map<EffectKey, StopBinding> historicalBindings = new LinkedHashMap<>();
        private ScopeDefinitions.Image definitions;
        private final Map<String, JobActor.Scope> scopes = new LinkedHashMap<>();
        private final Map<merak.api.AttemptIdentity, JobActor.ChildControl> controls =
                new LinkedHashMap<>();
        private final Map<merak.api.AttemptIdentity, ExecutionCoordinator.Activation> activations =
                new LinkedHashMap<>();
        private final Map<merak.api.AttemptIdentity, AttemptDeadline> attempts =
                new LinkedHashMap<>();
        private final Map<merak.api.NodeIdentity, DeadlineBudget> retryBudgets =
                new LinkedHashMap<>();
        private final Map<merak.api.AttemptIdentity, RetryWait> retries = new LinkedHashMap<>();
        private final Map<merak.api.AttemptIdentity, ContinuationDeadline> continuations =
                new LinkedHashMap<>();
        private final Map<merak.api.AttemptIdentity, JobActor.EventWaiting> waits =
                new LinkedHashMap<>();
        private final Map<UUID, NodeCompleted> pending = new LinkedHashMap<>();
        private int cursor;

        private Recovery() {}

        private void releaseTransferredState() {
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

    static Submit restoreSubmission(
            Submit fresh,
            Values checkpoint,
            long ownerEpoch,
            merak.MerakConfigurator configuration) {
        return restoreSubmission(fresh, checkpoint, ownerEpoch, configuration, ignored -> {});
    }

    record RecoveryAuthorization(
            merak.graph.GraphEvolutionAuthorization authorization,
            merak.graph.GraphEvolutionAuthorization.Request request,
            java.util.function.LongSupplier remainingNanos) {}

    static Submit restoreSubmission(
            Submit fresh,
            Values checkpoint,
            long ownerEpoch,
            merak.MerakConfigurator configuration,
            java.util.function.Consumer<List<RecoveryAuthorization>> authorize) {
        return JobActor.restoreSubmission(fresh, checkpoint, ownerEpoch, configuration, authorize);
    }

    private static final class TaskInstanceException extends IllegalStateException {
        private static final long serialVersionUID = 1L;

        TaskInstanceException() {
            super("Retry-enabled task factories must create a new instance for every attempt");
        }
    }

    private static final class JobActor extends AbstractBehavior<JobCommand> {
        private final Submit submission;
        private final WorkScope work;
        private final WorkScope compilation;
        private final DeadlineBudget budget;
        private final ActorRef<Command> guardian;
        private final TimerScheduler<JobCommand> timers;
        private final merak.MerakConfigurator configuration;
        private final Map<merak.api.NodeIdentity, ActorRef<NodeCommand>> nodes =
                new LinkedHashMap<>();
        private final Map<merak.api.AttemptIdentity, RuntimeResourceBudget.Lease> leases =
                new HashMap<>();
        private final DispatchGate dispatchGate = new DispatchGate();
        private final Map<merak.api.AttemptIdentity, DispatchGate.Lease> dispatchLeases =
                new HashMap<>();

        private record StopLineage(merak.api.AttemptIdentity parent, StopLineage outer) {
            boolean contains(merak.api.AttemptIdentity attempt) {
                for (var current = this; current != null; current = current.outer())
                    if (current.parent().node().equals(attempt.node())
                            && current.parent().number() <= attempt.number()) return true;
                return false;
            }
        }

        // Closed scopes and previous retries may still own an unconfirmed SDK call.
        private record StoppableAttempt(
                DispatchGate.Lease lease,
                boolean permitted,
                StopLineage ancestors,
                List<StopRecoveryCheckpoint.Binding> recoveryBindings) {
            boolean discardable() {
                return (permitted || lease.state() == DispatchGate.State.REVOKED)
                        && lease.stopProof().confirmed();
            }
        }

        private final Map<merak.api.AttemptIdentity, StoppableAttempt> stopRecords =
                new LinkedHashMap<>();
        private final Map<merak.api.AttemptIdentity, AttemptEffectCheckpoint.Entry>
                historicalEffects = new LinkedHashMap<>();
        private final Map<merak.api.NodeIdentity, Long> unknownEffects = new LinkedHashMap<>();
        private final Map<String, ScopeHistoryCheckpoint.Origin> effectScopes =
                new LinkedHashMap<>();
        private final Map<merak.api.AttemptIdentity, Values> effectViews = new LinkedHashMap<>();
        private final Map<EffectKey, StopBinding> historicalBindings = new LinkedHashMap<>();
        private boolean stopTracking;
        private final Map<merak.api.AttemptIdentity, AttemptDeadline> attemptDeadlines =
                new HashMap<>();
        private final Map<merak.api.AttemptIdentity, ContinuationDeadline> continuationDeadlines =
                new HashMap<>();
        private final Map<merak.api.AttemptIdentity, RetryWait> retryWaits = new HashMap<>();
        private final Map<merak.api.NodeIdentity, DeadlineBudget> retryBudgets = new HashMap<>();
        private final Map<merak.api.AttemptIdentity, ExecutionCoordinator.Activation> activations =
                new HashMap<>();
        private final java.util.Set<merak.api.AttemptIdentity> suspendedActors =
                new java.util.HashSet<>();
        private final java.util.ArrayDeque<ExecutionCoordinator.Activation> recoveryDispatch =
                new java.util.ArrayDeque<>();
        private final Map<String, Scope> scopes = new LinkedHashMap<>();
        private final Map<merak.api.AttemptIdentity, ChildControl> childControls =
                new LinkedHashMap<>();
        private EvolutionOperations evolutionOperations = new EvolutionOperations();
        private final Map<UUID, EvolutionExecution> revokingPatches = new LinkedHashMap<>();
        private EvolutionHolds evolutionHolds = new EvolutionHolds();

        private record StoppingPreparation(
                EvolutionChannel.Request request,
                merak.api.PreparedEvolution prepared,
                Map<merak.api.AttemptIdentity, DispatchGate.Lease> targets,
                Map<merak.api.AttemptIdentity, HoldCheckpoint.StopProof> archivedProofs,
                Map<merak.api.AttemptIdentity, StopRecoveryCheckpoint.Target> historicalPending,
                Map<merak.api.AttemptIdentity, RevokedDispatchCheckpoint.Target>
                        historicalRevocations) {}

        private final Map<UUID, StoppingPreparation> stoppingPreparations = new LinkedHashMap<>();
        private boolean deferStopEffects;

        private record StopCall(UUID token, StopRecoveryCall call) {}

        private static final class RecoveredStopping {
            final merak.api.PreparedEvolution prepared;
            final Map<StopKey, StopBinding> bindings = new LinkedHashMap<>();
            final Map<StopKey, StopCall> calls = new LinkedHashMap<>();
            final Set<StopKey> resolved = new java.util.HashSet<>();
            final List<EvolutionChannel.Request> waiters = new java.util.ArrayList<>();

            RecoveredStopping(merak.api.PreparedEvolution prepared) {
                this.prepared = prepared;
            }
        }

        private final Map<UUID, RecoveredStopping> recoveredStopping = new LinkedHashMap<>();
        private final Map<merak.api.AttemptIdentity, UUID> stoppingAttempts = new HashMap<>();
        private EvolutionBudget evolutionBudget;
        private Boolean scopeHistoryRequired;
        private final Map<merak.api.AttemptIdentity, EventWaiting> eventWaits =
                new LinkedHashMap<>();
        private final Map<UUID, ReceiveEvent> recoveryEvents = new LinkedHashMap<>();
        private final Set<CompletableFuture<merak.api.EventReceipt>> recoveryReceipts =
                java.util.concurrent.ConcurrentHashMap.newKeySet();
        private final Map<UUID, NodeCompleted> pendingCompletions = new LinkedHashMap<>();
        private final java.util.Set<CompletableFuture<Values>> checkpointReplies =
                java.util.concurrent.ConcurrentHashMap.newKeySet();
        private final java.util.ArrayDeque<JobCommand> storedMessages =
                new java.util.ArrayDeque<>();
        private final java.util.List<Runnable> afterCommit = new java.util.ArrayList<>(),
                dispatchAfterCommit = new java.util.ArrayList<>();
        private final java.util.Set<UUID> receivedEvents = new java.util.LinkedHashSet<>();
        private final java.util.Set<CompletableFuture<merak.api.EventReceipt>> durableReceipts =
                new java.util.HashSet<>();
        private final java.util.Set<CompletableFuture<EvolutionChannel.Response>>
                durableEvolutionReplies = java.util.concurrent.ConcurrentHashMap.newKeySet();
        private UUID storageToken;
        private boolean cancellationRequested,
                suspensionRequested,
                storageFailed,
                scheduleAfterInitialCommit,
                storageRead;
        private merak.api.DurabilityException storageError;
        private long committedRevision = -1, committedTransitions = -1;
        private long taskStateChanges, committedTaskStateChanges = -1;
        private MerakJobResult pendingTerminal;
        private Receive<JobCommand> ordinaryReceive;

        private record EventWaiting(
                NodeCompleted staged,
                merak.api.WaitSnapshot snapshot,
                DeadlineBudget deadline,
                Runnable release) {}

        private int scopeCursor;

        private static final class Scope {
            final String path;
            final int depth, depthLimit;
            final ExecutionCoordinator coordinator;
            final Submit execution;
            final ChildControl parent;
            final FanOutState.Child child;
            final StopLineage stopLineage;

            Scope(
                    String path,
                    int depth,
                    int depthLimit,
                    ExecutionCoordinator coordinator,
                    Submit execution,
                    ChildControl parent,
                    FanOutState.Child child) {
                this.path = path;
                this.depth = depth;
                this.depthLimit = depthLimit;
                this.coordinator = coordinator;
                this.execution = execution;
                this.parent = parent;
                this.child = child;
                stopLineage = parent == null ? null : parent.stopLineage;
            }

            ActorAgentGraph graph() {
                return coordinator.graph();
            }
        }

        private abstract static class ChildControl {
            final Scope owner;
            final NodeCompleted staged;
            final StopLineage stopLineage;
            final java.util.Set<String> activePaths = new java.util.LinkedHashSet<>();
            boolean metricsFinished;

            ChildControl(Scope owner, NodeCompleted staged) {
                this.owner = owner;
                this.staged = staged;
                stopLineage = new StopLineage(staged.attempt(), owner.stopLineage);
            }
        }

        private static final class Expansion extends ChildControl {
            final merak.graph.FanOutDefinition definition;
            final FanOutState state;
            Throwable firstFailure;

            Expansion(
                    Scope owner,
                    NodeCompleted staged,
                    merak.graph.FanOutDefinition definition,
                    FanOutState state) {
                super(owner, staged);
                this.definition = definition;
                this.state = state;
            }
        }

        private static final class LoopExecution extends ChildControl {
            final merak.graph.LoopDefinition definition;
            final LoopState state;

            LoopExecution(
                    Scope owner,
                    NodeCompleted staged,
                    merak.graph.LoopDefinition definition,
                    LoopState state) {
                super(owner, staged);
                this.definition = definition;
                this.state = state;
            }
        }

        private static final class EvolutionExecution extends ChildControl {
            final UUID token = UUID.randomUUID();
            final merak.graph.GraphEvolutionPolicy policy;
            final merak.api.GraphEvolutionRequest request;
            final EvolutionOperations.Entry operation;
            final boolean leader;
            long sourceRevision;
            java.util.Set<String> retiredRegions = java.util.Set.of();
            merak.graph.GraphEvolutionPolicy.Compiled compiled;
            merak.graph.GraphEvolutionPolicy.CompiledPatch pendingPatch;
            merak.api.PreparedEvolution dispatchHold;
            Map<merak.api.AttemptIdentity, DispatchGate.Lease> revokedDispatches = Map.of();
            RunResources.ExpansionReservation nodeReservation;
            java.util.concurrent.Future<?> compilationTask;
            java.util.concurrent.Future<?> authorizationTask;
            UUID authorizationToken;
            merak.graph.GraphEvolutionAuthorization.Stage authorizationStage;
            DeadlineBudget authorizationDeadline;
            EvolutionCompiled authorizedCandidate;
            java.time.Instant approvalDeadline;
            String approvalHash;
            merak.api.WaitSnapshot approvalBinding;
            boolean awaitingApproval;
            boolean recoveryAuthorizationRequired, pendingRecovery;
            UUID restoredHoldIssue, restoredHoldToken;
            EvolutionControlCheckpoint.Dispatch restoredDispatch;
            boolean recoverDispatchRevocation;

            UUID holdId() {
                return dispatchHold != null
                        ? dispatchHold.leaseId()
                        : restoredHoldToken != null ? restoredHoldToken : request.holdId();
            }

            EvolutionExecution(
                    Scope owner,
                    NodeCompleted staged,
                    merak.graph.GraphEvolutionPolicy policy,
                    EvolutionOperations.Entry operation,
                    boolean leader) {
                this(
                        owner,
                        staged,
                        policy,
                        operation,
                        leader,
                        owner.coordinator.topologyRevision());
            }

            EvolutionExecution(
                    Scope owner,
                    NodeCompleted staged,
                    merak.graph.GraphEvolutionPolicy policy,
                    EvolutionOperations.Entry operation,
                    boolean leader,
                    long sourceRevision) {
                super(owner, staged);
                this.policy = policy;
                request = staged.evolution().orElseThrow();
                this.operation = operation;
                this.leader = leader;
                this.sourceRevision = sourceRevision;
            }
        }

        private final AtomicBoolean wakeQueued = new AtomicBoolean();
        private ExecutionCoordinator coordinator;
        private Submit execution;
        private final java.util.concurrent.atomic.AtomicInteger nodeActors;
        private final merak.metrics.Metrics metrics;
        private final DiagnosticLog diagnostics;
        private final merak.ExtensionRegistry extensions;
        private int nextNodeNumber;

        private JobActor(
                ActorContext<JobCommand> context,
                TimerScheduler<JobCommand> timers,
                Submit submission,
                WorkScope work,
                WorkScope compilation,
                ActorRef<Command> guardian,
                merak.MerakConfigurator configuration,
                java.util.concurrent.atomic.AtomicInteger nodeActors,
                merak.metrics.Metrics metrics,
                merak.ExtensionRegistry extensions) {
            super(context);
            this.timers = timers;
            this.submission = submission;
            this.work = work;
            this.compilation = compilation;
            this.budget =
                    submission.recovery() == null
                            ? new DeadlineBudget(submission.started(), submission.job().timeout())
                            : submission.recovery().budget;
            this.guardian = guardian;
            this.configuration = configuration;
            this.nodeActors = nodeActors;
            this.metrics = metrics;
            this.diagnostics = new DiagnosticLog(submission.id(), metrics);
            this.extensions = extensions;
            if (submission.recovery() != null) {
                var recovered = submission.recovery();
                scopes.putAll(recovered.scopes);
                childControls.putAll(recovered.controls);
                activations.putAll(recovered.activations);
                attemptDeadlines.putAll(recovered.attempts);
                retryBudgets.putAll(recovered.retryBudgets);
                retryWaits.putAll(recovered.retries);
                continuationDeadlines.putAll(recovered.continuations);
                eventWaits.putAll(recovered.waits);
                pendingCompletions.putAll(recovered.pending);
                scopeCursor = recovered.cursor;
                coordinator = scopes.get("/").coordinator;
                execution = scopes.get("/").execution;
                if (recovered.evolutionOperations != null) {
                    evolutionOperations = recovered.evolutionOperations;
                    evolutionBudget = submission.resources().evolutionBudget();
                }
                if (recovered.evolutionHolds != null) evolutionHolds = recovered.evolutionHolds;
                for (var control : childControls.values())
                    if (control instanceof EvolutionExecution evolution
                            && evolution.dispatchHold != null)
                        revokingPatches.put(evolution.dispatchHold.leaseId(), evolution);
                if (recovered.effects != null) {
                    historicalEffects.putAll(recovered.effects.entries());
                    unknownEffects.putAll(recovered.effects.unknownThrough());
                    effectScopes.putAll(recovered.effectScopes);
                    historicalBindings.putAll(recovered.historicalBindings);
                    recovered.historicalBindings.clear();
                    recovered.effects = null;
                    stopTracking = true;
                }
                for (var hold : evolutionHolds.stoppingHolds()) {
                    if (evolutionHolds.dispatch(hold.leaseId())) {
                        hold.stoppedAttempts()
                                .values()
                                .forEach(attempt -> stoppingAttempts.put(attempt, hold.leaseId()));
                        continue;
                    }
                    var stopping = new RecoveredStopping(hold);
                    recovered.stopBindings.forEach(
                            (key, binding) -> {
                                if (key.leaseId().equals(hold.leaseId()))
                                    stopping.bindings.put(key, binding);
                            });
                    recoveredStopping.put(hold.leaseId(), stopping);
                    hold.stoppedAttempts()
                            .values()
                            .forEach(attempt -> stoppingAttempts.put(attempt, hold.leaseId()));
                }
                // Recovery is a handoff container; retaining its old scopes pins closed executable
                // graphs.
                recovered.releaseTransferredState();
            }
        }

        private void start() {
            if (submission.recovery() != null) {
                startRecovered();
                if (submission.durability() != null) persistBoundary();
                return;
            }
            if (submission.durability() != null) {
                transition(RunState.COMPILING);
                getContext().getSelf().tell(new Compiled(submission.job(), null));
                return;
            }
            if (expireIfNeeded()) return;
            if (budget.limited()) scheduleDeadline(budget.remainingNanos());
            transition(RunState.COMPILING);
            ActorRef<JobCommand> recipient = getContext().getSelf();
            try {
                compilation.submit(
                        () -> {
                            long started = System.nanoTime();
                            MerakJob compiled = null;
                            Throwable failure = null;
                            try (var scope =
                                    DiagnosticScope.enter(submission.id(), "compilation")) {
                                compiled =
                                        TaskGraphCompiler.compile(
                                                submission.job(),
                                                configuration,
                                                submission.resources()::admitNodes,
                                                extensions);
                                submission.resources().admitNodes(compiled.graph().nodes().size());
                            } catch (Throwable cause) {
                                failure = cause;
                                compiled = null;
                            }
                            metrics.onCompilation(System.nanoTime() - started, failure == null);
                            recipient.tell(new Compiled(compiled, failure));
                        });
            } catch (RuntimeException | Error failure) {
                if (failure instanceof java.util.concurrent.RejectedExecutionException)
                    metrics.onRejected();
                finish(MerakJobResult.Status.FAILED, failure);
            }
        }

        private boolean terminal() {
            return submission.snapshot().get().state().terminal();
        }

        private boolean transition(RunState state) {
            boolean changed = RunLifecycle.move(submission.snapshot(), state);
            if (changed) submission.nodes().runState(submission.snapshot().get());
            return changed;
        }

        private boolean expireIfNeeded() {
            if (terminal()) return true;
            if (!budget.expired()) return false;
            finish(MerakJobResult.Status.TIMED_OUT, new TimeoutException("Job deadline exceeded"));
            return true;
        }

        private void finish(MerakJobResult.Status status, Throwable cause) {
            if (terminal()) return;
            if (coordinator != null) coordinator.terminate(status, cause).ifPresent(this::publish);
            else
                publish(new ExecutionCoordinator.Terminal(status, cause, Map.of(), Values.empty()));
        }

        private void scheduleDeadline(long remaining) {
            // Akka单个定时器有最大tick范围，长预算分段唤醒，始终复核同一总deadline。
            timers.startSingleTimer(
                    Deadline.INSTANCE,
                    Duration.ofNanos(Math.min(remaining, MAX_TIMER_SLICE_NANOS)));
        }

        private void scheduleReady() {
            if (expireIfNeeded()) return;
            for (var scope : List.copyOf(scopes.values()))
                for (var id : scope.coordinator.completedBarriers()) releaseEvolutionHold(id);
            if (coordinator.isFinished()) return;
            refreshEventWaitState();
            // worker宽度加有限的队列份额；极小共享队列不预占，宽图也不能独占全部backlog。
            long window =
                    (long) configuration.workerThreads()
                            + Math.min(
                                    configuration.workerThreads(),
                                    configuration.queueCapacity() / configuration.maxActiveJobs());
            ActorRef<JobCommand> parent = getContext().getSelf();
            int pendingDispatches = recoveryDispatch.size();
            while (pendingDispatches-- > 0 && !recoveryDispatch.isEmpty()) {
                var activation = recoveryDispatch.peek();
                var scope = scope(activation.attempt());
                if (scope == null || !activations.containsKey(activation.attempt())) {
                    recoveryDispatch.remove();
                    continue;
                }
                if (!recoveryAuthorized(scope)) {
                    recoveryDispatch.addLast(recoveryDispatch.removeFirst());
                    continue;
                }
                long working = authorizedWorkingCount(scopes.values());
                var state = scope.coordinator.nodeSnapshot(activation.node().id()).state();
                if (state == merak.api.NodeState.ASYNC_WAIT && working >= window) return;
                RuntimeResourceBudget.Lease lease;
                try {
                    lease =
                            submission
                                    .resources()
                                    .acquire(
                                            () -> {
                                                if (wakeQueued.compareAndSet(false, true))
                                                    parent.tell(ResourceAvailable.INSTANCE);
                                            });
                } catch (RuntimeException failure) {
                    finish(MerakJobResult.Status.FAILED, failure);
                    return;
                }
                if (lease == null) return;
                recoveryDispatch.remove();
                leases.put(activation.attempt(), lease);
                if (state == merak.api.NodeState.ASYNC_WAIT)
                    scope.coordinator.waiting(activation.attempt(), merak.api.NodeState.RUNNING);
                var clock = attemptDeadlines.get(activation.attempt());
                if (!prepareDispatch(scope, activation, clock, true)) return;
            }
            // Dispatch only queues actor work; scope membership changes on later owner messages.
            var candidates = new java.util.ArrayList<>(scopes.values());
            for (; ; ) {
                Scope selected = null;
                long allowance = 0;
                long working = authorizedWorkingCount(candidates);
                for (int offset = 0; offset < candidates.size(); offset++) {
                    int index = Math.floorMod(scopeCursor + offset, candidates.size());
                    var scope = candidates.get(index);
                    if (!recoveryAuthorized(scope)) continue;
                    long available = window - working + scope.coordinator.workingCount();
                    if (scope.coordinator.hasReady(available)) {
                        selected = scope;
                        allowance = available;
                        scopeCursor = (index + 1) % candidates.size();
                        break;
                    }
                }
                if (selected == null) break;
                Scope scope = selected;
                RuntimeResourceBudget.Lease lease;
                try {
                    lease =
                            submission
                                    .resources()
                                    .acquire(
                                            () -> {
                                                if (wakeQueued.compareAndSet(false, true))
                                                    parent.tell(ResourceAvailable.INSTANCE);
                                            });
                } catch (RuntimeException failure) {
                    finish(MerakJobResult.Status.FAILED, failure);
                    return;
                }
                if (lease == null) return;
                try {
                    submission.resources().admitAttempt();
                } catch (RuntimeException failure) {
                    lease.close();
                    finish(MerakJobResult.Status.FAILED, failure);
                    return;
                }
                var activation = scope.coordinator.takeReady(allowance, 1).get(0);
                activations.put(activation.attempt(), activation);
                leases.put(activation.attempt(), lease);
                ActorAgentGraph.Node node = activation.node();
                long queuedAt = System.nanoTime();
                var retryBudget =
                        retryBudgets.computeIfAbsent(
                                activation.attempt().node(),
                                ignored ->
                                        new DeadlineBudget(
                                                queuedAt,
                                                node.executionPolicy().retry().maxElapsed()));
                var attemptDeadline =
                        new AttemptDeadline(
                                activation.attempt(),
                                node.executionPolicy(),
                                queuedAt,
                                retryBudget);
                attemptDeadlines.put(activation.attempt(), attemptDeadline);
                scheduleNodeBudget(activation.attempt().node());
                if (!prepareDispatch(scope, activation, attemptDeadline, false)) return;
            }
            submission.resources().stopWaiting();
            refreshEventWaitState();
        }

        private boolean prepareDispatch(
                Scope scope,
                ExecutionCoordinator.Activation activation,
                AttemptDeadline clock,
                boolean recovering) {
            var node = activation.node();
            var dispatchLease =
                    dispatchLeases.computeIfAbsent(activation.attempt(), dispatchGate::issue);
            if (stopTracking) {
                historicalEffects
                        .entrySet()
                        .removeIf(
                                entry ->
                                        entry.getValue().confirmed()
                                                && CheckpointValues.owned(
                                                                entry.getKey(),
                                                                activation.attempt().ownerEpoch())
                                                        .equals(activation.attempt()));
                var attempts = new java.util.HashSet<>(historicalEffects.keySet());
                attempts.addAll(stopRecords.keySet());
                attempts.add(activation.attempt());
                try {
                    submission
                            .resources()
                            .resizeRecoveryRecords(
                                    AttemptEffectCheckpoint.recoveryRecords(attempts));
                } catch (java.util.concurrent.RejectedExecutionException failure) {
                    finish(
                            MerakJobResult.Status.FAILED,
                            new merak.api.GraphEvolutionException(
                                    merak.api.GraphEvolutionException.Reason.LIMIT));
                    return false;
                }
                stopRecords.put(
                        activation.attempt(),
                        new StoppableAttempt(
                                dispatchLease,
                                stoppableDefinition(node),
                                scope.stopLineage,
                                StopRecoveryCheckpoint.bindings(node)));
                if (recovering && submission.durability() != null)
                    scope.coordinator.frameworkEvent(
                            activation.attempt(),
                            new merak.api.TaskEvent(
                                    "merak.dispatch",
                                    "DISPATCH_ADMITTED",
                                    Values.of("recovering", true)));
            }
            if (submission.durability() == null) dispatch(scope, activation, clock, recovering);
            else dispatchAfterCommit.add(() -> dispatch(scope, activation, clock, recovering));
            return true;
        }

        private void dispatch(
                Scope scope,
                ExecutionCoordinator.Activation activation,
                AttemptDeadline attemptDeadline,
                boolean recovering) {
            if (terminal() || !activations.containsKey(activation.attempt())) return;
            var node = activation.node();
            var parent = getContext().getSelf();
            ActorRef<NodeCommand> actor;
            var dispatchLease =
                    java.util.Objects.requireNonNull(
                            dispatchLeases.get(activation.attempt()), "Unprepared dispatch");
            try {
                actor =
                        getContext()
                                .spawn(
                                        Behaviors.setup(
                                                context ->
                                                        new NodeActor(
                                                                context,
                                                                scope.execution,
                                                                node,
                                                                activation.attempt(),
                                                                attemptDeadline,
                                                                dispatchLease,
                                                                work,
                                                                parent,
                                                                configuration,
                                                                nodeActors,
                                                                metrics,
                                                                diagnostics,
                                                                extensions,
                                                                submission.durability() != null,
                                                                recovering)),
                                        "node-" + nextNodeNumber++);
            } catch (RuntimeException failure) {
                var lease = leases.remove(activation.attempt());
                if (lease != null) lease.close();
                finish(MerakJobResult.Status.FAILED, failure);
                return;
            }
            nodes.put(activation.attempt().node(), actor);
            getContext().watchWith(actor, new NodeStopped(activation.attempt()));
            actor.tell(
                    new Execute(
                            activation.inputs(),
                            activation.inherited(),
                            activation.inputResults(),
                            activation.inputOutcomes(),
                            activation.joinWinner()));
            scheduleAttemptTimer(activation.attempt());
        }

        private void scheduleAttemptTimer(merak.api.AttemptIdentity attempt) {
            var clock = attemptDeadlines.get(attempt);
            if (clock == null) return;
            long remaining = clock.remaining(System.nanoTime());
            if (remaining != Long.MAX_VALUE)
                timers.startSingleTimer(
                        new AttemptTimer(attempt),
                        Duration.ofNanos(Math.max(1, Math.min(remaining, MAX_TIMER_SLICE_NANOS))));
        }

        private void scheduleNodeBudget(merak.api.NodeIdentity node) {
            var clock = retryBudgets.get(node);
            if (clock != null && clock.limited())
                timers.startSingleTimer(
                        new NodeBudgetTimer(node),
                        Duration.ofNanos(
                                Math.max(
                                        1,
                                        Math.min(clock.remainingNanos(), MAX_TIMER_SLICE_NANOS))));
        }

        private static merak.graph.RetryPolicy.FailureKind failureKind(Throwable failure) {
            if (failure instanceof CheckpointFailure restored)
                return restored.retryKind.orElse(null);
            if (!(failure instanceof Exception)
                    || failure instanceof CancellationException
                    || failure instanceof InterruptedException
                    || failure instanceof TaskInstanceException
                    || failure instanceof NullTaskFactoryResult
                    || failure instanceof merak.api.InvalidBranchSelectionException
                    || failure instanceof merak.api.InvalidFanOutRequestException
                    || failure instanceof merak.api.InvalidLoopRequestException
                    || failure instanceof merak.api.LoopLimitExceededException
                    || failure instanceof merak.api.InvalidWaitRequestException
                    || failure instanceof merak.api.UncertainAsyncOperationException
                    || failure instanceof java.util.concurrent.RejectedExecutionException)
                return null;
            if (failure instanceof merak.api.AttemptTimeoutException timeout) {
                if (timeout.phase() == merak.api.AttemptTimeoutException.Phase.RETRY_BUDGET)
                    return null;
                if (timeout.phase() == merak.api.AttemptTimeoutException.Phase.QUEUE
                        || timeout.phase()
                                == merak.api.AttemptTimeoutException.Phase.CONTINUATION_QUEUE)
                    return merak.graph.RetryPolicy.FailureKind.QUEUE_TIMEOUT;
            }
            if (failure instanceof TimeoutException)
                return merak.graph.RetryPolicy.FailureKind.TIMEOUT;
            if (failure instanceof merak.api.RetryableTaskException)
                return merak.graph.RetryPolicy.FailureKind.TRANSIENT;
            return merak.graph.RetryPolicy.FailureKind.FAILURE;
        }

        private boolean shouldRetry(NodeCompleted message) {
            var kind = failureKind(message.failure());
            var scope = scope(message.attempt());
            if (scope == null) return false;
            var node = scope.graph().nodes().get(message.attempt().node().nodeId());
            if (node == null || kind == null || !message.retryEligible()) return false;
            var policy = node.executionPolicy().retry();
            if (!policy.enabled()
                    || message.attempt().number() >= policy.maxAttempts()
                    || !policy.retryOn().contains(kind)) return false;
            long delay =
                    policy.delayNanos(
                            message.attempt().number(),
                            java.util.concurrent.ThreadLocalRandom.current().nextDouble());
            var retryBudget = retryBudgets.get(message.attempt().node());
            if (retryBudget == null
                    || retryBudget.remainingNanos() <= delay
                    || budget.remainingNanos() <= delay) return false;
            var transition =
                    scope.coordinator.retry(
                            message.eventId(),
                            message.attempt(),
                            CheckpointFailure.timeout(message.failure())
                                    ? merak.api.AttemptState.TIMED_OUT
                                    : merak.api.AttemptState.FAILED);
            if (!transition.accepted()) return true;
            stopAttempt(message.attempt());
            retryWaits.put(
                    message.attempt(),
                    new RetryWait(
                            new DeadlineBudget(
                                    System.nanoTime(), Duration.ofNanos(Math.max(1, delay))),
                            message.failure()));
            timers.startSingleTimer(
                    new RetryReady(message.attempt()),
                    Duration.ofNanos(Math.max(1, Math.min(delay, MAX_TIMER_SLICE_NANOS))));
            return true;
        }

        private void stopAttempt(merak.api.AttemptIdentity attempt) {
            cancelEventWait(attempt, merak.api.WaitSnapshot.Phase.CANCELLED);
            cancelExpansion(attempt);
            activations.remove(attempt);
            releaseEvolutionHolds(attempt);
            var dispatchLease = dispatchLeases.remove(attempt);
            if (dispatchLease != null) dispatchLease.revoke();
            timers.cancel(new AttemptTimer(attempt));
            attemptDeadlines.remove(attempt);
            var queued = continuationDeadlines.remove(attempt);
            if (queued != null) {
                runStopEffect(queued::cancel);
                timers.cancel(new ContinuationTimer(attempt, queued.id()));
            }
            ActorRef<NodeCommand> actor = nodes.remove(attempt.node());
            if (actor != null) runStopEffect(() -> getContext().stop(actor));
        }

        private void runStopEffect(Runnable effect) {
            if (deferStopEffects) dispatchAfterCommit.add(effect);
            else effect.run();
        }

        private void completed(NodeCompleted message) {
            if (expireIfNeeded() || coordinator == null) return;
            if (stoppingAttempts.containsKey(message.attempt())) return;
            var scope = scope(message.attempt());
            if (scope == null) {
                coordinator.rejected(merak.api.CompletionRejection.WRONG_NODE_INSTANCE);
                return;
            }
            var invalid =
                    scope.coordinator.completionRejection(message.eventId(), message.attempt());
            if (invalid != null) {
                scope.coordinator.rejected(invalid);
                return;
            }
            if (message.failure() != null)
                cancelEventWait(
                        message.attempt(),
                        message.failure() instanceof java.util.concurrent.TimeoutException
                                ? merak.api.WaitSnapshot.Phase.TIMED_OUT
                                : merak.api.WaitSnapshot.Phase.FAILED);
            if (message.failure() == null
                    && (message.fanOut().isPresent()
                            || message.loop().isPresent()
                            || message.waitForEvent().isPresent()
                            || message.evolution().isPresent())) {
                completeControl(scope, message);
                return;
            }
            if (message.failure() != null && shouldRetry(message)) return;
            var transition =
                    scope.coordinator.complete(
                            message.eventId(),
                            message.attempt(),
                            message.output(),
                            message.result(),
                            message.failure(),
                            message.selection());
            if (transition.accepted()) {
                stopAttempt(message.attempt());
                timers.cancel(new NodeBudgetTimer(message.attempt().node()));
                retryBudgets.remove(message.attempt().node());
                transition.terminal().ifPresent(result -> scopeFinished(scope, result));
                if (!coordinator.isFinished()) scheduleReady();
            }
        }

        private void completeControl(Scope scope, NodeCompleted message) {
            var state = scope.coordinator.nodeSnapshot(message.attempt().node().nodeId()).state();
            if (state == merak.api.NodeState.CHILD_WAIT
                    || state == merak.api.NodeState.WAITING_EVENT) {
                scope.coordinator.rejected(merak.api.CompletionRejection.DUPLICATE_COMPLETION);
                return;
            }
            try {
                if (message.evolution().isPresent()) beginEvolution(scope, message);
                else if (message.waitForEvent().isPresent()) beginEventWait(scope, message);
                else if (message.loop().isPresent()) beginLoop(scope, message);
                else expand(scope, message);
            } catch (RuntimeException invalidRequest) {
                if (!childControls.containsKey(message.attempt())
                        && !eventWaits.containsKey(message.attempt())) {
                    var clock = attemptDeadlines.get(message.attempt());
                    if (clock != null)
                        metrics.onNodeFinish(clock.elapsedNanos(System.nanoTime()), false);
                }
                Throwable failure =
                        invalidRequest instanceof java.util.concurrent.RejectedExecutionException
                                        || invalidRequest
                                                instanceof merak.api.LoopLimitExceededException
                                        || invalidRequest
                                                instanceof merak.api.GraphEvolutionException
                                ? invalidRequest
                                : message.evolution().isPresent()
                                        ? new merak.api.GraphEvolutionException(
                                                invalidRequest
                                                                instanceof
                                                                merak.graph.GraphDefinitionException
                                                                                definition
                                                        ? definition.reason()
                                                        : merak.api.GraphEvolutionException.Reason
                                                                .INVALID_DOCUMENT)
                                        : message.waitForEvent().isPresent()
                                                ? new merak.api.InvalidWaitRequestException(
                                                        "Event wait request rejected")
                                                : message.loop().isPresent()
                                                        ? new merak.api.InvalidLoopRequestException(
                                                                "Loop request rejected: "
                                                                        + invalidRequest
                                                                                .getMessage())
                                                        : new merak.api
                                                                .InvalidFanOutRequestException(
                                                                "Fan-out request rejected: "
                                                                        + invalidRequest
                                                                                .getMessage());
                if (message.evolution()
                        .filter(
                                request ->
                                        EvolutionOperations.returnsOutcome(request, failure, false))
                        .isPresent()) {
                    var request = message.evolution().orElseThrow();
                    var receipt =
                            merak.api.GraphEvolutionResult.failed(
                                    request, false, evolutionFailureReason(failure, false));
                    Values output;
                    try {
                        var activation = activations.get(message.attempt());
                        if (activation == null)
                            throw new merak.api.GraphEvolutionException(
                                    merak.api.GraphEvolutionException.Reason.STALE_ATTEMPT);
                        output =
                                BindingResolver.output(
                                        activation.node().bindings(),
                                        scope.execution.job().parameters(),
                                        activation.inputs(),
                                        activation.inputResults(),
                                        message.output().mergedWith(receipt.toValues()),
                                        message.result());
                    } catch (RuntimeException invalidOutput) {
                        completed(
                                new NodeCompleted(
                                        message.eventId(),
                                        message.attempt(),
                                        Values.empty(),
                                        Values.empty(),
                                        new merak.api.GraphEvolutionException(
                                                merak.api.GraphEvolutionException.Reason
                                                        .INPUT_CONTRACT),
                                        false));
                        return;
                    }
                    try {
                        evolutionOutputBytes(
                                Map.of(
                                        "output",
                                        ExpansionValues.document(output),
                                        "result",
                                        ExpansionValues.document(message.result())),
                                scope.graph()
                                        .nodes()
                                        .get(message.attempt().node().nodeId())
                                        .evolutionPolicy()
                                        .orElseThrow()
                                        .limits()
                                        .maxDocumentBytes());
                    } catch (merak.api.GraphEvolutionException limit) {
                        completed(
                                new NodeCompleted(
                                        message.eventId(),
                                        message.attempt(),
                                        Values.empty(),
                                        Values.empty(),
                                        limit,
                                        false));
                        return;
                    }
                    completed(
                            new NodeCompleted(
                                    message.eventId(),
                                    message.attempt(),
                                    output,
                                    message.result(),
                                    null,
                                    false));
                    return;
                }
                completed(
                        new NodeCompleted(
                                message.eventId(),
                                message.attempt(),
                                Values.empty(),
                                Values.empty(),
                                failure,
                                false));
            }
        }

        private void refreshEventWaitState() {
            if (terminal() || coordinator == null) return;
            boolean waiting =
                    !eventWaits.isEmpty()
                            && retryWaits.isEmpty()
                            && childControls.values().stream()
                                    .noneMatch(
                                            control ->
                                                    control instanceof EvolutionExecution evolution
                                                            && (evolution
                                                                            .recoveryAuthorizationRequired
                                                                    || evolution.authorizationToken
                                                                            != null
                                                                    || evolution.compilationTask
                                                                            != null))
                            && scopes.values().stream()
                                    .allMatch(scope -> scope.coordinator.eventBlocked());
            var next = waiting ? RunState.WAITING : RunState.RUNNING;
            if (submission.snapshot().get().state() != next) transition(next);
        }

        private Scope scope(merak.api.AttemptIdentity attempt) {
            return scopes.get(attempt.node().path());
        }

        private boolean recoveryAuthorized(Scope scope) {
            for (var current = scope; current.parent != null; current = current.parent.owner)
                if (current.parent instanceof EvolutionExecution evolution
                        && evolution.recoveryAuthorizationRequired) return false;
            return true;
        }

        private long authorizedWorkingCount(Iterable<Scope> candidates) {
            long working = 0;
            for (var candidate : candidates)
                if (recoveryAuthorized(candidate)) working += candidate.coordinator.workingCount();
            return working;
        }

        private void beginEventWait(Scope scope, NodeCompleted message) {
            var request = message.waitForEvent().orElseThrow();
            if (request.maxEventBytes() > configuration.maxEventBytes())
                throw new merak.api.InvalidWaitRequestException("Event bytes exceed engine limit");
            if (message.output().get(merak.api.WaitResult.OUTPUT_KEY).isPresent())
                throw new merak.api.InvalidWaitRequestException("Event output key is reserved");
            var snapshot =
                    new merak.api.WaitSnapshot(
                            UUID.randomUUID(),
                            message.attempt(),
                            request,
                            java.time.Instant.now().plus(request.timeout()),
                            merak.api.WaitSnapshot.Phase.WAITING,
                            java.util.Optional.empty());
            var release = submission.resources().acquireEventWait();
            if (!scope.coordinator.waiting(message.attempt(), merak.api.NodeState.WAITING_EVENT)) {
                release.run();
                throw new merak.api.InvalidWaitRequestException("Attempt cannot enter event wait");
            }
            var waiting =
                    new EventWaiting(
                            message,
                            snapshot,
                            new DeadlineBudget(System.nanoTime(), request.timeout()),
                            release);
            eventWaits.put(message.attempt(), waiting);
            submission.nodes().publishWait(snapshot);
            suspendParentActor(message.attempt());
            scheduleEventWait(waiting);
            scheduleReady();
        }

        private void scheduleEventWait(EventWaiting waiting) {
            timers.startSingleTimer(
                    new EventWaitTimer(waiting.staged().attempt(), waiting.snapshot().waitId()),
                    Duration.ofNanos(
                            Math.max(
                                    1,
                                    Math.min(
                                            waiting.deadline().remainingNanos(),
                                            MAX_TIMER_SLICE_NANOS))));
        }

        private void cancelEventWait(
                merak.api.AttemptIdentity attempt, merak.api.WaitSnapshot.Phase phase) {
            var waiting = eventWaits.remove(attempt);
            if (waiting == null) return;
            timers.cancel(new EventWaitTimer(attempt, waiting.snapshot().waitId()));
            waiting.release().run();
            var snapshot = waiting.snapshot();
            submission
                    .nodes()
                    .publishWait(
                            new merak.api.WaitSnapshot(
                                    snapshot.waitId(),
                                    attempt,
                                    snapshot.request(),
                                    snapshot.expiresAt(),
                                    phase,
                                    java.util.Optional.empty()));
            var clock = attemptDeadlines.get(attempt);
            if (clock != null && waiting.staged().evolution().isEmpty())
                metrics.onNodeFinish(clock.elapsedNanos(System.nanoTime()), false);
        }

        private void receiveEvent(ReceiveEvent message) {
            var event = message.event();
            var status =
                    EventWaitValidation.identity(
                            submission.id(),
                            submission.nodes().waitSnapshot(event.waitId()).orElse(null),
                            event);
            if (expireIfNeeded() || terminal())
                status =
                        status == merak.api.EventReceipt.Status.DUPLICATE
                                ? status
                                : merak.api.EventReceipt.Status.TERMINAL;
            var waiting = eventWaits.get(event.attempt());
            if (status == null
                    && (waiting == null || !waiting.snapshot().waitId().equals(event.waitId())))
                status = merak.api.EventReceipt.Status.UNKNOWN_WAIT;
            if (status == null && waiting.deadline().expired()) {
                expireEventWait(waiting);
                status = merak.api.EventReceipt.Status.EXPIRED;
            }
            if (status == null) {
                var deadline = attemptDeadlines.get(event.attempt());
                var expired = deadline == null ? null : deadline.expire(System.nanoTime());
                if (expired != null) {
                    completed(
                            new NodeCompleted(
                                    UUID.randomUUID(),
                                    event.attempt(),
                                    Values.empty(),
                                    Values.empty(),
                                    expired,
                                    false));
                    status = merak.api.EventReceipt.Status.EXPIRED;
                }
            }
            var scope = scope(event.attempt());
            if (status == null && scope == null) status = merak.api.EventReceipt.Status.TERMINAL;
            if (status == null) {
                var invalid =
                        scope.coordinator.completionRejection(event.eventId(), event.attempt());
                if (invalid != null)
                    status =
                            invalid == merak.api.CompletionRejection.DUPLICATE_EVENT
                                    ? merak.api.EventReceipt.Status.DUPLICATE
                                    : merak.api.EventReceipt.Status.WRONG_IDENTITY;
            }
            if (status != null) {
                replyEvent(message, status);
                return;
            }
            if (!recoveryAuthorized(scope)) {
                if (recoveryEvents.containsKey(event.waitId())
                        || recoveryReceipts.size() >= configuration.maxEventWaitsPerRun())
                    message.receipt()
                            .completeExceptionally(
                                    new java.util.concurrent.RejectedExecutionException(
                                            "Recovery authorization event buffer is full"));
                else {
                    recoveryEvents.put(event.waitId(), message);
                    recoveryReceipts.add(message.receipt());
                    message.receipt()
                            .whenComplete(
                                    (value, failure) -> recoveryReceipts.remove(message.receipt()));
                }
                return;
            }
            eventWaits.remove(event.attempt());
            timers.cancel(new EventWaitTimer(event.attempt(), event.waitId()));
            waiting.release().run();
            var snapshot = waiting.snapshot();
            var staged = waiting.staged();
            submission
                    .nodes()
                    .publishWait(
                            new merak.api.WaitSnapshot(
                                    snapshot.waitId(),
                                    event.attempt(),
                                    snapshot.request(),
                                    snapshot.expiresAt(),
                                    merak.api.WaitSnapshot.Phase.RESUMED,
                                    java.util.Optional.of(event.eventId())));
            if (submission.durability() != null) receivedEvents.add(event.eventId());
            var childControl = childControls.get(event.attempt());
            if (childControl instanceof EvolutionExecution evolution
                    && evolution.awaitingApproval) {
                evolution.awaitingApproval = false;
                evolution.approvalBinding =
                        submission.nodes().waitSnapshot(snapshot.waitId()).orElseThrow();
                replyEvent(message, merak.api.EventReceipt.Status.ACCEPTED);
                if (!event.payload().require("approved", Boolean.class)
                        || !evolution.approvalHash.equals(
                                event.payload().require("contentHash", String.class)))
                    finishEvolution(
                            evolution,
                            null,
                            new merak.api.GraphEvolutionException(
                                    merak.api.GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY));
                else
                    authorizeEvolution(
                            evolution,
                            merak.graph.GraphEvolutionAuthorization.Stage.AFTER_APPROVAL);
                refreshEventWaitState();
                return;
            }
            Values output = Values.empty();
            Throwable failure = null;
            try {
                var activation = activations.get(event.attempt());
                var accepted =
                        new merak.api.WaitResult(
                                        event.waitId(),
                                        event.eventId(),
                                        event.key(),
                                        event.payload())
                                .toValues();
                output =
                        BindingResolver.output(
                                activation.node().bindings(),
                                scope.execution.job().parameters(),
                                activation.inputs(),
                                activation.inputResults(),
                                staged.output().mergedWith(accepted),
                                staged.result());
            } catch (RuntimeException invalid) {
                failure =
                        new merak.api.InvalidWaitRequestException(
                                "Accepted event violates output bindings");
            }
            var clock = attemptDeadlines.get(event.attempt());
            if (clock != null) {
                var expired = clock.finish(System.nanoTime());
                if (expired != null) failure = expired;
                metrics.onNodeFinish(clock.elapsedNanos(System.nanoTime()), failure == null);
            }
            replyEvent(message, merak.api.EventReceipt.Status.ACCEPTED);
            completed(
                    new NodeCompleted(
                            event.eventId(),
                            event.attempt(),
                            failure == null ? output : Values.empty(),
                            failure == null ? staged.result() : Values.empty(),
                            failure,
                            false,
                            staged.selection()));
        }

        private void expireEventWait(EventWaiting waiting) {
            var control = childControls.get(waiting.staged().attempt());
            if (control instanceof EvolutionExecution evolution && evolution.awaitingApproval) {
                evolution.awaitingApproval = false;
                cancelEventWait(waiting.staged().attempt(), merak.api.WaitSnapshot.Phase.TIMED_OUT);
                finishEvolution(
                        evolution,
                        null,
                        new merak.api.GraphEvolutionException(
                                merak.api.GraphEvolutionException.Reason.DEADLINE));
                return;
            }
            cancelEventWait(waiting.staged().attempt(), merak.api.WaitSnapshot.Phase.TIMED_OUT);
            completed(
                    new NodeCompleted(
                            waiting.staged().eventId(),
                            waiting.staged().attempt(),
                            Values.empty(),
                            Values.empty(),
                            new merak.api.EventWaitTimeoutException(),
                            false));
        }

        private void replyEvent(ReceiveEvent message, merak.api.EventReceipt.Status status) {
            if (submission.durability() == null)
                message.receipt()
                        .complete(new merak.api.EventReceipt(message.event().eventId(), status));
            else {
                durableReceipts.add(message.receipt());
                afterCommit.add(
                        () -> {
                            durableReceipts.remove(message.receipt());
                            message.receipt()
                                    .complete(
                                            new merak.api.EventReceipt(
                                                    message.event().eventId(), status));
                        });
            }
        }

        private void expand(Scope scope, NodeCompleted message) {
            var node = scope.graph().nodes().get(message.attempt().node().nodeId());
            var request = message.fanOut().orElseThrow();
            var definition = node.fanOuts().get(request.definition());
            if (definition == null)
                throw new merak.api.InvalidFanOutRequestException("Undeclared fan-out definition");
            if (scope.depth + 1L > Math.min(scope.depthLimit, definition.limits().maxDepth()))
                throw new merak.api.InvalidFanOutRequestException(
                        "Ancestor fan-out depth limit exceeded");
            if (message.output().get(merak.api.FanOutResult.OUTPUT_KEY).isPresent())
                throw new merak.api.InvalidFanOutRequestException("Fan-out output key is reserved");
            var state =
                    FanOutState.prepare(
                            message.attempt(),
                            scope.depth,
                            definition,
                            request,
                            submission.resources());
            if (!scope.coordinator.waiting(message.attempt(), merak.api.NodeState.CHILD_WAIT))
                throw new merak.api.InvalidFanOutRequestException(
                        "Parent attempt cannot enter child wait");
            var expansion = new Expansion(scope, message, definition, state);
            childControls.put(message.attempt(), expansion);
            scope.coordinator
                    .index()
                    .recordControlOrigin(
                            new ScopeHistoryCheckpoint.ControlOrigin(
                                    ScopeHistoryCheckpoint.Kind.FAN_OUT,
                                    message.attempt(),
                                    definition.name(),
                                    scope.coordinator.topologyRevision(),
                                    scope.depth,
                                    scope.depthLimit,
                                    scope.graph()
                                            .plan()
                                            .nodes()
                                            .get(node.id())
                                            .fanOuts()
                                            .get(definition.name())
                                            .templateHash()));
            suspendParentActor(message.attempt());
            openChildren(expansion);
            if (state.phase() == FanOutState.Phase.COMPLETED) finishExpansion(expansion);
            scheduleReady();
        }

        private EvolutionBudget evolutionBudget() {
            if (evolutionBudget == null) evolutionBudget = submission.resources().evolutionBudget();
            return evolutionBudget;
        }

        private void recordHoldIssues() {
            evolutionBudget().recordHoldIssues(evolutionHolds.issuedCount());
            submission.resources().publishEvolutionUsage();
        }

        private void beginEvolution(Scope scope, NodeCompleted message) {
            var node = scope.graph().nodes().get(message.attempt().node().nodeId());
            var policy =
                    node.evolutionPolicy()
                            .orElseThrow(
                                    () ->
                                            new merak.api.GraphEvolutionException(
                                                    merak.api.GraphEvolutionException.Reason
                                                            .DISABLED));
            var request = message.evolution().orElseThrow();
            var limits = policy.limits();
            if (!policy.modes().contains(request.mode()))
                throw new merak.api.GraphEvolutionException(
                        merak.api.GraphEvolutionException.Reason.DISABLED);
            boolean patch = request.mode() == merak.api.GraphEvolutionMode.PATCH_SCOPE;
            if (message.selection().isPresent()
                    || !patch && request.expectedTopologyRevision() != 0)
                throw new merak.api.GraphEvolutionException(
                        merak.api.GraphEvolutionException.Reason.INVALID_BOUNDARY);
            if (message.output().get(merak.api.GraphEvolutionResult.OUTPUT_KEY).isPresent())
                throw new merak.api.GraphEvolutionException(
                        merak.api.GraphEvolutionException.Reason.INVALID_BOUNDARY);
            var previous = evolutionOperations.lookup(scope.path, request, policy.contractHash());
            if (previous.isPresent()) {
                if (!scope.coordinator.waiting(message.attempt(), merak.api.NodeState.CHILD_WAIT))
                    throw new merak.api.GraphEvolutionException(
                            merak.api.GraphEvolutionException.Reason.STALE_ATTEMPT);
                var control =
                        new EvolutionExecution(
                                scope, message, policy, previous.orElseThrow(), false);
                childControls.put(message.attempt(), control);
                suspendParentActor(message.attempt());
                if (control.operation.terminal())
                    finishEvolutionWaiter(
                            control, control.operation.receipt(), control.operation.failure());
                return;
            }
            boolean segment = request.mode() == merak.api.GraphEvolutionMode.CONTINUE_WITH_GRAPH;
            evolutionBudget().checkProposal(limits, request.documentBytes());
            if (!scope.coordinator.waiting(message.attempt(), merak.api.NodeState.CHILD_WAIT))
                throw new merak.api.GraphEvolutionException(
                        merak.api.GraphEvolutionException.Reason.STALE_ATTEMPT);
            var operation =
                    evolutionOperations.reserve(
                            message.attempt(),
                            request,
                            policy.contractHash(),
                            limits.maxOperationsPerRun());
            evolutionBudget().propose(limits, request.documentBytes());
            submission.resources().publishEvolutionUsage();
            var control = new EvolutionExecution(scope, message, policy, operation, true);
            childControls.put(message.attempt(), control);
            suspendParentActor(message.attempt());
            evolutionEvent(control, merak.api.GraphEvolutionSnapshot.Phase.PROPOSED, null);
            try {
                validateEvolutionAdmissionDeadline(control);
                if (patch
                        && request.expectedTopologyRevision()
                                != scope.coordinator.topologyRevision())
                    throw new merak.api.GraphEvolutionException(
                            merak.api.GraphEvolutionException.Reason.REVISION_CONFLICT);
                if (patch && request.holdId() != null)
                    evolutionHolds.require(
                            request.holdId(),
                            message.attempt(),
                            request.expectedTopologyRevision(),
                            java.time.Instant.now());
                if (segment) validateSegmentBoundary(scope, message.attempt());
                if ((!segment
                                && !patch
                                && scope.depth + 1L > Math.min(scope.depthLimit, limits.maxDepth()))
                        || segment && evolutionBudget().segments() >= limits.maxSegments())
                    throw new merak.api.GraphEvolutionException(
                            merak.api.GraphEvolutionException.Reason.LIMIT);
            } catch (RuntimeException invalid) {
                finishEvolution(control, null, invalid);
                return;
            }
            scheduleEvolutionAdmissionDeadline(control);
            if (policy.authorization().isPresent())
                authorizeEvolution(
                        control, merak.graph.GraphEvolutionAuthorization.Stage.BEFORE_COMPILE);
            else compileEvolution(control);
        }

        private void validateSegmentBoundary(Scope scope, merak.api.AttemptIdentity source) {
            if (!scope.coordinator.canContinueWithGraph(source))
                throw new merak.api.GraphEvolutionException(
                        merak.api.GraphEvolutionException.Reason.INVALID_BOUNDARY);
            var effects = new LinkedHashMap<>(historicalEffects);
            stopRecords.forEach(
                    (attempt, record) -> {
                        if (attempt.node().path().startsWith(scope.path)
                                && !sameLogicalAttempt(attempt, source))
                            effects.put(
                                    attempt,
                                    AttemptEffectCheckpoint.capture(
                                            record.lease(),
                                            record.permitted(),
                                            record.recoveryBindings()));
                    });
            validateSegmentEffects(
                    submission.nodes(), scope.path, source, null, effects, unknownEffects);
        }

        private static boolean sameLogicalAttempt(
                merak.api.AttemptIdentity left, merak.api.AttemptIdentity right) {
            return left.node().equals(right.node())
                    && left.id().equals(right.id())
                    && left.number() == right.number();
        }

        private static void validateSegmentEffects(
                NodeSnapshotIndex nodes,
                String scope,
                merak.api.AttemptIdentity source,
                String excluded,
                Map<merak.api.AttemptIdentity, AttemptEffectCheckpoint.Entry> effects,
                Map<merak.api.NodeIdentity, Long> unknown) {
            for (var entry : effects.values()) {
                var attempt = entry.attempt();
                var path = attempt.node().path();
                if (path.startsWith(scope)
                        && (excluded == null || !path.startsWith(excluded))
                        && !sameLogicalAttempt(attempt, source)
                        && !entry.settled(nodes.attemptSucceeded(attempt)))
                    throw new merak.api.GraphEvolutionException(
                            merak.api.GraphEvolutionException.Reason.STOP_NOT_CONFIRMED);
            }
            for (var node : unknown.keySet())
                if (node.path().startsWith(scope)
                        && (excluded == null || !node.path().startsWith(excluded)))
                    throw new merak.api.GraphEvolutionException(
                            merak.api.GraphEvolutionException.Reason.STOP_NOT_CONFIRMED);
        }

        private void compileEvolution(EvolutionExecution control) {
            var policy = control.policy;
            var request = control.request;
            var scope = control.owner;
            boolean patch = request.mode() == merak.api.GraphEvolutionMode.PATCH_SCOPE;
            var recipient = getContext().getSelf();
            var attempt = control.staged.attempt();
            var token = control.token;
            var runId = submission.id();
            var base = scope.graph();
            control.sourceRevision = scope.coordinator.topologyRevision();
            control.retiredRegions = java.util.Set.of();
            if (patch && !base.evolutionRegions().isEmpty()) {
                var retired = new java.util.HashSet<>(base.evolutionRegions().keySet());
                retired.removeAll(evolutionHolds.retainedRegions(scope.path, control.holdId()));
                control.retiredRegions = EvolutionOperations.freezeRegions(retired);
                base = base.withoutEvolutionRegions(retired);
            }
            var compilationBase = base;
            boolean durable = submission.durability() != null;
            var checkpoint =
                    durable
                            ? new merak.api.TaskCheckpointView(
                                    runId,
                                    submission.durability().epoch(),
                                    false,
                                    scope.execution.job().parameters(),
                                    submission.nodes().taskStateSnapshots(),
                                    submission.nodes().snapshots(),
                                    Map.of())
                            : null;
            try {
                control.compilationTask =
                        compilation.submit(
                                () -> {
                                    long started = System.nanoTime();
                                    merak.graph.GraphEvolutionPolicy.Compiled compiled = null;
                                    merak.graph.GraphEvolutionPolicy.CompiledPatch compiledPatch =
                                            null;
                                    Throwable failure = null;
                                    try (var diagnostic =
                                            DiagnosticScope.enter(runId, "graph-evolution")) {
                                        if (patch)
                                            compiledPatch =
                                                    policy.compilePatch(
                                                            request.patch(),
                                                            compilationBase,
                                                            durable);
                                        else
                                            compiled =
                                                    policy.compile(
                                                            request.document(),
                                                            request.mode(),
                                                            durable);
                                        if (durable)
                                            DurableGraphValidation.checkpoint(
                                                    patch
                                                            ? compiledPatch.graph()
                                                            : compiled.graph(),
                                                    checkpoint);
                                    } catch (Throwable invalid) {
                                        failure = invalid;
                                    }
                                    metrics.onCompilation(
                                            System.nanoTime() - started, failure == null);
                                    recipient.tell(
                                            new EvolutionCompiled(
                                                    attempt,
                                                    token,
                                                    compiled,
                                                    compiledPatch,
                                                    failure));
                                });
            } catch (RuntimeException | Error failure) {
                finishEvolution(control, null, failure);
            }
        }

        private void authorizeEvolution(
                EvolutionExecution control, merak.graph.GraphEvolutionAuthorization.Stage stage) {
            authorizeEvolution(control, stage, null);
        }

        private void authorizeEvolution(
                EvolutionExecution control,
                merak.graph.GraphEvolutionAuthorization.Stage stage,
                DeadlineBudget restoredDeadline) {
            if (control.authorizationToken != null) return;
            try {
                if (!control.operation.accepted()) validateEvolutionAdmissionDeadline(control);
                var policy = control.policy.authorization().orElseThrow();
                var token = UUID.randomUUID();
                control.authorizationToken = token;
                control.authorizationStage = stage;
                control.authorizationDeadline =
                        restoredDeadline == null
                                ? new DeadlineBudget(System.nanoTime(), policy.timeout())
                                : restoredDeadline;
                if (control.authorizationDeadline.expired())
                    throw new merak.api.GraphEvolutionException(
                            merak.api.GraphEvolutionException.Reason.DEADLINE);
                var request =
                        new merak.graph.GraphEvolutionAuthorization.Request(
                                control.staged.attempt(),
                                control.request,
                                control.policy.contractHash(),
                                control.owner.coordinator.topologyRevision(),
                                stage);
                var recipient = getContext().getSelf();
                var attempt = control.staged.attempt();
                var operation = control.token;
                control.authorizationTask =
                        work.submit(
                                () -> {
                                    boolean allowed = false;
                                    try (var diagnostic =
                                            DiagnosticScope.enter(
                                                    attempt.node().runId(),
                                                    "graph-authorization")) {
                                        allowed = policy.authorizer().authorize(request);
                                    } catch (Throwable invalid) {
                                        /* Host details never enter operation receipts. */
                                    }
                                    recipient.tell(
                                            new EvolutionAuthorized(
                                                    attempt, operation, token, allowed));
                                });
                scheduleEvolutionAuthorization(control);
            } catch (RuntimeException invalid) {
                finishEvolution(control, null, invalid);
            }
        }

        private void scheduleEvolutionAuthorization(EvolutionExecution control) {
            timers.startSingleTimer(
                    new EvolutionAuthorizationTimer(
                            control.staged.attempt(), control.token, control.authorizationToken),
                    Duration.ofNanos(
                            Math.max(
                                    1,
                                    Math.min(
                                            control.authorizationDeadline.remainingNanos(),
                                            MAX_TIMER_SLICE_NANOS))));
        }

        private void clearEvolutionAuthorization(EvolutionExecution control) {
            if (control.authorizationToken != null)
                timers.cancel(
                        new EvolutionAuthorizationTimer(
                                control.staged.attempt(),
                                control.token,
                                control.authorizationToken));
            var authorization = control.authorizationTask;
            if (authorization != null) runStopEffect(() -> authorization.cancel(true));
            control.authorizationTask = null;
            control.authorizationToken = null;
            control.authorizationDeadline = null;
            control.authorizationStage = null;
        }

        private void evolutionAuthorized(EvolutionAuthorized message) {
            if (expireIfNeeded()) return;
            var existing = childControls.get(message.attempt());
            if (!(existing instanceof EvolutionExecution control)
                    || !control.token.equals(message.token())
                    || !message.authorization().equals(control.authorizationToken)) return;
            var stage = control.authorizationStage;
            boolean expired = control.authorizationDeadline.expired();
            clearEvolutionAuthorization(control);
            if (expireEvolutionAttempt(control)) return;
            try {
                if (!control.operation.accepted()) validateEvolutionAdmissionDeadline(control);
                if (expired)
                    throw new merak.api.GraphEvolutionException(
                            merak.api.GraphEvolutionException.Reason.DEADLINE);
                if (!message.allowed())
                    throw new merak.api.GraphEvolutionException(
                            merak.api.GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY);
                if (control.recoveryAuthorizationRequired) {
                    control.recoveryAuthorizationRequired = false;
                    resumeEvolutionRecoveries();
                    drainRecoveryMessages();
                    scheduleReady();
                    return;
                }
                switch (stage) {
                    case BEFORE_COMPILE -> {
                        if (control.policy.authorization().orElseThrow().approval().isPresent()
                                && control.approvalBinding == null) awaitEvolutionApproval(control);
                        else compileEvolution(control);
                    }
                    case AFTER_APPROVAL -> compileEvolution(control);
                    case BEFORE_APPLY -> applyEvolutionCandidate(control.authorizedCandidate);
                    case BEFORE_COMMIT -> acceptPatch(control, control.pendingPatch);
                    case BEFORE_RECOVERY ->
                            throw new IllegalStateException(
                                    "Recovery preflight cannot be an owner authorization phase");
                }
            } catch (RuntimeException invalid) {
                finishEvolution(control, null, invalid);
            }
        }

        private void awaitEvolutionApproval(EvolutionExecution control) {
            var limits = control.policy.authorization().orElseThrow().approval().orElseThrow();
            var attempt = control.staged.attempt();
            var waitId = UUID.randomUUID();
            control.approvalDeadline = java.time.Instant.now().plus(limits.timeout());
            var authorization = control.policy.authorization().orElseThrow().reference();
            var metadata =
                    Values.copyOf(
                            Map.of(
                                    "kind",
                                    "graphEvolutionApproval",
                                    "proposalHash",
                                    control.request.proposalHash(),
                                    "policyHash",
                                    control.policy.contractHash(),
                                    "authorization",
                                    Map.of(
                                            "type",
                                            authorization.type(),
                                            "version",
                                            authorization.version()),
                                    "attempt",
                                    CheckpointValues.attempt(attempt),
                                    "waitId",
                                    waitId.toString(),
                                    "expiresAt",
                                    control.approvalDeadline.toString()));
            control.approvalHash = JsonConfiguration.fingerprint(metadata);
            metadata = metadata.mergedWith(Values.of("contentHash", control.approvalHash));
            var schema = evolutionApprovalSchema();
            var request =
                    new merak.api.WaitRequest(
                            "graph.approval." + waitId,
                            metadata,
                            schema,
                            limits.timeout(),
                            limits.maxEventBytes());
            if (request.maxEventBytes() > configuration.maxEventBytes())
                throw new merak.api.GraphEvolutionException(
                        merak.api.GraphEvolutionException.Reason.LIMIT);
            var snapshot =
                    new merak.api.WaitSnapshot(
                            waitId,
                            attempt,
                            request,
                            control.approvalDeadline,
                            merak.api.WaitSnapshot.Phase.WAITING,
                            java.util.Optional.empty());
            control.approvalBinding = snapshot;
            var waiting =
                    new EventWaiting(
                            control.staged,
                            snapshot,
                            new DeadlineBudget(System.nanoTime(), limits.timeout()),
                            submission.resources().acquireEventWait());
            control.awaitingApproval = true;
            eventWaits.put(attempt, waiting);
            submission.nodes().publishWait(snapshot);
            scheduleEventWait(waiting);
            scheduleEvolutionAdmissionDeadline(control);
            scheduleReady();
        }

        private void validateEvolutionAdmissionDeadline(EvolutionExecution control) {
            var deadline = control.request.admissionDeadline();
            if (deadline != null && !deadline.isAfter(java.time.Instant.now()))
                throw new merak.api.GraphEvolutionException(
                        merak.api.GraphEvolutionException.Reason.DEADLINE);
            if (control.approvalDeadline != null
                    && !control.approvalDeadline.isAfter(java.time.Instant.now()))
                throw new merak.api.GraphEvolutionException(
                        merak.api.GraphEvolutionException.Reason.DEADLINE);
        }

        private static merak.graph.ConfigurationSchema evolutionApprovalSchema() {
            return merak.graph.ConfigurationSchema.of(
                    "{\"type\":\"object\",\"required\":[\"approved\",\"contentHash\"],\"properties\":{\"approved\":{\"type\":\"boolean\"},\"contentHash\":{\"type\":\"string\",\"pattern\":\"^[a-f0-9]{64}$\"}},\"additionalProperties\":false}");
        }

        private boolean expireEvolutionAttempt(EvolutionExecution control) {
            var clock = attemptDeadlines.get(control.staged.attempt());
            var expired = clock == null ? null : clock.expire(System.nanoTime());
            if (expired == null) return false;
            finishEvolution(control, null, expired);
            return true;
        }

        private void scheduleEvolutionAdmissionDeadline(EvolutionExecution control) {
            var deadline = control.request.admissionDeadline();
            if (control.approvalDeadline != null
                    && (deadline == null || control.approvalDeadline.isBefore(deadline)))
                deadline = control.approvalDeadline;
            if (deadline == null) return;
            var remaining = Duration.between(java.time.Instant.now(), deadline);
            var delay =
                    remaining.isNegative() || remaining.isZero()
                            ? Duration.ofNanos(1)
                            : remaining.compareTo(Duration.ofDays(1)) > 0
                                    ? Duration.ofDays(1)
                                    : remaining;
            timers.startSingleTimer(
                    new EvolutionAdmissionTimer(control.staged.attempt(), control.token), delay);
        }

        private void accessEvolution(EvolutionChannel.Request request) {
            boolean deferred = false;
            try {
                if (expireIfNeeded())
                    throw new merak.api.GraphEvolutionException(
                            merak.api.GraphEvolutionException.Reason.CANCELLED);
                var scope = scope(request.attempt());
                if (scope == null
                        || stoppingAttempts.containsKey(request.attempt())
                        || !scope.coordinator.acceptsTaskMetadata(request.attempt()))
                    throw new merak.api.GraphEvolutionException(
                            merak.api.GraphEvolutionException.Reason.STALE_ATTEMPT);
                var policy =
                        scope.graph()
                                .nodes()
                                .get(request.attempt().node().nodeId())
                                .evolutionPolicy()
                                .orElseThrow(
                                        () ->
                                                new merak.api.GraphEvolutionException(
                                                        merak.api.GraphEvolutionException.Reason
                                                                .DISABLED));
                if (policy.modes().isEmpty()
                        || request.action() != EvolutionChannel.Action.SNAPSHOT
                                && !policy.modes()
                                        .contains(merak.api.GraphEvolutionMode.PATCH_SCOPE))
                    throw new merak.api.GraphEvolutionException(
                            merak.api.GraphEvolutionException.Reason.DISABLED);
                expireEvolutionHolds();
                if (expireIfNeeded())
                    throw new merak.api.GraphEvolutionException(
                            merak.api.GraphEvolutionException.Reason.CANCELLED);
                if (request.action() == EvolutionChannel.Action.PREPARE
                        && request.prepare().stopRunning()) {
                    request.defer(() -> prepareStopping(request, scope, policy));
                    deferred = true;
                    return;
                }
                java.util.function.Supplier<EvolutionChannel.Response> operation =
                        () -> {
                            switch (request.action()) {
                                case SNAPSHOT -> {
                                    return new EvolutionChannel.Response(
                                            scope.coordinator.index().topologySnapshot(),
                                            null,
                                            false);
                                }
                                case PREPARE -> {
                                    evolutionBudget()
                                            .validate(
                                                    policy.limits(),
                                                    request.attempt(),
                                                    scope.coordinator.topologyRevision(),
                                                    policy.contractHash(),
                                                    EvolutionBudget.ValidationKind.PREPARE);
                                    submission.resources().publishEvolutionUsage();
                                    boolean region = request.prepare().region() != null;
                                    var prepared =
                                            region
                                                    ? evolutionHolds.claim(
                                                            request.attempt(),
                                                            request.prepare(),
                                                            scope.coordinator
                                                                    .index()
                                                                    .topologySnapshot(),
                                                            java.time.Instant.now())
                                                    : evolutionHolds.prepare(
                                                            request.attempt(),
                                                            request.prepare(),
                                                            scope.coordinator
                                                                    .index()
                                                                    .topologySnapshot(),
                                                            policy.holdLimits(),
                                                            java.time.Instant.now(),
                                                            System.nanoTime());
                                    recordHoldIssues();
                                    try {
                                        if (region) scope.coordinator.claimBarrier(prepared);
                                        else scope.coordinator.hold(prepared);
                                    } catch (RuntimeException failure) {
                                        evolutionHolds.remove(prepared.leaseId());
                                        throw failure;
                                    }
                                    scheduleEvolutionHold(prepared.leaseId());
                                    scope.coordinator.taskEvent(
                                            request.attempt(),
                                            new merak.api.TaskEvent(
                                                    "merak.graph",
                                                    "REGION_HELD",
                                                    Values.copyOf(
                                                            Map.of(
                                                                    "leaseId",
                                                                    prepared.leaseId().toString(),
                                                                    "nodes",
                                                                    List.copyOf(
                                                                            prepared.members()
                                                                                    .keySet()),
                                                                    "topologyRevision",
                                                                    prepared.topologyRevision()))));
                                    return new EvolutionChannel.Response(null, prepared, false);
                                }
                                case RELEASE -> {
                                    var held = evolutionHolds.get(request.leaseId());
                                    if (held.isPresent()
                                            && !held.orElseThrow()
                                                    .prepared()
                                                    .owner()
                                                    .equals(request.attempt()))
                                        throw new merak.api.GraphEvolutionException(
                                                merak.api.GraphEvolutionException.Reason
                                                        .FORBIDDEN_CAPABILITY);
                                    var barrier = evolutionHolds.barrier(request.leaseId());
                                    if (barrier.isPresent()
                                            && !barrier.orElseThrow()
                                                    .controller()
                                                    .equals(request.attempt().node()))
                                        throw new merak.api.GraphEvolutionException(
                                                merak.api.GraphEvolutionException.Reason
                                                        .FORBIDDEN_CAPABILITY);
                                    boolean released = held.isPresent() || barrier.isPresent();
                                    releaseEvolutionHold(request.leaseId());
                                    return new EvolutionChannel.Response(null, null, released);
                                }
                            }
                            throw new IllegalStateException("Unknown evolution access action");
                        };
                if (submission.durability() == null) request.accept(operation);
                else {
                    completeEvolutionReply(request, operation);
                    deferred = true;
                }
            } catch (RuntimeException failure) {
                request.reply().completeExceptionally(failure);
            } finally {
                if (!deferred) request.ticket().close();
            }
            if (!coordinator.isFinished()) scheduleReady();
        }

        private void prepareStopping(
                EvolutionChannel.Request request,
                Scope scope,
                merak.graph.GraphEvolutionPolicy policy) {
            if (!policy.allowsStopping())
                throw new merak.api.GraphEvolutionException(
                        merak.api.GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY);
            for (var hold : evolutionHolds.owned(request.attempt()))
                if (hold.stopPhase() != merak.api.PreparedEvolution.StopPhase.NONE
                        && hold.topologyRevision() == request.prepare().expectedTopologyRevision()
                        && hold.members().keySet().equals(request.prepare().nodes())) {
                    var recovering = recoveredStopping.get(hold.leaseId());
                    if (recovering != null) {
                        recovering.waiters.add(request);
                        checkRecoveredStopping(hold.leaseId());
                        return;
                    }
                    if (hold.stopPhase() == merak.api.PreparedEvolution.StopPhase.CONFIRMED) {
                        completeEvolutionReply(
                                request, () -> new EvolutionChannel.Response(null, hold, false));
                        return;
                    }
                }
            evolutionBudget()
                    .validate(
                            policy.limits(),
                            request.attempt(),
                            scope.coordinator.topologyRevision(),
                            policy.contractHash(),
                            EvolutionBudget.ValidationKind.STOP);
            submission.resources().publishEvolutionUsage();
            archiveStoppedEffects();
            var targets = new LinkedHashMap<merak.api.AttemptIdentity, DispatchGate.Lease>();
            var archivedProofs =
                    new LinkedHashMap<merak.api.AttemptIdentity, HoldCheckpoint.StopProof>();
            var historicalPending =
                    new LinkedHashMap<merak.api.AttemptIdentity, StopRecoveryCheckpoint.Target>();
            var historicalRevocations =
                    new LinkedHashMap<
                            merak.api.AttemptIdentity, RevokedDispatchCheckpoint.Target>();
            var revocable = new java.util.LinkedHashSet<DispatchGate.Lease>();
            for (String id : request.prepare().nodes()) {
                var node = scope.graph().nodes().get(id);
                if (node == null)
                    throw new merak.api.GraphEvolutionException(
                            merak.api.GraphEvolutionException.Reason.INVALID_BOUNDARY);
                var state = scope.coordinator.nodeSnapshot(id);
                if (state.attemptsStarted() == 0) continue;
                var attempt = state.latestAttempt().orElseThrow().identity();
                var lease = dispatchLeases.get(attempt);
                boolean recorded = false;
                for (var entry : historicalEffects.values())
                    if (AttemptEffectCheckpoint.related(entry, attempt, effectScopes)) {
                        recorded = true;
                        if (entry.writeObserved()
                                || !entry.permitted() && !entry.dispatchState().equals("REVOKED"))
                            throw new merak.api.GraphEvolutionException(
                                    merak.api.GraphEvolutionException.Reason.STOP_UNSUPPORTED);
                        if (entry.confirmed())
                            archivedProofs.put(entry.attempt(), entry.stopProof());
                        else if (entry.dispatchState().equals("REVOKED"))
                            historicalRevocations.put(
                                    entry.attempt(),
                                    new RevokedDispatchCheckpoint.Target(
                                            entry.attempt(), entry.local()));
                        else {
                            var target =
                                    entry.pendingTarget()
                                            .orElseThrow(
                                                    () ->
                                                            new merak.api.GraphEvolutionException(
                                                                    merak.api
                                                                            .GraphEvolutionException
                                                                            .Reason
                                                                            .STOP_NOT_CONFIRMED));
                            if (target.bindings().stream()
                                    .anyMatch(
                                            binding ->
                                                    !historicalBindings.containsKey(
                                                            new EffectKey(
                                                                    entry.attempt(),
                                                                    binding.pipelineIndex()))))
                                throw new merak.api.GraphEvolutionException(
                                        merak.api.GraphEvolutionException.Reason.STOP_UNSUPPORTED);
                            historicalPending.put(entry.attempt(), target);
                        }
                    }
                for (var unknown : unknownEffects.entrySet())
                    if (unknown.getKey().equals(attempt.node())
                            || historicalDescendant(unknown.getKey().path(), attempt))
                        throw new merak.api.GraphEvolutionException(
                                merak.api.GraphEvolutionException.Reason.STOP_UNSUPPORTED);
                if (!stoppableDefinition(node)) {
                    if (lease == null || lease.state() != DispatchGate.State.ISSUED)
                        throw new merak.api.GraphEvolutionException(
                                merak.api.GraphEvolutionException.Reason.STOP_UNSUPPORTED);
                    revocable.add(lease);
                }
                if (lease == null
                        && state.state() != merak.api.NodeState.RETRY_WAIT
                        && state.state() != merak.api.NodeState.READY
                        && !recorded)
                    throw new merak.api.GraphEvolutionException(
                            merak.api.GraphEvolutionException.Reason.STOP_UNSUPPORTED);
                if (lease != null) targets.put(attempt, lease);
                for (var record : stopRecords.entrySet())
                    if (record.getKey().node().equals(attempt.node())
                            || record.getValue().ancestors() != null
                                    && record.getValue().ancestors().contains(attempt)) {
                        if (record.getValue().lease().stopProof().hasCompletedWrite())
                            throw new merak.api.GraphEvolutionException(
                                    merak.api.GraphEvolutionException.Reason.STOP_UNSUPPORTED);
                        if (!record.getValue().permitted()) {
                            if (record.getValue().lease().state() != DispatchGate.State.ISSUED)
                                throw new merak.api.GraphEvolutionException(
                                        merak.api.GraphEvolutionException.Reason.STOP_UNSUPPORTED);
                            revocable.add(record.getValue().lease());
                        }
                        targets.put(record.getKey(), record.getValue().lease());
                    }
            }
            if (submission.durability() != null)
                for (var entry : targets.entrySet()) {
                    var lease = entry.getValue();
                    if (lease.state() == DispatchGate.State.ISSUED) {
                        revocable.add(lease);
                        continue;
                    }
                    if (lease.state() == DispatchGate.State.REVOKED
                            || lease.stopProof().confirmed()) continue;
                    var record = stopRecords.get(entry.getKey());
                    if (record == null || !record.permitted())
                        throw new merak.api.GraphEvolutionException(
                                merak.api.GraphEvolutionException.Reason.STOP_UNSUPPORTED);
                    try {
                        StopRecoveryCheckpoint.capture(lease, record.recoveryBindings());
                    } catch (merak.api.InvalidCheckpointException failure) {
                        throw new merak.api.GraphEvolutionException(
                                merak.api.GraphEvolutionException.Reason.STOP_UNSUPPORTED);
                    }
                }
            var closing =
                    evolutionHolds.closingFor(
                            request.prepare(), scope.coordinator.index().topologySnapshot());
            var admitted = new merak.api.PreparedEvolution[1];
            var prepared =
                    dispatchGate.revokeAtomically(
                            revocable,
                            () -> {
                                admitted[0] =
                                        evolutionHolds.prepare(
                                                request.attempt(),
                                                request.prepare(),
                                                scope.coordinator.index().topologySnapshot(),
                                                policy.holdLimits(),
                                                java.time.Instant.now(),
                                                System.nanoTime());
                                recordHoldIssues();
                                try {
                                    scope.coordinator.hold(admitted[0]);
                                } catch (RuntimeException failure) {
                                    evolutionHolds.remove(admitted[0].leaseId());
                                    throw failure;
                                }
                            },
                            () -> admitted[0]);
            stoppingPreparations.put(
                    prepared.leaseId(),
                    new StoppingPreparation(
                            request,
                            prepared,
                            targets,
                            archivedProofs,
                            historicalPending,
                            historicalRevocations));
            if (submission.durability() != null) trackEvolutionReply(request);
            targets.forEach((attempt, lease) -> stoppingAttempts.put(attempt, prepared.leaseId()));
            prepared.stoppedAttempts()
                    .values()
                    .forEach(attempt -> stoppingAttempts.put(attempt, prepared.leaseId()));
            targets.keySet()
                    .forEach(
                            attempt -> {
                                var record = stopRecords.get(attempt);
                                if (record != null
                                        && StopRecoveryCheckpoint.executionRecoverable(
                                                record.recoveryBindings())) effect(attempt, record);
                            });
            scope.coordinator.taskEvent(
                    request.attempt(),
                    new merak.api.TaskEvent(
                            "merak.graph",
                            "STOP_REQUESTED",
                            Values.copyOf(
                                    Map.of(
                                            "leaseId",
                                            prepared.leaseId().toString(),
                                            "nodes",
                                            List.copyOf(prepared.stoppedAttempts().keySet())))));
            // Retire replay metadata now; physical cancellation waits for this intent's commit.
            boolean previousDeferral = deferStopEffects;
            deferStopEffects = submission.durability() != null;
            try {
                closing.forEach(this::releaseEvolutionHold);
                for (var attempt : prepared.stoppedAttempts().values()) {
                    retryWaits.remove(attempt);
                    timers.cancel(new RetryReady(attempt));
                    stopAttempt(attempt);
                    retryBudgets.remove(attempt.node());
                    timers.cancel(new NodeBudgetTimer(attempt.node()));
                }
            } finally {
                deferStopEffects = previousDeferral;
            }
            scheduleEvolutionHold(prepared.leaseId());
        }

        private static boolean stoppableDefinition(ActorAgentGraph.Node node) {
            return HoldCheckpoint.stoppable(node);
        }

        private boolean historicalDescendant(String path, merak.api.AttemptIdentity target) {
            var origin = effectScopes.get(path);
            while (origin != null && origin.parent().isPresent()) {
                var parent = origin.parent().orElseThrow();
                if (parent.node().equals(target.node()) && parent.number() <= target.number())
                    return true;
                origin = effectScopes.get(parent.node().path());
            }
            return false;
        }

        private AttemptEffectCheckpoint.Entry effect(
                merak.api.AttemptIdentity attempt, StoppableAttempt record) {
            var entry =
                    AttemptEffectCheckpoint.capture(
                            record.lease(), record.permitted(), record.recoveryBindings());
            if (!entry.needsView()
                    && !(stoppingAttempts.containsKey(attempt) && entry.executionRecoverable())) {
                effectViews.remove(attempt);
                return entry;
            }
            return entry.withView(
                    effectViews.computeIfAbsent(
                            attempt,
                            ignored ->
                                    StopRecoveryViewCheckpoint.capture(
                                            stopRecoveryView(attempt.ownerEpoch()))));
        }

        private merak.api.TaskCheckpointView stopRecoveryView(long epoch) {
            var parameters = new LinkedHashMap<String, Values>();
            scopes.forEach(
                    (path, scope) -> parameters.put(path, scope.execution.job().parameters()));
            return new merak.api.TaskCheckpointView(
                    submission.id(),
                    epoch,
                    true,
                    submission.job().parameters(),
                    submission.nodes().taskStateSnapshots(),
                    submission.nodes().snapshots(),
                    parameters);
        }

        private void archiveStoppedEffects() {
            var iterator = stopRecords.entrySet().iterator();
            while (iterator.hasNext()) {
                var entry = iterator.next();
                if (entry.getValue().discardable() && !leases.containsKey(entry.getKey())) {
                    historicalEffects.put(entry.getKey(), effect(entry.getKey(), entry.getValue()));
                    iterator.remove();
                }
            }
        }

        private void preserveExitedRecoveryViews(merak.api.AttemptIdentity writer) {
            for (var entry : stopRecords.entrySet())
                if (!effectViews.containsKey(entry.getKey())
                        && entry.getValue().permitted()
                        && !entry.getValue().recoveryBindings().isEmpty()
                        && !(entry.getKey().equals(writer)
                                && StopRecoveryCheckpoint.executionRecoverable(
                                        entry.getValue().recoveryBindings())))
                    effect(entry.getKey(), entry.getValue());
        }

        private void trackEvolutionReply(EvolutionChannel.Request request) {
            var replies = durableEvolutionReplies;
            if (replies.add(request.reply()))
                request.reply().whenComplete((value, failure) -> replies.remove(request.reply()));
        }

        private void completeEvolutionReply(
                EvolutionChannel.Request request,
                java.util.function.Supplier<EvolutionChannel.Response> operation) {
            if (submission.durability() == null) {
                try {
                    request.accept(operation);
                } finally {
                    request.ticket().close();
                }
                return;
            }
            request.defer(
                    () -> {
                        var response = operation.get();
                        trackEvolutionReply(request);
                        afterCommit.add(
                                () -> {
                                    try {
                                        if (cancellationRequested
                                                || suspensionRequested
                                                || terminal()
                                                || work.isCancelled()
                                                || budget.expired())
                                            throw new merak.api.GraphEvolutionException(
                                                    merak.api.GraphEvolutionException.Reason
                                                            .CANCELLED);
                                        var scope = scope(request.attempt());
                                        if (scope == null
                                                || !scope.coordinator.acceptsTaskMetadata(
                                                        request.attempt()))
                                            throw new merak.api.GraphEvolutionException(
                                                    merak.api.GraphEvolutionException.Reason
                                                            .STALE_ATTEMPT);
                                        if (response.prepared() != null
                                                && (evolutionHolds
                                                                .get(response.prepared().leaseId())
                                                                .isEmpty()
                                                        || evolutionHolds.expired(
                                                                response.prepared().leaseId(),
                                                                java.time.Instant.now())))
                                            throw new merak.api.GraphEvolutionException(
                                                    merak.api.GraphEvolutionException.Reason
                                                            .HOLD_EXPIRED);
                                        request.accept(() -> response);
                                    } catch (RuntimeException failure) {
                                        request.reply().completeExceptionally(failure);
                                    } finally {
                                        request.ticket().close();
                                    }
                                });
                    });
        }

        private void checkStopping(UUID id) {
            var pending = stoppingPreparations.get(id);
            if (pending == null) return;
            var scope = scope(pending.prepared().owner());
            if (scope == null
                    || pending.request().reply().isDone()
                    || !scope.coordinator.acceptsTaskMetadata(pending.prepared().owner())) {
                releaseEvolutionHold(id);
                return;
            }
            if (evolutionHolds.expired(id, java.time.Instant.now())) {
                pending.request()
                        .reply()
                        .completeExceptionally(
                                new merak.api.GraphEvolutionException(
                                        merak.api.GraphEvolutionException.Reason
                                                .STOP_NOT_CONFIRMED));
                releaseEvolutionHold(id);
                return;
            }
            if (pending.targets().entrySet().stream()
                    .anyMatch(
                            entry ->
                                    leases.containsKey(entry.getKey())
                                            || !entry.getValue().stopProof().confirmed())) {
                scheduleEvolutionHold(id);
                return;
            }
            try {
                if (!pending.historicalPending().isEmpty()
                        || !pending.historicalRevocations().isEmpty()) {
                    var proofs = new LinkedHashMap<>(pending.archivedProofs());
                    pending.targets()
                            .forEach(
                                    (attempt, lease) ->
                                            proofs.put(
                                                    attempt,
                                                    new HoldCheckpoint.StopProof(
                                                            attempt,
                                                            lease.state().name(),
                                                            lease.stopProof().checkpoint())));
                    evolutionHolds.recordStopping(
                            id,
                            List.copyOf(proofs.values()),
                            List.copyOf(pending.historicalPending().values()),
                            List.copyOf(pending.historicalRevocations().values()));
                    var recovering = new RecoveredStopping(pending.prepared());
                    for (var target : pending.historicalPending().values())
                        for (var saved : target.bindings()) {
                            var original =
                                    historicalBindings.get(
                                            new EffectKey(target.attempt(), saved.pipelineIndex()));
                            var request =
                                    StopRecoveryCheckpoint.request(
                                            target,
                                            pending.prepared().owner().ownerEpoch(),
                                            saved.pipelineIndex(),
                                            pending.prepared().expiresAt(),
                                            original.request().checkpoint());
                            recovering.bindings.put(
                                    new StopKey(id, target.attempt(), saved.pipelineIndex()),
                                    new StopBinding(original.binding(), request));
                        }
                    recovering.waiters.add(pending.request());
                    stoppingPreparations.remove(id);
                    recoveredStopping.put(id, recovering);
                    checkRecoveredStopping(id);
                    return;
                }
                completeEvolutionReply(
                        pending.request(),
                        () -> {
                            scope.coordinator.confirmStopping(id);
                            var proofs = new LinkedHashMap<>(pending.archivedProofs());
                            pending.targets()
                                    .forEach(
                                            (attempt, lease) ->
                                                    proofs.put(
                                                            attempt,
                                                            new HoldCheckpoint.StopProof(
                                                                    attempt,
                                                                    lease.state().name(),
                                                                    lease.stopProof()
                                                                            .checkpoint())));
                            var prepared =
                                    evolutionHolds.confirm(
                                            id,
                                            scope.coordinator.index().topologySnapshot(),
                                            List.copyOf(proofs.values()));
                            scope.coordinator.confirmedHold(prepared);
                            scope.coordinator.taskEvent(
                                    prepared.owner(),
                                    new merak.api.TaskEvent(
                                            "merak.graph",
                                            "STOP_CONFIRMED",
                                            Values.of("leaseId", id.toString())));
                            return new EvolutionChannel.Response(null, prepared, false);
                        });
                discardStopping(id, false);
                scheduleEvolutionHold(id);
            } catch (RuntimeException failure) {
                pending.request().reply().completeExceptionally(failure);
                releaseEvolutionHold(id);
            }
            if (!coordinator.isFinished()) scheduleReady();
        }

        private void discardStopping(UUID id) {
            discardStopping(id, true);
        }

        private void discardStopping(UUID id, boolean cancelReply) {
            var pending = stoppingPreparations.remove(id);
            if (pending == null) return;
            pending.targets().keySet().forEach(stoppingAttempts::remove);
            pending.prepared().stoppedAttempts().values().forEach(stoppingAttempts::remove);
            if (cancelReply) {
                pending.request()
                        .reply()
                        .completeExceptionally(
                                new merak.api.GraphEvolutionException(
                                        merak.api.GraphEvolutionException.Reason.CANCELLED));
                pending.request().ticket().close();
            }
        }

        private void checkRecoveredStopping(UUID id) {
            var pending = recoveredStopping.get(id);
            if (pending == null || terminal()) return;
            var scope = scope(pending.prepared.owner());
            if (scope == null || !scope.coordinator.acceptsTaskMetadata(pending.prepared.owner())) {
                releaseEvolutionHold(id);
                return;
            }
            if (evolutionHolds.expired(id, java.time.Instant.now())) {
                failRecoveredStopping(
                        id, merak.api.GraphEvolutionException.Reason.STOP_NOT_CONFIRMED);
                return;
            }
            if (!recoveryAuthorized(scope)) {
                scheduleEvolutionHold(id);
                return;
            }
            for (var target :
                    evolutionHolds
                            .pendingDispatches()
                            .getOrDefault(evolutionHolds.issueId(id), List.of())) {
                RevokedDispatchCheckpoint.validateEffect(
                        target, historicalEffects.get(target.attempt()));
                evolutionHolds.resolveDispatch(
                        id, target.attempt(), pending.prepared.owner().ownerEpoch());
                historicalEffects.computeIfPresent(
                        target.attempt(),
                        (attempt, entry) -> entry.resolved(pending.prepared.owner().ownerEpoch()));
                scope.coordinator.frameworkEvent(
                        pending.prepared.owner(),
                        new merak.api.TaskEvent(
                                "merak.graph",
                                "STOP_DISPATCH_RECOVERED",
                                Values.copyOf(
                                        Map.of(
                                                "leaseId",
                                                id.toString(),
                                                "targetAttempt",
                                                target.attempt().id().toString()))));
            }
            if (evolutionHolds
                    .pendingStops()
                    .getOrDefault(evolutionHolds.issueId(id), List.of())
                    .isEmpty()) {
                try {
                    scope.coordinator.confirmStopping(id);
                    var prepared =
                            evolutionHolds.confirmRestored(
                                    id, scope.coordinator.index().topologySnapshot());
                    scope.coordinator.confirmedHold(prepared);
                    scope.coordinator.frameworkEvent(
                            prepared.owner(),
                            new merak.api.TaskEvent(
                                    "merak.graph",
                                    "STOP_RECOVERED",
                                    Values.of("leaseId", id.toString())));
                    recoveredStopping.remove(id);
                    pending.bindings.clear();
                    pending.prepared.stoppedAttempts().values().forEach(stoppingAttempts::remove);
                    for (var waiter : pending.waiters) {
                        try {
                            completeEvolutionReply(
                                    waiter,
                                    () -> new EvolutionChannel.Response(null, prepared, false));
                        } catch (RuntimeException failure) {
                            waiter.reply().completeExceptionally(failure);
                            waiter.ticket().close();
                        }
                    }
                    pending.waiters.clear();
                    scheduleEvolutionHold(id);
                    if (!coordinator.isFinished()) scheduleReady();
                } catch (RuntimeException failure) {
                    failRecoveredStopping(
                            id, merak.api.GraphEvolutionException.Reason.STOP_NOT_CONFIRMED);
                }
                return;
            }
            for (var entry : pending.bindings.entrySet())
                if (!pending.resolved.contains(entry.getKey())
                        && !pending.calls.containsKey(entry.getKey())) {
                    var key = entry.getKey();
                    var binding = entry.getValue();
                    var token = UUID.randomUUID();
                    var recipient = getContext().getSelf();
                    try {
                        var policy =
                                scope.graph()
                                        .nodes()
                                        .get(pending.prepared.owner().node().nodeId())
                                        .evolutionPolicy()
                                        .orElseThrow();
                        evolutionBudget()
                                .validate(
                                        policy.limits(),
                                        pending.prepared.owner(),
                                        scope.coordinator.topologyRevision(),
                                        policy.contractHash(),
                                        EvolutionBudget.ValidationKind.STOP);
                        submission.resources().publishEvolutionUsage();
                        scope.coordinator.frameworkEvent(
                                pending.prepared.owner(),
                                new merak.api.TaskEvent(
                                        "merak.graph",
                                        "STOP_RECOVERY_ADMITTED",
                                        Values.copyOf(
                                                Map.of(
                                                        "leaseId",
                                                        id.toString(),
                                                        "targetAttempt",
                                                        key.attempt().id().toString(),
                                                        "pipelineIndex",
                                                        key.pipelineIndex()))));
                        var call =
                                new StopRecoveryCall(
                                        work,
                                        binding.request(),
                                        (status, failure) ->
                                                recipient.tell(
                                                        new StopRecovered(
                                                                key, token, status, failure)));
                        pending.calls.put(key, new StopCall(token, call));
                        if (submission.durability() == null)
                            call.start(binding.binding(), binding.request());
                        else
                            dispatchAfterCommit.add(
                                    () -> {
                                        if (pending.calls.get(key) != null
                                                && pending.calls.get(key).token().equals(token))
                                            call.start(binding.binding(), binding.request());
                                    });
                    } catch (RuntimeException failure) {
                        failRecoveredStopping(id, merak.api.GraphEvolutionException.Reason.LIMIT);
                        return;
                    }
                }
            scheduleEvolutionHold(id);
        }

        private void stoppedRecovery(StopRecovered message) {
            var pending = recoveredStopping.get(message.key().leaseId());
            if (pending == null) return;
            var call = pending.calls.get(message.key());
            if (call == null || !call.token().equals(message.callId())) return;
            pending.calls.remove(message.key());
            if (message.failure() instanceof java.util.concurrent.RejectedExecutionException) {
                metrics.onRejected();
                failRecoveredStopping(
                        message.key().leaseId(), merak.api.GraphEvolutionException.Reason.LIMIT);
                return;
            }
            if (message.failure() != null
                    || message.status() == merak.api.StopRecoveryStatus.UNKNOWN
                    || message.status() == merak.api.StopRecoveryStatus.EFFECT_OBSERVED) {
                failRecoveredStopping(
                        message.key().leaseId(),
                        message.status() == merak.api.StopRecoveryStatus.EFFECT_OBSERVED
                                ? merak.api.GraphEvolutionException.Reason.STOP_UNSUPPORTED
                                : merak.api.GraphEvolutionException.Reason.STOP_NOT_CONFIRMED);
                return;
            }
            if (message.status() == merak.api.StopRecoveryStatus.STOPPED_NO_EFFECT) {
                pending.resolved.add(message.key());
                var target = message.key().attempt();
                boolean complete =
                        pending.bindings.keySet().stream()
                                .filter(key -> key.attempt().equals(target))
                                .allMatch(pending.resolved::contains);
                if (complete) {
                    evolutionHolds.resolveStopping(
                            message.key().leaseId(), target, pending.prepared.owner().ownerEpoch());
                    historicalEffects.computeIfPresent(
                            target,
                            (attempt, entry) ->
                                    entry.resolved(pending.prepared.owner().ownerEpoch()));
                    historicalBindings.keySet().removeIf(key -> key.attempt().equals(target));
                    effectViews.remove(target);
                    var scope = scope(pending.prepared.owner());
                    if (scope != null)
                        scope.coordinator.frameworkEvent(
                                pending.prepared.owner(),
                                new merak.api.TaskEvent(
                                        "merak.graph",
                                        "STOP_TARGET_RECOVERED",
                                        Values.copyOf(
                                                Map.of(
                                                        "leaseId",
                                                        message.key().leaseId().toString(),
                                                        "targetAttempt",
                                                        target.id().toString()))));
                }
                checkRecoveredStopping(message.key().leaseId());
            } else scheduleEvolutionHold(message.key().leaseId());
        }

        private void failRecoveredStopping(
                UUID id, merak.api.GraphEvolutionException.Reason reason) {
            var pending = recoveredStopping.get(id);
            if (pending == null) return;
            var failure = new merak.api.GraphEvolutionException(reason);
            boolean waiting = !pending.waiters.isEmpty();
            var source = pending.prepared.owner();
            clearRecoveredStopping(id, failure);
            releaseEvolutionHold(id);
            if (!waiting
                    && scope(source) != null
                    && scope(source).coordinator.acceptsTaskMetadata(source))
                completed(
                        new NodeCompleted(
                                UUID.randomUUID(),
                                source,
                                Values.empty(),
                                Values.empty(),
                                failure));
        }

        private void clearRecoveredStopping(UUID id, Throwable failure) {
            var pending = recoveredStopping.remove(id);
            if (pending == null) return;
            pending.calls.values().forEach(call -> runStopEffect(call.call()::cancel));
            pending.calls.clear();
            pending.bindings.clear();
            pending.resolved.clear();
            pending.prepared.stoppedAttempts().values().forEach(stoppingAttempts::remove);
            for (var waiter : pending.waiters) {
                waiter.reply().completeExceptionally(failure);
                waiter.ticket().close();
            }
            pending.waiters.clear();
        }

        private void scheduleEvolutionHold(UUID id) {
            var deadline = evolutionHolds.deadline(id).orElse(null);
            if (deadline == null) return;
            long slice =
                    stoppingPreparations.containsKey(id)
                            ? Duration.ofMillis(10).toNanos()
                            : recoveredStopping.containsKey(id)
                                    ? Duration.ofMillis(100).toNanos()
                                    : MAX_TIMER_SLICE_NANOS;
            timers.startSingleTimer(
                    new EvolutionHoldTimer(id),
                    Duration.ofNanos(Math.max(1, Math.min(deadline.remainingNanos(), slice))));
        }

        private void expireEvolutionHolds() {
            for (var id : evolutionHolds.expired(java.time.Instant.now())) releaseEvolutionHold(id);
        }

        private void releaseEvolutionHolds(merak.api.AttemptIdentity owner) {
            for (var hold : evolutionHolds.owned(owner)) releaseEvolutionHold(hold.leaseId());
            for (var id : evolutionHolds.controlledBarriers(owner.node())) releaseEvolutionHold(id);
        }

        private void releaseEvolutionHold(UUID id) {
            clearRecoveredStopping(
                    id,
                    new merak.api.GraphEvolutionException(
                            merak.api.GraphEvolutionException.Reason.CANCELLED));
            var patch = revokingPatches.get(id);
            if (patch != null) {
                var reason =
                        evolutionHolds.expired(id, java.time.Instant.now())
                                ? merak.api.GraphEvolutionException.Reason.HOLD_EXPIRED
                                : merak.api.GraphEvolutionException.Reason.CANCELLED;
                finishEvolution(patch, null, new merak.api.GraphEvolutionException(reason));
                return;
            }
            var pending = stoppingPreparations.get(id);
            if (pending != null && evolutionHolds.expired(id, java.time.Instant.now()))
                pending.request()
                        .reply()
                        .completeExceptionally(
                                new merak.api.GraphEvolutionException(
                                        merak.api.GraphEvolutionException.Reason
                                                .STOP_NOT_CONFIRMED));
            discardStopping(id);
            var prepared = evolutionHolds.remove(id).orElse(null);
            var barrier = evolutionHolds.removeBarrier(id).orElse(null);
            if (prepared == null && barrier == null) return;
            timers.cancel(new EvolutionHoldTimer(id));
            var scope =
                    scopes.get(
                            prepared == null
                                    ? barrier.controller().path()
                                    : prepared.owner().node().path());
            if (scope == null) return;
            var terminal =
                    prepared == null
                            ? scope.coordinator.releaseBarrier(id)
                            : scope.coordinator.releaseHold(id);
            if (prepared != null)
                scope.coordinator.frameworkEvent(
                        prepared.owner(),
                        new merak.api.TaskEvent(
                                "merak.graph",
                                "REGION_RELEASED",
                                Values.of("leaseId", id.toString())));
            terminal.ifPresent(result -> scopeFinished(scope, result));
        }

        private void registerScope(Scope scope) {
            recordScopeOrigin(scope);
            scope.coordinator
                    .index()
                    .scopeOrigin()
                    .ifPresent(origin -> effectScopes.put(scope.path, origin));
            if (!stopTracking) stopTracking = ScopeHistoryCheckpoint.required(scope.graph());
            if (scope.graph().evolutionRegions().isEmpty()) {
                scopes.put(scope.path, scope);
                return;
            }
            try {
                var barriers =
                        evolutionHolds.prepareRegions(
                                scope.graph(),
                                scope.coordinator.index().topologySnapshot(),
                                java.time.Instant.now(),
                                System.nanoTime());
                recordHoldIssues();
                for (var barrier : barriers) {
                    scope.coordinator.barrier(barrier);
                    scheduleEvolutionHold(barrier.leaseId());
                }
                scopes.put(scope.path, scope);
            } catch (RuntimeException failure) {
                for (var id : evolutionHolds.inScope(scope.path)) {
                    clearRecoveredStopping(id, new CancellationException("Scope closed"));
                    evolutionHolds.remove(id);
                    evolutionHolds.removeBarrier(id);
                    timers.cancel(new EvolutionHoldTimer(id));
                }
                if (scope.parent != null)
                    scope.coordinator.terminate(MerakJobResult.Status.FAILED, failure);
                throw failure;
            }
        }

        private static void recordScopeOrigin(Scope scope) {
            var parent = scope.parent;
            var kind =
                    parent == null
                            ? ScopeHistoryCheckpoint.Kind.ROOT
                            : parent instanceof Expansion
                                    ? ScopeHistoryCheckpoint.Kind.FAN_OUT
                                    : parent instanceof LoopExecution
                                            ? ScopeHistoryCheckpoint.Kind.LOOP
                                            : ScopeHistoryCheckpoint.Kind.EVOLUTION;
            String definition =
                    parent == null
                            ? ""
                            : parent instanceof Expansion expansion
                                    ? expansion.definition.name()
                                    : parent instanceof LoopExecution loop
                                            ? loop.definition.name()
                                            : ((EvolutionExecution) parent).request.operationId();
            String handler =
                    scope.graph()
                            .graphReference()
                            .map(merak.graph.GraphReference::handlerVersion)
                            .orElseGet(
                                    () ->
                                            parent instanceof EvolutionExecution evolution
                                                    ? evolution.policy.handlerVersion()
                                                    : parent == null
                                                            ? ""
                                                            : parent.owner
                                                                    .coordinator
                                                                    .index()
                                                                    .scopeOrigin()
                                                                    .map(
                                                                            ScopeHistoryCheckpoint
                                                                                            .Origin
                                                                                    ::handlerVersion)
                                                                    .orElse(""));
            scope.coordinator
                    .index()
                    .recordScopeOrigin(
                            new ScopeHistoryCheckpoint.Origin(
                                    scope.path,
                                    scope.coordinator.index().iteration(),
                                    kind,
                                    parent == null
                                            ? Optional.empty()
                                            : Optional.of(parent.staged.attempt()),
                                    definition,
                                    scope.child == null ? -1 : scope.child.ordinal(),
                                    parent == null
                                            ? 0
                                            : parent.owner.coordinator.topologyRevision(),
                                    scope.depth,
                                    scope.depthLimit,
                                    handler,
                                    parent instanceof EvolutionExecution evolution
                                            ? Optional.of(evolution.request.mode())
                                            : Optional.empty()));
        }

        private void evolutionCompiled(EvolutionCompiled message) {
            if (expireIfNeeded()) return;
            var existing = childControls.get(message.attempt());
            if (!(existing instanceof EvolutionExecution control)
                    || !control.token.equals(message.token())) {
                coordinator.rejected(merak.api.CompletionRejection.WRONG_NODE_INSTANCE);
                return;
            }
            control.compilationTask = null;
            if (expireEvolutionAttempt(control)) return;
            try {
                validateEvolutionAdmissionDeadline(control);
            } catch (RuntimeException invalid) {
                finishEvolution(control, null, invalid);
                return;
            }
            if (message.failure() != null) {
                var failure =
                        message.failure() instanceof merak.api.GraphEvolutionException
                                ? message.failure()
                                : new merak.api.GraphEvolutionException(
                                        message.failure()
                                                        instanceof
                                                        merak.graph.GraphDefinitionException
                                                                        definition
                                                ? definition.reason()
                                                : merak.api.GraphEvolutionException.Reason
                                                        .INVALID_DOCUMENT);
                finishEvolution(control, null, failure);
                return;
            }
            evolutionEvent(control, merak.api.GraphEvolutionSnapshot.Phase.VALIDATED, null);
            if (control.policy.authorization().isPresent()) {
                control.authorizedCandidate = message;
                authorizeEvolution(
                        control, merak.graph.GraphEvolutionAuthorization.Stage.BEFORE_APPLY);
                return;
            }
            applyEvolutionCandidate(message);
        }

        private void applyEvolutionCandidate(EvolutionCompiled message) {
            var existing = childControls.get(message.attempt());
            if (!(existing instanceof EvolutionExecution control)
                    || !control.token.equals(message.token())) return;
            control.authorizedCandidate = null;
            if (message.patch() != null) {
                acceptPatch(control, message.patch());
                return;
            }
            try {
                var compiled = message.compiled();
                var graph = compiled.graph();
                var limits = control.policy.limits();
                boolean segment =
                        control.request.mode() == merak.api.GraphEvolutionMode.CONTINUE_WITH_GRAPH;
                if (segment) validateSegmentBoundary(control.owner, message.attempt());
                var node = control.owner.graph().nodes().get(message.attempt().node().nodeId());
                if (node.executionPolicy().retry().enabled()) {
                    // Dynamic descendants must not bypass the parent's retry effect contract.
                    for (var contract : compiled.manifest().tasks())
                        if (contract.effect() == merak.graph.TaskDescriptor.Effect.WRITE
                                && contract.recovery()
                                        != merak.graph.TaskDescriptor.Recovery.IDEMPOTENT)
                            throw new merak.api.GraphEvolutionException(
                                    merak.api.GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY);
                }
                var cost = compiled.cost();
                int baseDepth = control.owner.depth + (segment ? 0 : 1);
                if ((long) baseDepth + cost.templateDepth() - 1 > control.owner.depthLimit)
                    throw new merak.api.GraphEvolutionException(
                            merak.api.GraphEvolutionException.Reason.LIMIT);
                var admitted =
                        evolutionBudget()
                                .candidate(
                                        limits,
                                        cost,
                                        control.request.mode(),
                                        control.owner.depth,
                                        0);
                var parameters = ExpansionValues.freeze(control.request.parameters());
                try {
                    graph.inputSchema().ifPresent(schema -> schema.validateAndFreeze(parameters));
                    BindingResolver.validateParameters(graph, parameters);
                } catch (IllegalArgumentException invalid) {
                    throw new merak.api.GraphEvolutionException(
                            merak.api.GraphEvolutionException.Reason.INPUT_CONTRACT);
                }
                validateEvolutionAdmissionDeadline(control);
                String path = control.owner.path + "e." + message.attempt().id() + "/";
                var admission =
                        evolutionOperations.prepareAdmission(
                                control.operation,
                                path,
                                0,
                                0,
                                compiled.manifest(),
                                cost,
                                graph.nodes().size());
                submission.resources().admitExpansionNodes(graph.nodes().size());
                evolutionBudget().apply(admitted);
                submission.resources().publishEvolutionUsage();
                control.compiled = compiled;
                evolutionOperations.admit(control.operation, admission);
                timers.cancel(new EvolutionAdmissionTimer(control.staged.attempt(), control.token));
                var childCoordinator =
                        control.owner.coordinator.childScope(
                                graph, parameters, path, message.attempt().node().iteration());
                var job =
                        new merak.api.MerakJob(
                                submission.job().name(),
                                graph,
                                parameters,
                                submission.job().timeout());
                job.setExtData(submission.job().getExtData());
                var execution =
                        new Submit(
                                submission.id(),
                                job,
                                submission.started(),
                                submission.identities(),
                                submission.snapshot(),
                                childCoordinator.index(),
                                submission.resources());
                var child =
                        new Scope(
                                path,
                                control.owner.depth + (segment ? 0 : 1),
                                Math.min(control.owner.depthLimit, limits.maxDepth()),
                                childCoordinator,
                                execution,
                                control,
                                null);
                registerScope(child);
                control.activePaths.add(path);
                evolutionEvent(control, merak.api.GraphEvolutionSnapshot.Phase.APPLIED, null);
                scheduleReady();
            } catch (RuntimeException invalid) {
                finishEvolution(control, null, invalid);
            }
        }

        private void acceptPatch(
                EvolutionExecution control,
                merak.graph.GraphEvolutionPolicy.CompiledPatch compiled) {
            var staged = control.staged;
            var scope = control.owner;
            RuntimeTopology.Change change;
            Values output;
            EvolutionBudget.Candidate admitted;
            merak.api.GraphEvolutionResult receipt;
            EvolutionOperations.Admission admission;
            try {
                validateEvolutionAdmissionDeadline(control);
                expireEvolutionHolds();
                var eligible = new java.util.HashSet<String>();
                dispatchLeases.forEach(
                        (attempt, lease) -> {
                            if (attempt.node().path().equals(scope.path)
                                    && lease.state() == DispatchGate.State.ISSUED)
                                eligible.add(attempt.node().nodeId());
                        });
                var stopped =
                        control.holdId() == null
                                ? Map.<String, merak.api.AttemptIdentity>of()
                                : evolutionHolds
                                        .require(
                                                control.holdId(),
                                                staged.attempt(),
                                                control.request.expectedTopologyRevision(),
                                                java.time.Instant.now())
                                        .prepared()
                                        .stoppedAttempts();
                change =
                        scope.coordinator.preparePatch(
                                compiled.graph(),
                                control.request.expectedTopologyRevision(),
                                staged.attempt(),
                                compiled.replacedNodes(),
                                eligible,
                                stopped);
                evolutionHolds.validatePatch(
                        control.holdId(), staged.attempt(), change, java.time.Instant.now());
                try {
                    BindingResolver.validateParameters(
                            compiled.graph(), scope.execution.job().parameters());
                } catch (IllegalArgumentException invalid) {
                    throw new merak.api.GraphEvolutionException(
                            merak.api.GraphEvolutionException.Reason.INPUT_CONTRACT);
                }
                var limits = control.policy.limits();
                if ((long) scope.depth + compiled.templateDepth() - 1 > scope.depthLimit)
                    throw new merak.api.GraphEvolutionException(
                            merak.api.GraphEvolutionException.Reason.LIMIT);
                long generation =
                        change.after().nodes().values().stream()
                                .mapToLong(RuntimeTopology.NodeVersion::generation)
                                .max()
                                .orElse(0);
                admitted =
                        evolutionBudget()
                                .candidate(
                                        limits,
                                        compiled.cost(),
                                        control.request.mode(),
                                        scope.depth,
                                        generation);
                admission =
                        evolutionOperations.prepareAdmission(
                                control.operation,
                                scope.path,
                                change.before().revision(),
                                change.after().revision(),
                                compiled.manifest(),
                                compiled.cost(),
                                patchInstanceCost(change),
                                control.retiredRegions);
                var activation = activations.get(staged.attempt());
                if (activation == null)
                    throw new merak.api.GraphEvolutionException(
                            merak.api.GraphEvolutionException.Reason.STALE_ATTEMPT);
                receipt =
                        new merak.api.GraphEvolutionResult(
                                control.request.operationId(),
                                control.request.mode(),
                                control.request.contentHash(),
                                Values.empty(),
                                Values.of("topologyRevision", change.after().revision()));
                try {
                    output =
                            BindingResolver.output(
                                    activation.node().bindings(),
                                    scope.execution.job().parameters(),
                                    activation.inputs(),
                                    activation.inputResults(),
                                    staged.output().mergedWith(receipt.toValues()),
                                    staged.result());
                } catch (IllegalArgumentException invalid) {
                    throw new merak.api.GraphEvolutionException(
                            merak.api.GraphEvolutionException.Reason.INPUT_CONTRACT);
                }
                evolutionOutputBytes(
                        Map.of(
                                "output",
                                ExpansionValues.document(output),
                                "result",
                                ExpansionValues.document(staged.result())),
                        limits.maxDocumentBytes());
                var clock = attemptDeadlines.get(staged.attempt());
                if (clock != null) {
                    var expired = clock.expire(System.nanoTime());
                    if (expired != null) {
                        finishEvolution(control, null, expired);
                        return;
                    }
                }
            } catch (RuntimeException invalid) {
                finishEvolution(control, null, invalid);
                return;
            }
            var revoked = new java.util.ArrayList<DispatchGate.Lease>();
            for (String id : change.changed())
                scope.coordinator
                        .attempt(id)
                        .filter(
                                attempt ->
                                        scope.coordinator.nodeSnapshot(id).state()
                                                == merak.api.NodeState.QUEUED)
                        .ifPresent(attempt -> revoked.add(dispatchLeases.get(attempt)));
            if (!revoked.isEmpty()) {
                preparePatchRevocation(control, compiled, change, revoked);
                return;
            }
            var clock = attemptDeadlines.get(staged.attempt());
            if (clock != null) {
                var expired = clock.finish(System.nanoTime());
                if (expired != null) {
                    finishEvolution(control, null, expired);
                    return;
                }
            }
            ExecutionCoordinator.Transition transition;
            try {
                transition =
                        dispatchGate.revokeAtomically(
                                revoked,
                                () -> {
                                    validateEvolutionAdmissionDeadline(control);
                                    if (control.nodeReservation == null)
                                        submission
                                                .resources()
                                                .admitExpansionNodes(patchInstanceCost(change));
                                    else control.nodeReservation.commit();
                                },
                                () -> {
                                    var accepted =
                                            scope.coordinator.completePatch(
                                                    staged.eventId(),
                                                    staged.attempt(),
                                                    change,
                                                    output,
                                                    staged.result());
                                    evolutionOperations.admit(control.operation, admission);
                                    control.operation.finish(receipt, null);
                                    return accepted;
                                });
            } catch (merak.api.GraphEvolutionException
                    | java.util.concurrent.RejectedExecutionException invalid) {
                finishEvolution(control, null, invalid);
                return;
            }
            evolutionBudget().apply(admitted);
            submission.resources().publishEvolutionUsage();
            evolutionEvent(control, merak.api.GraphEvolutionSnapshot.Phase.APPLIED, null);
            evolutionEvent(control, merak.api.GraphEvolutionSnapshot.Phase.COMPLETED, null);
            timers.cancel(new EvolutionAdmissionTimer(control.staged.attempt(), control.token));
            for (var lease : revoked) {
                stopAttempt(lease.attempt());
                timers.cancel(new NodeBudgetTimer(lease.attempt().node()));
                retryBudgets.remove(lease.attempt().node());
            }
            clearPatchRevocation(control);
            childControls.remove(staged.attempt());
            finishExpansionMetrics(control, true);
            stopAttempt(staged.attempt());
            timers.cancel(new NodeBudgetTimer(staged.attempt().node()));
            retryBudgets.remove(staged.attempt().node());
            finishEvolutionWaiters(control.operation);
            drainRecoveryMessages();
            transition.terminal().ifPresent(result -> scopeFinished(scope, result));
            if (!coordinator.isFinished()) scheduleReady();
        }

        private void preparePatchRevocation(
                EvolutionExecution control,
                merak.graph.GraphEvolutionPolicy.CompiledPatch compiled,
                RuntimeTopology.Change change,
                List<DispatchGate.Lease> revoked) {
            try {
                var scope = control.owner;
                var attempt = control.staged.attempt();
                var names = new java.util.LinkedHashSet<>(change.changed());
                names.retainAll(change.before().nodes().keySet());
                var request =
                        merak.api.PrepareEvolutionRequest.stopping(
                                control.request.expectedTopologyRevision(),
                                names,
                                control.policy.holdLimits().maxTtl());
                var closing =
                        evolutionHolds.closingFor(
                                request, scope.coordinator.index().topologySnapshot());
                control.nodeReservation =
                        submission.resources().reserveExpansionNodes(patchInstanceCost(change));
                var admitted = new merak.api.PreparedEvolution[1];
                var prepared =
                        dispatchGate.revokeAtomically(
                                revoked,
                                () -> {
                                    admitted[0] =
                                            evolutionHolds.prepareDispatchRevocation(
                                                    attempt,
                                                    request,
                                                    scope.coordinator.index().topologySnapshot(),
                                                    control.policy.holdLimits(),
                                                    java.time.Instant.now(),
                                                    System.nanoTime());
                                    recordHoldIssues();
                                    try {
                                        scope.coordinator.hold(admitted[0]);
                                    } catch (RuntimeException failure) {
                                        evolutionHolds.remove(admitted[0].leaseId());
                                        throw failure;
                                    }
                                },
                                () -> admitted[0]);
                control.dispatchHold = prepared;
                control.pendingPatch = compiled;
                var targets = new LinkedHashMap<merak.api.AttemptIdentity, DispatchGate.Lease>();
                revoked.forEach(lease -> targets.put(lease.attempt(), lease));
                control.revokedDispatches = Map.copyOf(targets);
                revokingPatches.put(prepared.leaseId(), control);
                targets.keySet()
                        .forEach(target -> stoppingAttempts.put(target, prepared.leaseId()));
                closing.forEach(this::releaseEvolutionHold);
                for (var target : targets.keySet()) {
                    stopAttempt(target);
                    timers.cancel(new NodeBudgetTimer(target.node()));
                    retryBudgets.remove(target.node());
                }
                scope.coordinator.frameworkEvent(
                        attempt,
                        new merak.api.TaskEvent(
                                "merak.graph",
                                "DISPATCH_REVOKED",
                                Values.copyOf(
                                        Map.of(
                                                "operationId",
                                                control.request.operationId(),
                                                "leaseId",
                                                prepared.leaseId().toString(),
                                                "nodes",
                                                List.copyOf(names)))));
                scheduleEvolutionHold(prepared.leaseId());
            } catch (RuntimeException failure) {
                finishEvolution(control, null, failure);
            }
        }

        private static int patchInstanceCost(RuntimeTopology.Change change) {
            return Math.toIntExact(
                    change.changed().stream().filter(change.after().nodes()::containsKey).count());
        }

        private void checkPatchRevocation(EvolutionExecution control) {
            if (childControls.get(control.staged.attempt()) != control
                    || control.dispatchHold == null) return;
            var id = control.dispatchHold.leaseId();
            if (evolutionHolds.expired(id, java.time.Instant.now())) {
                finishEvolution(
                        control,
                        null,
                        new merak.api.GraphEvolutionException(
                                merak.api.GraphEvolutionException.Reason.HOLD_EXPIRED));
                return;
            }
            if (control.dispatchHold.stopPhase()
                    == merak.api.PreparedEvolution.StopPhase.CONFIRMED) {
                scheduleEvolutionHold(id);
                return;
            }
            if (control.recoverDispatchRevocation) {
                scheduleEvolutionHold(id);
                return;
            }
            if (control.authorizationToken != null) {
                scheduleEvolutionHold(id);
                return;
            }
            if (control.revokedDispatches.entrySet().stream()
                    .anyMatch(
                            entry ->
                                    leases.containsKey(entry.getKey())
                                            || !entry.getValue().stopProof().confirmed())) {
                scheduleEvolutionHold(id);
                return;
            }
            try {
                control.owner.coordinator.confirmStopping(id);
                control.dispatchHold =
                        evolutionHolds.confirm(
                                id,
                                control.owner.coordinator.index().topologySnapshot(),
                                control.revokedDispatches);
                control.owner.coordinator.confirmedHold(control.dispatchHold);
                control.owner.coordinator.frameworkEvent(
                        control.staged.attempt(),
                        new merak.api.TaskEvent(
                                "merak.graph",
                                "DISPATCH_STOP_CONFIRMED",
                                Values.of("operationId", control.request.operationId())));
                if (control.policy.authorization().isPresent())
                    authorizeEvolution(
                            control, merak.graph.GraphEvolutionAuthorization.Stage.BEFORE_COMMIT);
                else acceptPatch(control, control.pendingPatch);
            } catch (RuntimeException failure) {
                finishEvolution(control, null, failure);
            }
        }

        private void clearPatchRevocation(EvolutionExecution control) {
            if (control.nodeReservation != null) {
                control.nodeReservation.close();
                control.nodeReservation = null;
            }
            var prepared = control.dispatchHold;
            control.dispatchHold = null;
            control.pendingPatch = null;
            if (prepared == null) return;
            revokingPatches.remove(prepared.leaseId());
            control.revokedDispatches
                    .keySet()
                    .forEach(attempt -> stoppingAttempts.remove(attempt, prepared.leaseId()));
            control.revokedDispatches = Map.of();
            prepared.stoppedAttempts()
                    .values()
                    .forEach(attempt -> stoppingAttempts.remove(attempt, prepared.leaseId()));
            releaseEvolutionHold(prepared.leaseId());
        }

        private void recoverPatchRevocation(EvolutionExecution control) {
            if (childControls.get(control.staged.attempt()) != control
                    || expireIfNeeded()
                    || expireEvolutionAttempt(control)) return;
            var id = control.dispatchHold.leaseId();
            try {
                validateEvolutionAdmissionDeadline(control);
                if (evolutionHolds.expired(id, java.time.Instant.now()))
                    throw new merak.api.GraphEvolutionException(
                            merak.api.GraphEvolutionException.Reason.HOLD_EXPIRED);
                for (var target :
                        evolutionHolds
                                .pendingDispatches()
                                .getOrDefault(evolutionHolds.issueId(id), List.of())) {
                    var entry = historicalEffects.get(target.attempt());
                    RevokedDispatchCheckpoint.validateEffect(target, entry);
                    historicalEffects.put(
                            target.attempt(),
                            entry.resolved(control.staged.attempt().ownerEpoch()));
                    evolutionHolds.resolveDispatch(
                            id, target.attempt(), control.staged.attempt().ownerEpoch());
                }
                control.owner.coordinator.confirmStopping(id);
                control.dispatchHold =
                        evolutionHolds.confirmRestored(
                                id, control.owner.coordinator.index().topologySnapshot());
                control.owner.coordinator.confirmedHold(control.dispatchHold);
                control.recoverDispatchRevocation = false;
                control.dispatchHold
                        .stoppedAttempts()
                        .values()
                        .forEach(attempt -> stoppingAttempts.remove(attempt, id));
                control.owner.coordinator.frameworkEvent(
                        control.staged.attempt(),
                        new merak.api.TaskEvent(
                                "merak.graph",
                                "DISPATCH_REVOCATION_RECOVERED",
                                Values.of("operationId", control.request.operationId())));
                if (control.policy.authorization().isPresent())
                    authorizeEvolution(
                            control, merak.graph.GraphEvolutionAuthorization.Stage.BEFORE_COMMIT);
                else acceptPatch(control, control.pendingPatch);
            } catch (RuntimeException failure) {
                finishEvolution(control, null, failure);
            }
        }

        private void evolutionEvent(
                EvolutionExecution control,
                merak.api.GraphEvolutionSnapshot.Phase phase,
                merak.api.GraphEvolutionException.Reason reason) {
            boolean resultAvailable =
                    phase == merak.api.GraphEvolutionSnapshot.Phase.COMPLETED
                            || phase == merak.api.GraphEvolutionSnapshot.Phase.REJECTED
                            || phase == merak.api.GraphEvolutionSnapshot.Phase.FAILED;
            submission
                    .nodes()
                    .publishEvolution(
                            control.staged.attempt(),
                            control.operation,
                            phase,
                            control.operation.accepted(),
                            control.owner.coordinator.topologyRevision(),
                            java.util.Optional.ofNullable(reason),
                            resultAvailable && control.operation.receipt() != null)
                    .ifPresent(
                            snapshot ->
                                    control.owner.coordinator.frameworkEvent(
                                            control.staged.attempt(),
                                            new merak.api.TaskEvent(
                                                    "merak.graph",
                                                    "EVOLUTION",
                                                    snapshot.eventMetadata())));
        }

        private void finishEvolution(
                EvolutionExecution control,
                ExecutionCoordinator.Terminal terminal,
                Throwable failure) {
            if (childControls.get(control.staged.attempt()) != control
                    || !control.leader
                    || control.operation.terminal()) return;
            if (control.compilationTask != null) control.compilationTask.cancel(true);
            abortScopes(new java.util.ArrayList<>(control.activePaths));
            merak.api.GraphEvolutionResult receipt = null;
            if (failure == null)
                try {
                    var tail =
                            terminal.outputs().entrySet().stream()
                                    .map(
                                            entry ->
                                                    completedTail(
                                                            control,
                                                            entry.getKey(),
                                                            entry.getValue()))
                                    .flatMap(Optional::stream)
                                    .findFirst();
                    if (tail.isPresent()) {
                        // Earlier segment names and contributions cannot overwrite the final
                        // segment's exports.
                        var last = tail.orElseThrow();
                        receipt =
                                new merak.api.GraphEvolutionResult(
                                        control.request.operationId(),
                                        control.request.mode(),
                                        control.request.contentHash(),
                                        last.outputs(),
                                        last.result());
                    } else {
                        var encoded = new LinkedHashMap<String, Object>();
                        terminal.outputs()
                                .forEach(
                                        (name, values) ->
                                                encoded.put(
                                                        name, ExpansionValues.document(values)));
                        receipt =
                                new merak.api.GraphEvolutionResult(
                                        control.request.operationId(),
                                        control.request.mode(),
                                        control.request.contentHash(),
                                        Values.copyOf(encoded),
                                        terminal.result());
                    }
                } catch (RuntimeException invalid) {
                    failure =
                            new merak.api.GraphEvolutionException(
                                    merak.api.GraphEvolutionException.Reason.INPUT_CONTRACT);
                }
            if (failure == null)
                try {
                    evolutionOutputBytes(
                            receipt.toValues().asMap(), control.policy.limits().maxDocumentBytes());
                } catch (merak.api.GraphEvolutionException limit) {
                    failure = limit;
                }
            if (failure != null
                    && control.request.failurePolicy()
                            == merak.api.GraphEvolutionRequest.FailurePolicy.RETURN_OUTCOME)
                receipt =
                        merak.api.GraphEvolutionResult.failed(
                                control.request,
                                control.operation.accepted(),
                                evolutionFailureReason(failure, control.operation.accepted()));
            control.operation.finish(
                    failure == null
                                    || control.request.failurePolicy()
                                            == merak.api.GraphEvolutionRequest.FailurePolicy
                                                    .RETURN_OUTCOME
                            ? receipt
                            : null,
                    failure);
            evolutionEvent(
                    control,
                    failure == null
                            ? merak.api.GraphEvolutionSnapshot.Phase.COMPLETED
                            : control.operation.accepted()
                                    ? merak.api.GraphEvolutionSnapshot.Phase.FAILED
                                    : merak.api.GraphEvolutionSnapshot.Phase.REJECTED,
                    failure == null
                            ? null
                            : evolutionFailureReason(failure, control.operation.accepted()));
            finishEvolutionWaiters(control.operation);
            drainRecoveryMessages();
        }

        private Optional<merak.api.GraphEvolutionResult> completedTail(
                EvolutionExecution control, String node, Values output) {
            if (control.request.mode() != merak.api.GraphEvolutionMode.CONTINUE_WITH_GRAPH
                    || output.get(merak.api.GraphEvolutionResult.OUTPUT_KEY).isEmpty())
                return Optional.empty();
            merak.api.GraphEvolutionResult receipt;
            try {
                receipt = merak.api.GraphEvolutionResult.from(output);
            } catch (IllegalArgumentException invalid) {
                return Optional.empty();
            }
            if (receipt.mode() != merak.api.GraphEvolutionMode.CONTINUE_WITH_GRAPH
                    || !receipt.succeeded()) return Optional.empty();
            var scope = control.operation.admission().orElseThrow().scope();
            return evolutionOperations.entries().stream()
                    .filter(
                            entry ->
                                    entry.key().scope().equals(scope)
                                            && entry.source().node().nodeId().equals(node)
                                            && entry.state() == EvolutionOperations.State.COMPLETED
                                            && entry.accepted()
                                            && receipt.equals(entry.receipt())
                                            && submission.nodes().attemptSucceeded(entry.source()))
                    .map(EvolutionOperations.Entry::receipt)
                    .findFirst();
        }

        private static merak.api.GraphEvolutionException.Reason evolutionFailureReason(
                Throwable failure, boolean accepted) {
            return EvolutionOperations.failureReason(failure, accepted);
        }

        private static void evolutionOutputBytes(Object frozen, int maximum) {
            try {
                ExpansionValues.bytes(frozen, maximum);
            } catch (IllegalArgumentException limit) {
                throw new merak.api.GraphEvolutionException(
                        merak.api.GraphEvolutionException.Reason.LIMIT);
            }
        }

        private void finishEvolutionWaiters(EvolutionOperations.Entry operation) {
            for (var child : new java.util.ArrayList<>(childControls.values()))
                if (child instanceof EvolutionExecution waiter && waiter.operation == operation)
                    finishEvolutionWaiter(waiter, operation.receipt(), operation.failure());
        }

        private void finishEvolutionWaiter(
                EvolutionExecution control,
                merak.api.GraphEvolutionResult receipt,
                Throwable failure) {
            if (childControls.remove(control.staged.attempt()) != control) return;
            clearEvolutionAuthorization(control);
            control.authorizedCandidate = null;
            if (control.awaitingApproval) {
                control.awaitingApproval = false;
                cancelEventWait(control.staged.attempt(), merak.api.WaitSnapshot.Phase.FAILED);
            }
            timers.cancel(new EvolutionAdmissionTimer(control.staged.attempt(), control.token));
            clearPatchRevocation(control);
            if (failure != null
                    && EvolutionOperations.returnsOutcome(
                            control.request, failure, control.operation.accepted())) {
                if (receipt == null)
                    receipt =
                            merak.api.GraphEvolutionResult.failed(
                                    control.request,
                                    control.operation.accepted(),
                                    evolutionFailureReason(failure, control.operation.accepted()));
                failure = null;
            }
            var staged = control.staged;
            Values output = Values.empty(), contribution = staged.result();
            if (failure == null)
                try {
                    var activation = activations.get(staged.attempt());
                    if (activation == null) return;
                    if (control.request.mode() == merak.api.GraphEvolutionMode.CONTINUE_WITH_GRAPH)
                        contribution = contribution.mergedWith(receipt.result());
                    output =
                            BindingResolver.output(
                                    activation.node().bindings(),
                                    control.owner.execution.job().parameters(),
                                    activation.inputs(),
                                    activation.inputResults(),
                                    staged.output().mergedWith(receipt.toValues()),
                                    contribution);
                } catch (RuntimeException invalid) {
                    failure =
                            new merak.api.GraphEvolutionException(
                                    merak.api.GraphEvolutionException.Reason.INPUT_CONTRACT);
                }
            if (failure == null)
                try {
                    evolutionOutputBytes(
                            Map.of(
                                    "output",
                                    ExpansionValues.document(output),
                                    "result",
                                    ExpansionValues.document(contribution)),
                            control.policy.limits().maxDocumentBytes());
                } catch (merak.api.GraphEvolutionException limit) {
                    failure = limit;
                }
            var clock = attemptDeadlines.get(staged.attempt());
            if (clock != null) {
                var expired = clock.finish(System.nanoTime());
                if (expired != null) {
                    if (failure != null) expired.addSuppressed(failure);
                    failure = expired;
                }
            }
            finishExpansionMetrics(control, failure == null);
            queueCompletion(
                    new NodeCompleted(
                            staged.eventId(),
                            staged.attempt(),
                            failure == null ? output : Values.empty(),
                            failure == null ? contribution : Values.empty(),
                            failure,
                            false,
                            staged.selection()));
        }

        private void openChildren(Expansion expansion) {
            for (var child : expansion.state.takeReady(Integer.MAX_VALUE)) {
                var graph = expansion.definition.graph();
                var coordinator =
                        expansion.owner.coordinator.childScope(
                                graph,
                                child.parameters(),
                                child.path(),
                                child.parent().node().iteration());
                var job =
                        new merak.api.MerakJob(
                                submission.job().name(),
                                graph,
                                child.parameters(),
                                submission.job().timeout());
                job.setExtData(submission.job().getExtData());
                var execution =
                        new Submit(
                                submission.id(),
                                job,
                                submission.started(),
                                submission.identities(),
                                submission.snapshot(),
                                coordinator.index(),
                                submission.resources());
                var scope =
                        new Scope(
                                child.path(),
                                expansion.owner.depth + 1,
                                Math.min(
                                        expansion.owner.depthLimit,
                                        expansion.definition.limits().maxDepth()),
                                coordinator,
                                execution,
                                expansion,
                                child);
                registerScope(scope);
                expansion.activePaths.add(child.path());
            }
            submission.nodes().publishFanOut(expansion.state.publicSnapshot());
        }

        private void suspendParentActor(merak.api.AttemptIdentity attempt) {
            var actor = nodes.remove(attempt.node());
            if (actor != null) {
                suspendedActors.add(attempt);
                getContext().stop(actor);
            }
        }

        private void beginLoop(Scope scope, NodeCompleted message) {
            var node = scope.graph().nodes().get(message.attempt().node().nodeId());
            var request = message.loop().orElseThrow();
            var definition = node.loops().get(request.definition());
            if (definition == null)
                throw new merak.api.InvalidLoopRequestException("Undeclared loop definition");
            if (scope.depth + 1L > Math.min(scope.depthLimit, definition.limits().maxDepth()))
                throw new merak.api.LoopLimitExceededException(
                        "Ancestor loop depth limit exceeded");
            if (message.output().get(merak.api.LoopResult.OUTPUT_KEY).isPresent())
                throw new merak.api.InvalidLoopRequestException("Loop output key is reserved");
            var state =
                    LoopState.prepare(
                            message.attempt(),
                            scope.depth,
                            definition,
                            request,
                            submission.resources());
            if (!scope.coordinator.waiting(message.attempt(), merak.api.NodeState.CHILD_WAIT))
                throw new merak.api.InvalidLoopRequestException(
                        "Parent attempt cannot enter child wait");
            var loop = new LoopExecution(scope, message, definition, state);
            childControls.put(message.attempt(), loop);
            scope.coordinator
                    .index()
                    .recordControlOrigin(
                            new ScopeHistoryCheckpoint.ControlOrigin(
                                    ScopeHistoryCheckpoint.Kind.LOOP,
                                    message.attempt(),
                                    definition.name(),
                                    scope.coordinator.topologyRevision(),
                                    scope.depth,
                                    scope.depthLimit,
                                    scope.graph()
                                            .plan()
                                            .nodes()
                                            .get(node.id())
                                            .loops()
                                            .get(definition.name())
                                            .templateHash()));
            suspendParentActor(message.attempt());
            if (state.snapshot().phase() == merak.api.LoopSnapshot.Phase.COMPLETED)
                finishLoop(loop, null);
            else openIteration(loop);
            scheduleReady();
        }

        private void openIteration(LoopExecution loop) {
            var child = loop.state.child();
            var graph = loop.definition.graph();
            var coordinator =
                    loop.owner.coordinator.childScope(
                            graph, child.parameters(), child.path(), child.iteration());
            var job =
                    new merak.api.MerakJob(
                            submission.job().name(),
                            graph,
                            child.parameters(),
                            submission.job().timeout());
            job.setExtData(submission.job().getExtData());
            var execution =
                    new Submit(
                            submission.id(),
                            job,
                            submission.started(),
                            submission.identities(),
                            submission.snapshot(),
                            coordinator.index(),
                            submission.resources());
            var scope =
                    new Scope(
                            child.path(),
                            loop.owner.depth + 1,
                            Math.min(loop.owner.depthLimit, loop.definition.limits().maxDepth()),
                            coordinator,
                            execution,
                            loop,
                            null);
            registerScope(scope);
            loop.activePaths.add(child.path());
            submission.nodes().publishLoop(loop.state.snapshot());
        }

        private void iterationFinished(
                LoopExecution loop, Scope scope, ExecutionCoordinator.Terminal result) {
            if (!loop.state.child().path().equals(scope.path)) {
                coordinator.rejected(merak.api.CompletionRejection.WRONG_NODE_INSTANCE);
                return;
            }
            Throwable failure = result.cause();
            if (result.status() != MerakJobResult.Status.SUCCEEDED && failure == null)
                failure = new IllegalStateException("Loop iteration did not succeed");
            if (failure == null)
                try {
                    loop.state.complete(
                            loop.state.child(), merak.api.LoopStep.from(result.result()));
                    if (loop.state.snapshot().phase() == merak.api.LoopSnapshot.Phase.RUNNING) {
                        openIteration(loop);
                        return;
                    }
                } catch (RuntimeException invalid) {
                    failure =
                            invalid instanceof java.util.concurrent.RejectedExecutionException
                                            || invalid
                                                    instanceof merak.api.LoopLimitExceededException
                                            || invalid instanceof merak.api.GraphEvolutionException
                                    ? invalid
                                    : new merak.api.InvalidLoopRequestException(
                                            "Loop step violates control, state or history contract");
                }
            if (failure != null) loop.state.fail(failure);
            finishLoop(loop, failure);
        }

        private void finishLoop(LoopExecution loop, Throwable failure) {
            if (childControls.remove(loop.staged.attempt()) != loop) return;
            abortScopes(new java.util.ArrayList<>(loop.activePaths));
            submission.nodes().publishLoop(loop.state.snapshot());
            var staged = loop.staged;
            Values output = Values.empty();
            if (failure == null)
                try {
                    var values = loop.state.result().toValues();
                    var activation = activations.get(staged.attempt());
                    if (activation == null) return;
                    output =
                            BindingResolver.output(
                                    activation.node().bindings(),
                                    loop.owner.execution.job().parameters(),
                                    activation.inputs(),
                                    activation.inputResults(),
                                    staged.output().mergedWith(values),
                                    staged.result());
                    ExpansionValues.bytes(
                            Map.of(
                                    "output",
                                    ExpansionValues.document(output),
                                    "result",
                                    ExpansionValues.document(staged.result())),
                            loop.definition.limits().maxOutputBytes());
                } catch (RuntimeException invalid) {
                    failure =
                            new merak.api.InvalidLoopRequestException(
                                    "Loop aggregate violates output limits or bindings");
                }
            var clock = attemptDeadlines.get(staged.attempt());
            if (clock != null) {
                var expired = clock.finish(System.nanoTime());
                if (expired != null) {
                    if (failure != null) expired.addSuppressed(failure);
                    failure = expired;
                }
            }
            finishExpansionMetrics(loop, failure == null);
            queueCompletion(
                    new NodeCompleted(
                            staged.eventId(),
                            staged.attempt(),
                            failure == null ? output : Values.empty(),
                            failure == null ? staged.result() : Values.empty(),
                            failure,
                            true,
                            staged.selection()));
        }

        private void scopeFinished(Scope scope, ExecutionCoordinator.Terminal result) {
            if (scope.parent == null) {
                publish(result);
                return;
            }
            abortScopes(java.util.List.of(scope.path));
            var control = scope.parent;
            control.activePaths.remove(scope.path);
            if (childControls.get(control.staged.attempt()) != control) return;
            if (control instanceof EvolutionExecution evolution) {
                finishEvolution(
                        evolution,
                        result,
                        result.cause() != null
                                ? result.cause()
                                : result.status() == MerakJobResult.Status.SUCCEEDED
                                        ? null
                                        : new IllegalStateException(
                                                "Generated graph did not succeed"));
                return;
            }
            if (control instanceof LoopExecution loop) {
                iterationFinished(loop, scope, result);
                return;
            }
            var expansion = (Expansion) control;
            if (result.cause() != null && expansion.firstFailure == null)
                expansion.firstFailure = result.cause();
            Values outputs = Values.empty();
            if (result.status() == MerakJobResult.Status.SUCCEEDED) {
                var encoded = new LinkedHashMap<String, Object>();
                result.outputs()
                        .forEach(
                                (name, values) ->
                                        encoded.put(name, ExpansionValues.document(values)));
                outputs = Values.copyOf(encoded);
            }
            expansion.state.complete(
                    scope.child, result.status(), outputs, result.result(), result.cause());
            if (expansion.state.phase() == FanOutState.Phase.RUNNING) {
                try {
                    openChildren(expansion);
                } catch (RuntimeException failure) {
                    expansion.state.cancel();
                    finishExpansion(expansion, failure);
                }
            } else finishExpansion(expansion);
        }

        private void finishExpansion(Expansion expansion) {
            finishExpansion(expansion, null);
        }

        private void finishExpansion(Expansion expansion, Throwable admissionFailure) {
            if (childControls.remove(expansion.staged.attempt()) != expansion) return;
            abortScopes(new java.util.ArrayList<>(expansion.activePaths));
            submission.nodes().publishFanOut(expansion.state.publicSnapshot());
            var snapshot = expansion.state.snapshot();
            var staged = expansion.staged;
            Values output = Values.empty(), result = staged.result();
            Throwable failure = admissionFailure;
            if (failure == null && snapshot.phase() != FanOutState.Phase.COMPLETED)
                failure =
                        snapshot.failure().orElse(null) == FanOutState.Failure.CHILD_FAILED
                                        && expansion.firstFailure != null
                                ? expansion.firstFailure
                                : new merak.api.InvalidFanOutRequestException(
                                        "Fan-out failed: "
                                                + snapshot.failure()
                                                        .map(Enum::name)
                                                        .orElse("cancelled"));
            else if (failure == null)
                try {
                    Values values;
                    if (expansion.definition.resultMode()
                            == merak.graph.FanOutDefinition.ResultMode.SINGLE_CHILD) {
                        if (snapshot.children().size() != 1
                                || snapshot.children().get(0).state()
                                        != merak.api.NodeState.SUCCEEDED)
                            throw new IllegalArgumentException(
                                    "Single-child result requires a successful child");
                        values = snapshot.children().get(0).result();
                        result = values;
                    } else {
                        var rows =
                                snapshot.children().stream()
                                        .map(
                                                row ->
                                                        new merak.api.FanOutResult.Item(
                                                                row.ordinal(),
                                                                row.key(),
                                                                row.state(),
                                                                row.output(),
                                                                row.result(),
                                                                row.failureType()))
                                        .toList();
                        values =
                                new merak.api.FanOutResult(expansion.definition.name(), rows)
                                        .toValues();
                    }
                    ExpansionValues.bytes(
                            values.asMap(), expansion.definition.limits().maxOutputBytes());
                    var activation = activations.get(staged.attempt());
                    if (activation == null) return;
                    output =
                            BindingResolver.output(
                                    activation.node().bindings(),
                                    expansion.owner.execution.job().parameters(),
                                    activation.inputs(),
                                    activation.inputResults(),
                                    staged.output().mergedWith(values),
                                    result);
                    ExpansionValues.bytes(
                            Map.of(
                                    "output",
                                    ExpansionValues.document(output),
                                    "result",
                                    ExpansionValues.document(result)),
                            expansion.definition.limits().maxOutputBytes());
                } catch (RuntimeException invalid) {
                    failure =
                            new merak.api.InvalidFanOutRequestException(
                                    "Fan-out aggregate violates output limits or bindings");
                }
            var clock = attemptDeadlines.get(staged.attempt());
            if (clock != null) {
                var expired = clock.finish(System.nanoTime());
                if (expired != null) {
                    if (failure != null) expired.addSuppressed(failure);
                    failure = expired;
                }
            }
            finishExpansionMetrics(expansion, failure == null);
            queueCompletion(
                    new NodeCompleted(
                            staged.eventId(),
                            staged.attempt(),
                            failure == null ? output : Values.empty(),
                            failure == null ? result : Values.empty(),
                            failure,
                            true,
                            staged.selection()));
        }

        private void cancelExpansion(merak.api.AttemptIdentity attempt) {
            var control = childControls.remove(attempt);
            if (control != null) {
                cancelControl(control);
                abortScopes(new java.util.ArrayList<>(control.activePaths));
            }
            drainRecoveryMessages();
        }

        private void cancelControl(ChildControl control) {
            finishExpansionMetrics(control, false);
            if (control instanceof EvolutionExecution evolution) {
                clearEvolutionAuthorization(evolution);
                evolution.authorizedCandidate = null;
                if (evolution.awaitingApproval) {
                    evolution.awaitingApproval = false;
                    cancelEventWait(
                            evolution.staged.attempt(), merak.api.WaitSnapshot.Phase.CANCELLED);
                }
                timers.cancel(
                        new EvolutionAdmissionTimer(evolution.staged.attempt(), evolution.token));
                clearPatchRevocation(evolution);
                var compilation = evolution.compilationTask;
                if (compilation != null) runStopEffect(() -> compilation.cancel(true));
                if (evolution.leader && !evolution.operation.terminal()) {
                    var failure =
                            new java.util.concurrent.CancellationException(
                                    "Graph operation owner was cancelled");
                    evolution.operation.finish(null, failure);
                    evolutionEvent(
                            evolution,
                            merak.api.GraphEvolutionSnapshot.Phase.CANCELLED,
                            merak.api.GraphEvolutionException.Reason.CANCELLED);
                    for (var child : new java.util.ArrayList<>(childControls.values()))
                        if (child instanceof EvolutionExecution waiter
                                && waiter != evolution
                                && waiter.operation == evolution.operation)
                            queueCompletion(
                                    new NodeCompleted(
                                            waiter.staged.eventId(),
                                            waiter.staged.attempt(),
                                            Values.empty(),
                                            Values.empty(),
                                            failure,
                                            false));
                }
            }
            if (control instanceof Expansion expansion) {
                expansion.state.cancel();
                submission.nodes().publishFanOut(expansion.state.publicSnapshot());
            } else if (control instanceof LoopExecution loop) {
                loop.state.cancel();
                submission.nodes().publishLoop(loop.state.snapshot());
            }
        }

        private void finishExpansionMetrics(ChildControl expansion, boolean succeeded) {
            if (expansion.metricsFinished) return;
            expansion.metricsFinished = true;
            var clock = attemptDeadlines.get(expansion.staged.attempt());
            if (clock != null)
                metrics.onNodeFinish(clock.elapsedNanos(System.nanoTime()), succeeded);
        }

        private void abortScopes(java.util.Collection<String> paths) {
            var pending = new java.util.ArrayDeque<>(paths);
            while (!pending.isEmpty()) {
                String path = pending.remove();
                var scope = scopes.remove(path);
                if (scope == null) continue;
                for (var id : evolutionHolds.inScope(path)) {
                    clearRecoveredStopping(id, new CancellationException("Scope aborted"));
                    discardStopping(id);
                    evolutionHolds.remove(id);
                    evolutionHolds.removeBarrier(id);
                    timers.cancel(new EvolutionHoldTimer(id));
                }
                for (var entry : new java.util.ArrayList<>(childControls.entrySet()))
                    if (entry.getKey().node().path().equals(path)) {
                        childControls.remove(entry.getKey());
                        cancelControl(entry.getValue());
                        pending.addAll(entry.getValue().activePaths);
                    }
                scope.coordinator.terminate(
                        MerakJobResult.Status.CANCELLED,
                        new CancellationException("Parent scope closed"));
                for (var attempt : new java.util.ArrayList<>(activations.keySet()))
                    if (attempt.node().path().equals(path)) stopAttempt(attempt);
                for (var node : new java.util.ArrayList<>(retryBudgets.keySet()))
                    if (node.path().equals(path)) {
                        retryBudgets.remove(node);
                        timers.cancel(new NodeBudgetTimer(node));
                    }
                retryWaits.keySet().removeIf(attempt -> attempt.node().path().equals(path));
            }
        }

        private merak.api.AttemptTimeoutException retryBudgetFailure(
                merak.api.AttemptIdentity attempt) {
            var failure =
                    new merak.api.AttemptTimeoutException(
                            attempt, merak.api.AttemptTimeoutException.Phase.RETRY_BUDGET);
            var waiting = retryWaits.get(attempt);
            if (waiting != null) failure.addSuppressed(waiting.failure());
            return failure;
        }

        private void scheduleContinuation(
                merak.api.AttemptIdentity attempt, ContinuationDeadline deadline) {
            if (deadline.queued() && deadline.limited())
                timers.startSingleTimer(
                        new ContinuationTimer(attempt, deadline.id()),
                        Duration.ofNanos(
                                Math.max(
                                        1,
                                        Math.min(
                                                deadline.remaining(System.nanoTime()),
                                                MAX_TIMER_SLICE_NANOS))));
        }

        private void queueCompletion(NodeCompleted message) {
            if (pendingCompletions.putIfAbsent(message.eventId(), message) != null)
                throw new IllegalStateException("Duplicate staged completion");
            getContext().getSelf().tell(new DeferredCompletion(message.eventId()));
        }

        private static Map<String, Object> completionData(NodeCompleted message) {
            return CompletionCheckpoint.encode(message, failureKind(message.failure()));
        }

        private static NodeCompleted completionData(Object raw, long savedEpoch, long epoch) {
            return CompletionCheckpoint.decode(raw, savedEpoch, epoch);
        }

        private OwnerCheckpoint.Capture captureCheckpoint() {
            return captureCheckpoint(false);
        }

        private OwnerCheckpoint.Capture captureCheckpoint(boolean allowTerminal) {
            if (evolutionBudget != null && !evolutionBudget.accountedValidations())
                throw CheckpointValues.invalid(merak.api.InvalidCheckpointException.Reason.GRAPH);
            if (coordinator == null
                    || terminal() && !allowTerminal
                    || execution.job().graphReference().isEmpty())
                throw CheckpointValues.invalid(merak.api.InvalidCheckpointException.Reason.GRAPH);
            var wall = java.time.Instant.now();
            long now = System.nanoTime();
            var scopeImages = new java.util.ArrayList<OwnerCheckpoint.Scope>();
            for (var control : revokingPatches.values())
                if (control.dispatchHold.stopPhase()
                                == merak.api.PreparedEvolution.StopPhase.STOPPING
                        && !control.revokedDispatches.isEmpty()) {
                    var proofs = new java.util.ArrayList<HoldCheckpoint.StopProof>();
                    var pending = new java.util.ArrayList<RevokedDispatchCheckpoint.Target>();
                    for (var entry : control.revokedDispatches.entrySet()) {
                        var lease = entry.getValue();
                        if (!leases.containsKey(entry.getKey()) && lease.stopProof().confirmed())
                            proofs.add(
                                    new HoldCheckpoint.StopProof(
                                            entry.getKey(),
                                            lease.state().name(),
                                            lease.stopProof().checkpoint()));
                        else pending.add(RevokedDispatchCheckpoint.capture(lease));
                    }
                    evolutionHolds.recordRevoking(control.dispatchHold.leaseId(), proofs, pending);
                }
            for (var pending : List.copyOf(stoppingPreparations.values())) {
                if (pending.targets().values().stream()
                        .anyMatch(lease -> lease.stopProof().hasCompletedWrite())) {
                    pending.request()
                            .reply()
                            .completeExceptionally(
                                    new merak.api.GraphEvolutionException(
                                            merak.api.GraphEvolutionException.Reason
                                                    .STOP_UNSUPPORTED));
                    releaseEvolutionHold(pending.prepared().leaseId());
                    continue;
                }
                var proofs = new LinkedHashMap<>(pending.archivedProofs());
                var unresolved = new java.util.ArrayList<>(pending.historicalPending().values());
                var revoked = new java.util.ArrayList<>(pending.historicalRevocations().values());
                for (var entry : pending.targets().entrySet()) {
                    var lease = entry.getValue();
                    var record = stopRecords.get(entry.getKey());
                    if (lease.stopProof().confirmed())
                        proofs.put(
                                entry.getKey(),
                                new HoldCheckpoint.StopProof(
                                        entry.getKey(),
                                        lease.state().name(),
                                        lease.stopProof().checkpoint()));
                    else if (lease.state() == DispatchGate.State.REVOKED)
                        revoked.add(RevokedDispatchCheckpoint.capture(lease));
                    else {
                        if (record == null)
                            throw CheckpointValues.invalid(
                                    merak.api.InvalidCheckpointException.Reason.STATE);
                        unresolved.add(
                                StopRecoveryCheckpoint.capture(lease, record.recoveryBindings()));
                    }
                }
                evolutionHolds.recordStopping(
                        pending.prepared().leaseId(),
                        List.copyOf(proofs.values()),
                        unresolved,
                        revoked);
            }
            var holds =
                    evolutionHolds.issuedCount() == 0
                            ? Optional.<Values>empty()
                            : Optional.of(evolutionHolds.checkpoint(wall, now));
            if (scopeHistoryRequired == null)
                scopeHistoryRequired = ScopeHistoryCheckpoint.required(execution.job().graph());
            boolean evolved =
                    holds.isPresent() || evolutionBudget != null && evolutionBudget.used();
            boolean archiveScopes =
                    scopeHistoryRequired
                            || evolved
                            || stopTracking
                            || submission.nodes().hasChildScopes();
            for (var scope : scopes.values()) {
                String kind =
                        scope.parent == null
                                ? "ROOT"
                                : scope.parent instanceof Expansion
                                        ? "FAN_OUT"
                                        : scope.parent instanceof LoopExecution
                                                ? "LOOP"
                                                : "EVOLUTION";
                String definition =
                        scope.parent == null
                                ? ""
                                : scope.parent instanceof Expansion expansion
                                        ? expansion.definition.name()
                                        : scope.parent instanceof LoopExecution loop
                                                ? loop.definition.name()
                                                : ((EvolutionExecution) scope.parent)
                                                        .request.operationId();
                var link =
                        Map.<String, Object>of(
                                "path",
                                scope.path,
                                "depth",
                                scope.depth,
                                "depthLimit",
                                scope.depthLimit,
                                "kind",
                                kind,
                                "definition",
                                definition,
                                "parent",
                                scope.parent == null
                                        ? java.util.List.of()
                                        : java.util.List.of(
                                                CheckpointValues.attempt(
                                                        scope.parent.staged.attempt())),
                                "ordinal",
                                scope.child == null ? -1 : scope.child.ordinal());
                scopeImages.add(
                        new OwnerCheckpoint.Scope(link, scope.coordinator.captureCheckpoint(true)));
            }
            var controls = new java.util.ArrayList<OwnerCheckpoint.Control>();
            for (var control : childControls.values()) {
                if (control instanceof EvolutionExecution evolution) {
                    var image = evolutionControlImage(evolution, wall, now);
                    controls.add(
                            new OwnerCheckpoint.Control(
                                    Map.of(
                                            "kind",
                                            "EVOLUTION",
                                            "definition",
                                            evolution.request.operationId(),
                                            "staged",
                                            completionData(control.staged),
                                            "metricsFinished",
                                            control.metricsFinished,
                                            "firstFailure",
                                            List.of()),
                                    image::checkpoint));
                    continue;
                }
                boolean fanOut = control instanceof Expansion;
                var expansion = fanOut ? (Expansion) control : null;
                var loop = fanOut ? null : (LoopExecution) control;
                controls.add(
                        new OwnerCheckpoint.Control(
                                Map.of(
                                        "kind",
                                        fanOut ? "FAN_OUT" : "LOOP",
                                        "definition",
                                        fanOut
                                                ? expansion.definition.name()
                                                : loop.definition.name(),
                                        "staged",
                                        completionData(control.staged),
                                        "metricsFinished",
                                        control.metricsFinished,
                                        "firstFailure",
                                        CheckpointFailure.encode(
                                                fanOut ? expansion.firstFailure : null,
                                                fanOut
                                                        ? failureKind(expansion.firstFailure)
                                                        : null)),
                                fanOut
                                        ? expansion.state.captureCheckpoint()
                                        : loop.state.captureCheckpoint()));
            }
            var active = new java.util.ArrayList<Object>();
            activations.forEach(
                    (attempt, activation) ->
                            active.add(
                                    Map.of(
                                            "activation",
                                            OwnerCheckpoint.activation(activation),
                                            "deadline",
                                            attemptDeadlines
                                                    .get(attempt)
                                                    .checkpoint(wall, now)
                                                    .asMap(),
                                            "continuation",
                                            java.util.Optional.ofNullable(
                                                            continuationDeadlines.get(attempt))
                                                    .map(
                                                            value ->
                                                                    value.checkpoint(wall, now)
                                                                            .asMap())
                                                    .stream()
                                                    .toList())));
            var retries = new java.util.ArrayList<Object>();
            retryWaits.forEach(
                    (attempt, wait) ->
                            retries.add(
                                    Map.of(
                                            "attempt",
                                            CheckpointValues.attempt(attempt),
                                            "delay",
                                            wait.delay().checkpoint(wall, now).asMap(),
                                            "failure",
                                            CheckpointFailure.encode(
                                                    wait.failure(), failureKind(wait.failure())))));
            var retryClocks = new java.util.ArrayList<Object>();
            retryBudgets.forEach(
                    (node, clock) ->
                            retryClocks.add(
                                    Map.of(
                                            "node",
                                            CheckpointValues.node(node),
                                            "deadline",
                                            clock.checkpoint(wall, now).asMap())));
            var waits = new java.util.ArrayList<Object>();
            eventWaits.forEach(
                    (attempt, wait) ->
                            waits.add(
                                    Map.of(
                                            "waitId",
                                            wait.snapshot().waitId().toString(),
                                            "staged",
                                            completionData(wait.staged()),
                                            "deadline",
                                            wait.deadline().checkpoint(wall, now).asMap())));
            var state = submission.snapshot().get();
            var body =
                    Values.copyOf(
                            Map.ofEntries(
                                    Map.entry(
                                            "formatVersion",
                                            stopTracking ? 4 : evolved ? 3 : archiveScopes ? 2 : 1),
                                    Map.entry("runId", submission.id().toString()),
                                    Map.entry(
                                            "graph",
                                            CheckpointValues.reference(
                                                    execution
                                                            .job()
                                                            .graphReference()
                                                            .orElseThrow())),
                                    Map.entry("name", execution.job().name()),
                                    Map.entry("timeoutNanos", execution.job().timeout().toNanos()),
                                    Map.entry(
                                            "parameters",
                                            ExpansionValues.document(execution.job().parameters())),
                                    Map.entry("savedAt", wall.toString()),
                                    Map.entry(
                                            "elapsedNanos",
                                            Math.max(0, now - submission.started())),
                                    Map.entry("runState", state.state().name()),
                                    Map.entry("transitions", state.transitionCount()),
                                    Map.entry("budget", budget.checkpoint(wall, now).asMap()),
                                    Map.entry("cursor", scopeCursor),
                                    Map.entry(
                                            "resources",
                                            submission.resources().checkpointData().asMap()),
                                    Map.entry(
                                            "history",
                                            IndexCheckpoint.capture(submission.nodes()).asMap()),
                                    Map.entry(
                                            "journal",
                                            submission.nodes().journalCheckpoint().asMap()),
                                    Map.entry(
                                            "waitHistory",
                                            submission.nodes().waitCheckpoint().asMap()),
                                    Map.entry("active", active),
                                    Map.entry("retryClocks", retryClocks),
                                    Map.entry("retries", retries),
                                    Map.entry("waits", waits),
                                    Map.entry(
                                            "pending",
                                            pendingCompletions.values().stream()
                                                    .map(JobActor::completionData)
                                                    .toList())));
            if (!submission.nodes().taskStateSnapshots().isEmpty()) {
                var data = new LinkedHashMap<>(body.asMap());
                data.put("taskStates", submission.nodes().taskStateCheckpoint().asMap());
                body = Values.copyOf(data);
            }
            if (stopTracking) {
                var entries = new LinkedHashMap<>(historicalEffects);
                stopRecords.forEach(
                        (attempt, record) -> entries.put(attempt, effect(attempt, record)));
                if (entries.size() > configuration.maxRetainedAttemptRecords()
                        || submission.resources().recoveryRecords()
                                != AttemptEffectCheckpoint.recoveryRecords(entries.keySet()))
                    throw CheckpointValues.invalid(
                            merak.api.InvalidCheckpointException.Reason.LIMIT);
                var data = new LinkedHashMap<>(body.asMap());
                data.put(
                        "effectHistory",
                        new AttemptEffectCheckpoint.Image(entries, unknownEffects)
                                .checkpoint()
                                .asMap());
                body = Values.copyOf(data);
            }
            Optional<java.util.function.Supplier<Values>> evolution = Optional.empty();
            if (evolved) {
                var operations = evolutionOperations.captureCheckpoint();
                var journal =
                        submission
                                .nodes()
                                .evolutionSnapshot()
                                .orElseGet(
                                        () ->
                                                new EvolutionJournal(
                                                                submission.id(),
                                                                configuration.maxAttemptsPerRun())
                                                        .snapshot());
                evolution =
                        Optional.of(
                                () -> {
                                    var data =
                                            new LinkedHashMap<String, Object>(
                                                    Map.of(
                                                            "formatVersion",
                                                            holds.isPresent() ? 2 : 1,
                                                            "operations",
                                                            operations.get().asMap(),
                                                            "journal",
                                                            journal.checkpoint().asMap()));
                                    holds.ifPresent(value -> data.put("holds", value.asMap()));
                                    return Values.copyOf(data);
                                });
            }
            return new OwnerCheckpoint.Capture(
                    body,
                    scopeImages,
                    controls,
                    archiveScopes
                            ? Optional.of(
                                    ScopeHistoryCheckpoint.capture(
                                            submission.id(), submission.nodes()))
                            : Optional.empty(),
                    evolution);
        }

        private EvolutionControlCheckpoint.Image evolutionControlImage(
                EvolutionExecution control, java.time.Instant wall, long now) {
            if (control.dispatchHold == null
                    && (control.nodeReservation != null || !control.revokedDispatches.isEmpty()))
                throw CheckpointValues.invalid(merak.api.InvalidCheckpointException.Reason.GRAPH);
            var phase =
                    !control.leader
                            ? EvolutionControlCheckpoint.Phase.FOLLOWING
                            : control.dispatchHold != null
                                            && control.dispatchHold.stopPhase()
                                                    == merak.api.PreparedEvolution.StopPhase
                                                            .STOPPING
                                    ? EvolutionControlCheckpoint.Phase.REVOKING
                                    : control.recoveryAuthorizationRequired
                                            ? EvolutionControlCheckpoint.Phase.REAUTHORIZING
                                            : control.compiled != null
                                                    ? EvolutionControlCheckpoint.Phase.EXECUTING
                                                    : control.authorizationStage != null
                                                            ? EvolutionControlCheckpoint.Phase
                                                                    .AUTHORIZING
                                                            : control.awaitingApproval
                                                                    ? EvolutionControlCheckpoint
                                                                            .Phase.AWAITING_APPROVAL
                                                                    : EvolutionControlCheckpoint
                                                                            .Phase.COMPILING;
            var candidate = Optional.<EvolutionControlCheckpoint.Candidate>empty();
            if (control.compiled != null)
                candidate =
                        Optional.of(
                                new EvolutionControlCheckpoint.Candidate(
                                        control.compiled.manifest(), control.compiled.cost()));
            else if (control.authorizedCandidate != null) {
                var compiled = control.authorizedCandidate.compiled();
                var patch = control.authorizedCandidate.patch();
                candidate =
                        Optional.of(
                                new EvolutionControlCheckpoint.Candidate(
                                        compiled == null ? patch.manifest() : compiled.manifest(),
                                        compiled == null ? patch.cost() : compiled.cost(),
                                        control.retiredRegions));
            } else if (control.pendingPatch != null)
                candidate =
                        Optional.of(
                                new EvolutionControlCheckpoint.Candidate(
                                        control.pendingPatch.manifest(),
                                        control.pendingPatch.cost(),
                                        control.retiredRegions));
            var approval =
                    Optional.ofNullable(control.approvalBinding)
                            .map(EvolutionControlCheckpoint.Approval::new);
            return new EvolutionControlCheckpoint.Image(
                    control.leader,
                    control.sourceRevision,
                    phase,
                    Optional.ofNullable(control.authorizationStage),
                    Optional.ofNullable(control.authorizationDeadline)
                            .map(value -> value.checkpoint(wall, now)),
                    candidate,
                    approval,
                    control.leader && control.request.holdId() != null
                            ? Optional.of(evolutionHolds.issueId(control.holdId()))
                            : Optional.empty(),
                    control.dispatchHold == null
                            ? Optional.empty()
                            : Optional.of(
                                    new EvolutionControlCheckpoint.Dispatch(
                                            evolutionHolds.issueId(control.dispatchHold.leaseId()),
                                            control.nodeReservation.count())));
        }

        private void captureCheckpoint(CompletableFuture<Values> reply) {
            if (checkpointReplies.size() >= configuration.compilerQueueCapacity()) {
                reply.completeExceptionally(
                        new java.util.concurrent.RejectedExecutionException(
                                "Checkpoint request limit reached"));
                return;
            }
            checkpointReplies.add(reply);
            reply.whenComplete((value, failure) -> checkpointReplies.remove(reply));
            OwnerCheckpoint.Capture image = null;
            RuntimeException rejected = null;
            try {
                image = captureCheckpoint();
            } catch (RuntimeException failure) {
                rejected = failure;
            }
            var captured = image;
            var error = rejected;
            try {
                compilation.submit(
                        () -> {
                            if (error != null) reply.completeExceptionally(error);
                            else
                                try {
                                    reply.complete(captured.encode());
                                } catch (RuntimeException failure) {
                                    reply.completeExceptionally(failure);
                                }
                        });
            } catch (RuntimeException failure) {
                reply.completeExceptionally(failure);
            }
        }

        private void startRecovered() {
            if (expireIfNeeded()) return;
            expireEvolutionHolds();
            if (terminal()) return;
            for (var scope : scopes.values())
                for (var lease : evolutionHolds.inScope(scope.path)) scheduleEvolutionHold(lease);
            for (var id : List.copyOf(recoveredStopping.keySet())) {
                if (submission.durability() == null) checkRecoveredStopping(id);
                else
                    dispatchAfterCommit.add(
                            () -> getContext().getSelf().tell(new RecoveredStopReady(id)));
            }
            if (budget.limited()) scheduleDeadline(budget.remainingNanos());
            for (var node : retryBudgets.keySet()) scheduleNodeBudget(node);
            for (var entry : retryWaits.entrySet())
                timers.startSingleTimer(
                        new RetryReady(entry.getKey()),
                        Duration.ofNanos(
                                Math.max(
                                        1,
                                        Math.min(
                                                entry.getValue().delay().remainingNanos(),
                                                MAX_TIMER_SLICE_NANOS))));
            for (var pending : pendingCompletions.values())
                getContext().getSelf().tell(new DeferredCompletion(pending.eventId()));
            for (var activation : new java.util.ArrayList<>(activations.values())) {
                if (terminal()) return;
                var attempt = activation.attempt();
                var clock = attemptDeadlines.get(attempt);
                var expired = clock.expire(System.nanoTime());
                var waiting = eventWaits.get(attempt);
                if (expired != null) {
                    completed(
                            new NodeCompleted(
                                    UUID.randomUUID(),
                                    attempt,
                                    Values.empty(),
                                    Values.empty(),
                                    expired));
                    continue;
                }
                if (waiting != null) {
                    if (waiting.deadline().expired()
                            || !waiting.snapshot().expiresAt().isAfter(java.time.Instant.now()))
                        expireEventWait(waiting);
                    else {
                        scheduleEventWait(waiting);
                        scheduleAttemptTimer(attempt);
                    }
                    continue;
                }
                if (childControls.containsKey(attempt)
                        || pendingCompletions.values().stream()
                                .anyMatch(pending -> pending.attempt().equals(attempt))) {
                    scheduleAttemptTimer(attempt);
                    continue;
                }
                var continuation = continuationDeadlines.get(attempt);
                if (continuation != null && continuation.expire(System.nanoTime())) {
                    var failure = clock.continuationExpired(System.nanoTime());
                    completed(
                            new NodeCompleted(
                                    UUID.randomUUID(),
                                    attempt,
                                    Values.empty(),
                                    Values.empty(),
                                    failure));
                    continue;
                }
                var plan = scope(attempt).graph().plan().nodes().get(attempt.node().nodeId());
                if (activation.node().pipeline().stream()
                        .allMatch(
                                factory ->
                                        factory instanceof merak.graph.TaskBinding binding
                                                && binding.resumesInFlight())) {
                    recoveryDispatch.add(activation);
                    scheduleAttemptTimer(attempt);
                    continue;
                }
                boolean replaySafe =
                        plan.taskBindings().stream()
                                .allMatch(
                                        task ->
                                                task.binding()
                                                                == merak.graph.GraphPlan.BindingKind
                                                                        .VERSIONED
                                                        && (task.effect()
                                                                        == merak.graph
                                                                                .TaskDescriptor
                                                                                .Effect.PURE
                                                                || task.effect()
                                                                        == merak.graph
                                                                                .TaskDescriptor
                                                                                .Effect.READ_ONLY)
                                                        && task.recovery()
                                                                == merak.graph.TaskDescriptor
                                                                        .Recovery.REPLAY_SAFE);
                Throwable interrupted =
                        replaySafe
                                ? new merak.api.RetryableTaskException(
                                        "Execution interrupted before a committed completion")
                                : new merak.api.UncertainAsyncOperationException(null);
                completed(
                        new NodeCompleted(
                                UUID.randomUUID(),
                                attempt,
                                Values.empty(),
                                Values.empty(),
                                interrupted,
                                replaySafe));
            }
            resumeEvolutionRecoveries();
            if (!terminal()) scheduleReady();
        }

        private void resumeEvolutionRecoveries() {
            for (var control : List.copyOf(childControls.values()))
                if (control instanceof EvolutionExecution evolution
                        && evolution.leader
                        && evolution.pendingRecovery
                        && recoveryAuthorized(evolution.owner)) {
                    evolution.pendingRecovery = false;
                    Runnable resume =
                            () -> {
                                if (childControls.get(evolution.staged.attempt()) != evolution
                                        || terminal()) return;
                                if (evolution.recoveryAuthorizationRequired)
                                    authorizeEvolution(
                                            evolution,
                                            merak.graph.GraphEvolutionAuthorization.Stage
                                                    .BEFORE_APPLY,
                                            evolution.authorizationDeadline);
                                else resumeEvolution(evolution);
                            };
                    if (submission.durability() == null) resume.run();
                    else dispatchAfterCommit.add(resume);
                }
        }

        private void drainRecoveryMessages() {
            for (var iterator = recoveryEvents.values().iterator(); iterator.hasNext(); ) {
                var message = iterator.next();
                var scope = scope(message.event().attempt());
                if (terminal() || scope == null) {
                    iterator.remove();
                    message.receipt()
                            .complete(
                                    new merak.api.EventReceipt(
                                            message.event().eventId(),
                                            merak.api.EventReceipt.Status.TERMINAL));
                } else if (recoveryAuthorized(scope)) {
                    iterator.remove();
                    getContext().getSelf().tell(message);
                }
            }
            for (var pending : pendingCompletions.values()) {
                var scope = scope(pending.attempt());
                if (scope != null && recoveryAuthorized(scope))
                    getContext().getSelf().tell(new DeferredCompletion(pending.eventId()));
            }
        }

        private void resumeEvolution(EvolutionExecution control) {
            if (childControls.get(control.staged.attempt()) != control || terminal()) return;
            try {
                validateEvolutionAdmissionDeadline(control);
                scheduleEvolutionAdmissionDeadline(control);
            } catch (RuntimeException failure) {
                finishEvolution(control, null, failure);
                return;
            }
            if (control.awaitingApproval) return;
            if (control.recoverDispatchRevocation) {
                getContext().getSelf().tell(new RecoveredStopReady(control.dispatchHold.leaseId()));
                return;
            }
            if (control.authorizationStage != null)
                authorizeEvolution(
                        control, control.authorizationStage, control.authorizationDeadline);
            else if (control.policy.authorization().isPresent())
                authorizeEvolution(
                        control, merak.graph.GraphEvolutionAuthorization.Stage.BEFORE_COMPILE);
            else compileEvolution(control);
        }

        private void acceptState(TaskStates.Request request) {
            merak.api.TaskStateAccess.Update result;
            Scope scope;
            try {
                if (submission.nodes().deferTaskSettlement(request)) return;
                scope = scope(request.attempt());
                if (expireIfNeeded())
                    throw new merak.api.TaskStateException(
                            merak.api.TaskStateException.Reason.STALE_ATTEMPT);
                if (request.settlement()) {
                    if (coordinator == null
                            || !coordinator.acceptsTaskSettlement(request.attempt()))
                        throw new merak.api.TaskStateException(
                                merak.api.TaskStateException.Reason.STALE_ATTEMPT);
                } else {
                    if (scope == null
                            || !activations.containsKey(request.attempt())
                            || !scope.coordinator
                                    .attempt(request.attempt().node().nodeId())
                                    .filter(request.attempt()::equals)
                                    .isPresent())
                        throw new merak.api.TaskStateException(
                                merak.api.TaskStateException.Reason.STALE_ATTEMPT);
                    var state =
                            scope.coordinator
                                    .nodeSnapshot(request.attempt().node().nodeId())
                                    .state();
                    if (state != merak.api.NodeState.QUEUED
                            && state != merak.api.NodeState.RUNNING
                            && state != merak.api.NodeState.ASYNC_WAIT)
                        throw new merak.api.TaskStateException(
                                merak.api.TaskStateException.Reason.STALE_ATTEMPT);
                }
                if (stopTracking && request.expectedRevision() > 0)
                    preserveExitedRecoveryViews(request.attempt());
                result = submission.nodes().applyTaskState(request);
            } catch (RuntimeException failure) {
                if (!submission.nodes().deferTaskSettlement(request))
                    request.reply().completeExceptionally(failure);
                return;
            }
            if (result.applied()) {
                var record = stopRecords.get(request.attempt());
                if (!stoppingAttempts.containsKey(request.attempt())
                        && record != null
                        && StopRecoveryCheckpoint.executionRecoverable(record.recoveryBindings()))
                    effectViews.remove(request.attempt());
                taskStateChanges = Math.incrementExact(taskStateChanges);
                var event =
                        new merak.api.TaskEvent(
                                "merak.state",
                                request.settlement() ? "STATE_SETTLED" : "STATE_CHANGED",
                                Values.copyOf(
                                        Map.of(
                                                "key",
                                                request.key(),
                                                "revision",
                                                result.current().revision())));
                if (request.settlement()) coordinator.settlementEvent(request.attempt(), event);
                else scope.coordinator.taskEvent(request.attempt(), event);
            }
            if (submission.durability() == null) request.reply().complete(result);
            else afterCommit.add(() -> request.reply().complete(result));
        }

        private void persistBoundary() {
            var session = submission.durability();
            if (session == null || storageFailed || storageToken != null || coordinator == null)
                return;
            if (pendingTerminal != null && !taskStatesFinalized) {
                if (!evolutionOperations.admitted().isEmpty()) {
                    var captures = submission.nodes().scopeHistory();
                    var controls = submission.nodes().controlOrigins();
                    var operations = evolutionOperations.snapshot();
                    var root = execution.job().graph();
                    var id = submission.id();
                    finalizeTaskStates(
                            () -> {
                                var history =
                                        new LinkedHashMap<String, ScopeHistoryCheckpoint.Scope>();
                                for (var capture : captures) {
                                    var scope = capture.encode();
                                    history.put(scope.origin().path(), scope);
                                }
                                var definitions =
                                        ScopeDefinitions.restore(
                                                root,
                                                new ScopeHistoryCheckpoint.Image(
                                                        id, history, controls),
                                                operations);
                                return TaskFinalization.bindings(
                                        definitions.history().values().stream()
                                                .map(ScopeDefinitions.Definition::graph)
                                                .toList());
                            });
                    return;
                }
                var bindings = TaskFinalization.bindings(execution.job().graph());
                if (!bindings.isEmpty()) {
                    finalizeTaskStates(() -> bindings);
                    return;
                }
                taskStatesFinalized = true;
            }
            boolean changed =
                    committedRevision != submission.identities().get().revision()
                            || committedTransitions != submission.snapshot().get().transitionCount()
                            || committedTaskStateChanges != taskStateChanges
                            || !submission.nodes().stagedEvents().isEmpty()
                            || !receivedEvents.isEmpty()
                            || suspensionRequested;
            if (!changed) {
                releaseAfterCommit();
                drainStoredMessages();
                return;
            }
            try {
                var image = captureCheckpoint(true);
                var frame = CommittedRunView.capture(submission);
                var events = submission.nodes().stagedEvents();
                var received = java.util.Set.copyOf(receivedEvents);
                var result = pendingTerminal;
                boolean suspend = suspensionRequested;
                UUID token = UUID.randomUUID();
                storageToken = token;
                storageRead = false;
                timers.startSingleTimer(
                        new StorageTimer(token), session.storage.options.operationTimeout());
                var recipient = getContext().getSelf();
                var graph = execution.job().graphReference().orElseThrow();
                session.storage.execute(
                        submission.id(),
                        () ->
                                session.write(
                                        submission.id(),
                                        graph,
                                        image,
                                        frame.run().state(),
                                        suspend,
                                        events,
                                        received,
                                        result),
                        (run, failure) ->
                                recipient.tell(new Stored(token, run, frame, events, failure)));
            } catch (RuntimeException failure) {
                storageFailure(failure);
            }
        }

        private boolean taskStatesFinalized;

        private void finalizeTaskStates(
                java.util.function.Supplier<java.util.List<merak.graph.TaskBinding>> bindings) {
            var expected = submission.nodes().taskStateSnapshots();
            var view =
                    new merak.api.TaskCheckpointView(
                            submission.id(),
                            submission.durability().epoch(),
                            submission.recovery() != null,
                            submission.job().parameters(),
                            expected,
                            submission.nodes().snapshots(),
                            Map.of());
            var state = submission.snapshot().get().state();
            var session = submission.durability();
            UUID token = UUID.randomUUID();
            storageToken = token;
            storageRead = true;
            timers.startSingleTimer(
                    new StorageTimer(token), session.storage.options.operationTimeout());
            var recipient = getContext().getSelf();
            try {
                session.storage.execute(
                        submission.id(),
                        () ->
                                TaskFinalization.compute(
                                        bindings.get(), view, state, configuration.maxEventBytes()),
                        (updates, failure) ->
                                recipient.tell(
                                        new TaskStatesFinalized(
                                                token, expected, updates, failure)));
            } catch (RuntimeException failure) {
                storageFailure(failure);
            }
        }

        private void storageFailure(Throwable failure) {
            if (storageFailed) return;
            storageFailed = true;
            timers.cancelAll();
            var reason =
                    failure instanceof merak.api.DurabilityException known
                            ? known.reason()
                            : failure instanceof java.util.concurrent.RejectedExecutionException
                                    ? merak.api.DurabilityException.Reason.OVERLOADED
                                    : failure instanceof merak.api.InvalidCheckpointException
                                                    || failure instanceof IllegalArgumentException
                                            ? merak.api.DurabilityException.Reason
                                                    .INVALID_CHECKPOINT
                                            : merak.api.DurabilityException.Reason.UNAVAILABLE;
            var error = new merak.api.DurabilityException(submission.id(), reason);
            storageError = error;
            var session = submission.durability();
            session.ready.completeExceptionally(error);
            session.suspended.completeExceptionally(error);
            submission.nodes().failTaskStates(error);
            durableReceipts.forEach(reply -> reply.completeExceptionally(error));
            durableReceipts.clear();
            checkpointReplies.forEach(reply -> reply.completeExceptionally(error));
            durableEvolutionReplies.forEach(reply -> reply.completeExceptionally(error));
            durableEvolutionReplies.clear();
            for (var message : storedMessages) discardStoredMessage(message, error);
            storedMessages.clear();
            afterCommit.clear();
            dispatchAfterCommit.clear();
            compilation.close();
            work.close();
            submission.resources().seal();
            guardian.tell(
                    new Finished(
                            submission.id(),
                            MerakJobResult.completed(
                                    submission.id(),
                                    submission.job().name(),
                                    MerakJobResult.Status.FAILED,
                                    Map.of(),
                                    Values.empty(),
                                    error,
                                    merak.util.TimeUtil.elapsedSince(submission.started()),
                                    submission.job().timeout())));
        }

        private void discardStoredMessage(JobCommand message, RuntimeException failure) {
            if (message instanceof ReceiveEvent event)
                event.receipt().completeExceptionally(failure);
            else if (message instanceof StateRequest request)
                request.request().reply().completeExceptionally(failure);
            else if (message instanceof CaptureCheckpoint checkpoint)
                checkpoint.reply().completeExceptionally(failure);
            else if (message instanceof TaskMetadata metadata) metadata.delivery().ticket().close();
            else if (message instanceof EvolutionAccessRequest access) {
                access.request().reply().completeExceptionally(failure);
                access.request().ticket().close();
            }
        }

        private void bufferStoredMessage(JobCommand message) {
            if (message instanceof ReceiveEvent event) durableReceipts.add(event.receipt());
            if (message instanceof CaptureCheckpoint checkpoint)
                checkpointReplies.add(checkpoint.reply());
            if (message instanceof EvolutionAccessRequest access)
                trackEvolutionReply(access.request());
            if (storedMessages.size()
                    == submission.durability().storage.options.maxBufferedMessages()) {
                discardStoredMessage(
                        message,
                        new merak.api.DurabilityException(
                                submission.id(), merak.api.DurabilityException.Reason.OVERLOADED));
                storageFailure(new java.util.concurrent.RejectedExecutionException());
                return;
            }
            storedMessages.addLast(message);
        }

        private void drainStoredMessages() {
            if (!storedMessages.isEmpty() && storageToken == null && !storageFailed)
                getContext().getSelf().tell(DrainStoredMessages.INSTANCE);
        }

        private void releaseAfterCommit() {
            var replies = java.util.List.copyOf(afterCommit);
            afterCommit.clear();
            replies.forEach(Runnable::run);
        }

        private void confirmStored(Stored message) {
            if (!message.token().equals(storageToken) || storageFailed) return;
            timers.cancel(new StorageTimer(storageToken));
            storageToken = null;
            if (message.failure() != null) {
                storageFailure(message.failure());
                return;
            }
            submission.durability().confirmed(message.run(), message.view(), message.events());
            submission.nodes().confirmEvents(message.view().identity().lastSequence());
            committedRevision = message.view().identity().revision();
            committedTransitions = message.view().run().transitionCount();
            receivedEvents.clear();
            releaseAfterCommit();
            committedTaskStateChanges = taskStateChanges;
            if (pendingTerminal != null) {
                dispatchAfterCommit.clear();
                guardian.tell(new Finished(submission.id(), pendingTerminal));
                return;
            }
            if (message.run().suspended()) {
                storageFailed = true;
                dispatchAfterCommit.clear();
                compilation.close();
                work.close();
                submission.resources().seal();
                guardian.tell(
                        new Finished(
                                submission.id(),
                                MerakJobResult.completed(
                                        submission.id(),
                                        submission.job().name(),
                                        MerakJobResult.Status.FAILED,
                                        Map.of(),
                                        Values.empty(),
                                        new merak.api.RunSuspendedException(submission.id()),
                                        merak.util.TimeUtil.elapsedSince(submission.started()),
                                        submission.job().timeout())));
                return;
            }
            if (cancellationRequested) {
                dispatchAfterCommit.clear();
                finish(MerakJobResult.Status.CANCELLED, new CancellationException("Job cancelled"));
                persistBoundary();
                return;
            }
            if (expireIfNeeded()) {
                dispatchAfterCommit.clear();
                persistBoundary();
                return;
            }
            if (suspensionRequested) {
                dispatchAfterCommit.clear();
                persistBoundary();
                return;
            }
            if (budget.limited()) scheduleDeadline(budget.remainingNanos());
            if (scheduleAfterInitialCommit) {
                scheduleAfterInitialCommit = false;
                scheduleReady();
                persistBoundary();
                return;
            }
            var dispatches = java.util.List.copyOf(dispatchAfterCommit);
            dispatchAfterCommit.clear();
            dispatches.forEach(Runnable::run);
            if (pendingTerminal != null) persistBoundary();
            else drainStoredMessages();
        }

        private void checkEvent(ReceiveEvent message) {
            var session = submission.durability();
            UUID token = UUID.randomUUID();
            storageToken = token;
            storageRead = true;
            durableReceipts.add(message.receipt());
            timers.startSingleTimer(
                    new StorageTimer(token), session.storage.options.operationTimeout());
            var recipient = getContext().getSelf();
            try {
                session.storage.execute(
                        submission.id(),
                        () ->
                                session.storage
                                        .options
                                        .store()
                                        .hasReceived(submission.id(), message.event().eventId()),
                        (duplicate, failure) ->
                                recipient.tell(
                                        new EventChecked(token, message, duplicate, failure)));
            } catch (RuntimeException failure) {
                storageFailure(failure);
            }
        }

        private void processStoredMessage(JobCommand message) throws Exception {
            if (message instanceof ReceiveEvent event && !terminal()) {
                checkEvent(event);
                return;
            }
            ordinaryReceive.receiveMessage(message);
            persistBoundary();
        }

        private void receiveDurable(JobCommand message) throws Exception {
            if (storageFailed) {
                discardStoredMessage(
                        message,
                        storageError == null
                                ? new merak.api.DurabilityException(
                                        submission.id(),
                                        merak.api.DurabilityException.Reason.UNAVAILABLE)
                                : storageError);
                return;
            }
            if (message instanceof Stored stored) {
                confirmStored(stored);
                return;
            }
            if (message instanceof TaskStatesFinalized finalized) {
                if (!finalized.token().equals(storageToken)) return;
                timers.cancel(new StorageTimer(storageToken));
                storageToken = null;
                if (finalized.failure() != null) {
                    storageFailure(finalized.failure());
                    return;
                }
                submission
                        .nodes()
                        .finalizeTaskStates(
                                finalized.expected(),
                                finalized.updates(),
                                submission.identities().get().revision());
                taskStatesFinalized = true;
                persistBoundary();
                return;
            }
            if (message instanceof StorageTimer timer) {
                if (timer.token().equals(storageToken))
                    storageFailure(
                            new merak.api.DurabilityException(
                                    submission.id(),
                                    storageRead
                                            ? merak.api.DurabilityException.Reason.UNAVAILABLE
                                            : merak.api.DurabilityException.Reason.UNKNOWN_COMMIT));
                return;
            }
            if (message instanceof EventChecked checked) {
                if (!checked.token().equals(storageToken)) return;
                timers.cancel(new StorageTimer(storageToken));
                storageToken = null;
                if (checked.failure() != null) {
                    storageFailure(checked.failure());
                    return;
                }
                if (checked.duplicate()) {
                    durableReceipts.remove(checked.message().receipt());
                    checked.message()
                            .receipt()
                            .complete(
                                    new merak.api.EventReceipt(
                                            checked.message().event().eventId(),
                                            merak.api.EventReceipt.Status.DUPLICATE));
                } else if (!cancellationRequested && !suspensionRequested)
                    ordinaryReceive.receiveMessage(checked.message());
                else bufferStoredMessage(checked.message());
                if (cancellationRequested && !terminal())
                    finish(
                            MerakJobResult.Status.CANCELLED,
                            new CancellationException("Job cancelled"));
                persistBoundary();
                return;
            }
            if (message == CancelJob.INSTANCE) {
                submission
                        .nodes()
                        .failTaskStates(
                                new merak.api.TaskStateException(
                                        merak.api.TaskStateException.Reason.CLOSED));
                cancellationRequested = true;
                work.close();
                if (storageToken == null && !terminal()) {
                    dispatchAfterCommit.clear();
                    finish(
                            MerakJobResult.Status.CANCELLED,
                            new CancellationException("Job cancelled"));
                    persistBoundary();
                }
                return;
            }
            if (message == SuspendJob.INSTANCE) {
                submission
                        .nodes()
                        .failTaskStates(
                                new merak.api.TaskStateException(
                                        merak.api.TaskStateException.Reason.CLOSED));
                suspensionRequested = true;
                if (storageToken == null && !terminal()) {
                    dispatchAfterCommit.clear();
                    persistBoundary();
                }
                return;
            }
            if (message == Deadline.INSTANCE && storageToken != null) {
                if (budget.expired()) work.close();
                return;
            }
            if (message == DrainStoredMessages.INSTANCE) {
                if (storageToken == null && !storedMessages.isEmpty())
                    processStoredMessage(storedMessages.removeFirst());
                return;
            }
            if (storageToken != null) {
                bufferStoredMessage(message);
                return;
            }
            if (!storedMessages.isEmpty()) {
                bufferStoredMessage(message);
                if (!storageFailed) processStoredMessage(storedMessages.removeFirst());
            } else processStoredMessage(message);
        }

        private static Submit restoreSubmission(
                Submit fresh,
                Values checkpoint,
                long epoch,
                merak.MerakConfigurator configuration,
                java.util.function.Consumer<List<RecoveryAuthorization>> authorize) {
            try {
                var data = JsonConfiguration.freeze(checkpoint);
                long format = CheckpointValues.number(data, "formatVersion");
                var baseData = new LinkedHashMap<>(data.asMap());
                baseData.remove("taskStates");
                if (format >= 2) baseData.remove("scopeHistory");
                if (format >= 3) baseData.remove("evolution");
                if (format == 4) baseData.remove("effectHistory");
                CheckpointValues.fields(
                        Values.copyOf(baseData),
                        "formatVersion",
                        "runId",
                        "graph",
                        "name",
                        "timeoutNanos",
                        "parameters",
                        "savedAt",
                        "elapsedNanos",
                        "runState",
                        "transitions",
                        "budget",
                        "cursor",
                        "resources",
                        "history",
                        "journal",
                        "waitHistory",
                        "controls",
                        "active",
                        "retryClocks",
                        "retries",
                        "waits",
                        "pending",
                        "scopes");
                if (format < 1 || format > 4)
                    throw CheckpointValues.invalid(
                            merak.api.InvalidCheckpointException.Reason.DATA);
                if ((format < 3 || format == 4 && data.get("evolution").isEmpty())
                        && CheckpointValues.object(CheckpointValues.get(data, "resources"))
                                .get("evolution")
                                .isPresent())
                    throw CheckpointValues.invalid(
                            merak.api.InvalidCheckpointException.Reason.STATE);
                if (!fresh.id().toString().equals(CheckpointValues.text(data, "runId"))
                        || fresh.recovery() != null
                        || fresh.resources() == null
                        || !fresh.nodes().snapshots().isEmpty())
                    throw CheckpointValues.invalid(
                            merak.api.InvalidCheckpointException.Reason.IDENTITY);
                if (!fresh.job()
                                .graphReference()
                                .equals(
                                        java.util.Optional.of(
                                                CheckpointValues.reference(
                                                        CheckpointValues.get(data, "graph"))))
                        || !fresh.job().name().equals(CheckpointValues.text(data, "name"))
                        || fresh.job().timeout().toNanos()
                                != CheckpointValues.number(data, "timeoutNanos")
                        || !fresh.job()
                                .parameters()
                                .equals(
                                        ExpansionValues.fromDocument(
                                                CheckpointValues.get(data, "parameters"))))
                    throw CheckpointValues.invalid(
                            merak.api.InvalidCheckpointException.Reason.GRAPH);
                var rootRows = CheckpointValues.list(data, "scopes");
                if (rootRows.isEmpty() || rootRows.size() > configuration.maxNodesPerRun())
                    throw CheckpointValues.invalid(
                            merak.api.InvalidCheckpointException.Reason.LIMIT);
                var rootRow = CheckpointValues.object(rootRows.get(0));
                var savedProtocol =
                        CoordinatorCheckpoint.decode(
                                        CheckpointValues.object(
                                                CheckpointValues.get(rootRow, "coordinator")))
                                .protocol();
                var savedStops = new java.util.HashSet<merak.api.AttemptIdentity>();
                for (var row : rootRows)
                    savedStops.addAll(
                            CoordinatorCheckpoint.decode(
                                            CheckpointValues.object(
                                                    CheckpointValues.get(
                                                            CheckpointValues.object(row),
                                                            "coordinator")))
                                    .stopping()
                                    .values());
                ScopeHistoryCheckpoint.Image scopeHistory = null;
                ScopeDefinitions.Image scopeDefinitions = null;
                if (format >= 2) {
                    scopeHistory =
                            ScopeHistoryCheckpoint.decode(
                                    fresh.id(),
                                    epoch,
                                    savedProtocol.ownerEpoch(),
                                    savedProtocol.revision(),
                                    configuration.maxNodesPerRun(),
                                    configuration.maxAttemptsPerRun(),
                                    CheckpointValues.object(
                                            CheckpointValues.get(data, "scopeHistory")),
                                    savedStops);
                }
                var restoredHistory =
                        IndexCheckpoint.decode(
                                fresh.id(),
                                savedProtocol.ownerEpoch(),
                                savedProtocol.revision(),
                                epoch,
                                CheckpointValues.object(CheckpointValues.get(data, "history")),
                                configuration.maxNodesPerRun(),
                                configuration.maxAttemptsPerRun(),
                                scopeHistory == null ? Map.of() : scopeHistory.retiredNodes(),
                                savedStops);
                var operations = new EvolutionOperations();
                EvolutionHolds restoredHolds = null;
                boolean hasEvolution =
                        format == 3 || format == 4 && data.get("evolution").isPresent();
                if (hasEvolution) {
                    var evolution =
                            CheckpointValues.object(CheckpointValues.get(data, "evolution"));
                    long evolutionFormat = CheckpointValues.number(evolution, "formatVersion");
                    if (evolutionFormat == 1)
                        CheckpointValues.fields(
                                evolution, "formatVersion", "operations", "journal");
                    else if (evolutionFormat == 2) {
                        CheckpointValues.fields(
                                evolution, "formatVersion", "operations", "journal", "holds");
                        restoredHolds =
                                EvolutionHolds.restore(
                                        CheckpointValues.object(
                                                CheckpointValues.get(evolution, "holds")));
                    } else
                        throw CheckpointValues.invalid(
                                merak.api.InvalidCheckpointException.Reason.DATA);
                    if (format < 4
                            && restoredHolds != null
                            && (!restoredHolds.stopAliases().isEmpty()
                                    || !restoredHolds.pendingDispatches().isEmpty()
                                    || restoredHolds.stopProofs().values().stream()
                                            .flatMap(List::stream)
                                            .anyMatch(
                                                    proof ->
                                                            RevokedDispatchCheckpoint.recovered(
                                                                            proof.confirmation())
                                                                    || StopRecoveryCheckpoint
                                                                                    .recovered(
                                                                                            proof
                                                                                                    .confirmation())
                                                                            && CheckpointValues
                                                                                            .number(
                                                                                                    proof
                                                                                                            .confirmation(),
                                                                                                    "formatVersion")
                                                                                    == 3)
                                    || restoredHolds.pendingStops().values().stream()
                                            .flatMap(List::stream)
                                            .anyMatch(
                                                    StopRecoveryCheckpoint.Target::executionFence)))
                        throw CheckpointValues.invalid(
                                merak.api.InvalidCheckpointException.Reason.DATA);
                    operations =
                            EvolutionOperations.restore(
                                    fresh.id(),
                                    savedProtocol.ownerEpoch(),
                                    epoch,
                                    CheckpointValues.object(
                                            CheckpointValues.get(evolution, "operations")),
                                    configuration.maxAttemptsPerRun());
                    for (var entry : operations.entries())
                        if (entry.source().createdRevision() > savedProtocol.revision())
                            throw CheckpointValues.invalid(
                                    merak.api.InvalidCheckpointException.Reason.IDENTITY);
                    fresh.nodes()
                            .restoreEvolutionJournal(
                                    EvolutionJournal.restore(
                                            fresh.id(),
                                            savedProtocol.ownerEpoch(),
                                            epoch,
                                            CheckpointValues.object(
                                                    CheckpointValues.get(evolution, "journal")),
                                            configuration.maxAttemptsPerRun(),
                                            operations));
                }
                if (scopeHistory != null) {
                    scopeDefinitions =
                            ScopeDefinitions.restore(fresh.job().graph(), scopeHistory, operations);
                    scopeHistory =
                            ScopeHistoryCheckpoint.legacyControls(
                                    scopeHistory, scopeDefinitions, restoredHistory);
                    ScopeHistoryCheckpoint.validateHistory(
                            scopeHistory, restoredHistory, epoch, savedStops);
                    OwnerCheckpoint.validateResources(
                            scopeHistory,
                            scopeDefinitions,
                            restoredHistory,
                            CheckpointValues.object(CheckpointValues.get(data, "resources")));
                    if (hasEvolution) {
                        var resources =
                                CheckpointValues.object(CheckpointValues.get(data, "resources"));
                        if (resources.get("evolution").isPresent())
                            OwnerCheckpoint.validateEvolution(
                                    scopeHistory,
                                    scopeDefinitions,
                                    operations,
                                    resources,
                                    savedProtocol.ownerEpoch(),
                                    savedProtocol.revision());
                        else
                            throw CheckpointValues.invalid(
                                    merak.api.InvalidCheckpointException.Reason.STATE);
                        if (restoredHolds != null)
                            OwnerCheckpoint.validateHolds(
                                    scopeHistory,
                                    scopeDefinitions,
                                    operations,
                                    resources,
                                    restoredHolds,
                                    savedProtocol.ownerEpoch(),
                                    savedProtocol.revision());
                        else if (EvolutionBudget.restore(
                                                CheckpointValues.object(
                                                        CheckpointValues.get(
                                                                resources, "evolution")))
                                        .holdIssues()
                                != 0)
                            throw CheckpointValues.invalid(
                                    merak.api.InvalidCheckpointException.Reason.STATE);
                    }
                }
                var wall = java.time.Instant.now();
                long now = System.nanoTime();
                var recovered = new Recovery();
                recovered.sourceEpoch = savedProtocol.ownerEpoch();
                recovered.budget =
                        DeadlineBudget.restore(
                                CheckpointValues.object(CheckpointValues.get(data, "budget")),
                                wall,
                                now,
                                System::nanoTime);
                recovered.cursor = CheckpointValues.count(data, "cursor");
                recovered.savedAt = java.time.Instant.parse(CheckpointValues.text(data, "savedAt"));
                recovered.definitions = scopeDefinitions;
                if (hasEvolution) recovered.evolutionOperations = operations;
                recovered.evolutionHolds = restoredHolds;
                var rootClock = CheckpointValues.object(CheckpointValues.get(data, "budget"));
                long timeoutNanos = fresh.job().timeout().toNanos();
                if (recovered.budget.limited() != (timeoutNanos != 0)
                        || timeoutNanos != 0
                                && CheckpointValues.number(rootClock, "remainingNanos")
                                        > timeoutNanos
                        || !CheckpointValues.text(data, "savedAt")
                                .equals(CheckpointValues.text(rootClock, "savedAt")))
                    throw CheckpointValues.invalid(
                            merak.api.InvalidCheckpointException.Reason.STATE);
                var state = merak.api.RunState.valueOf(CheckpointValues.text(data, "runState"));
                if (state != RunState.RUNNING && state != RunState.WAITING)
                    throw CheckpointValues.invalid(
                            merak.api.InvalidCheckpointException.Reason.STATE);
                long elapsed = CheckpointValues.number(data, "elapsedNanos");
                if (elapsed < 0)
                    throw CheckpointValues.invalid(
                            merak.api.InvalidCheckpointException.Reason.STATE);
                var savedAt = java.time.Instant.parse(CheckpointValues.text(data, "savedAt"));
                if (wall.isAfter(savedAt))
                    try {
                        elapsed = Math.addExact(elapsed, Duration.between(savedAt, wall).toNanos());
                    } catch (ArithmeticException overflow) {
                        throw CheckpointValues.invalid(
                                merak.api.InvalidCheckpointException.Reason.LIMIT);
                    }
                var base =
                        new Submit(
                                fresh.id(),
                                fresh.job(),
                                now - elapsed,
                                fresh.identities(),
                                fresh.snapshot(),
                                fresh.nodes(),
                                fresh.resources());
                fresh.resources()
                        .restoreDeferred(
                                CheckpointValues.object(CheckpointValues.get(data, "resources")));
                fresh.nodes()
                        .restoreJournal(
                                CheckpointValues.object(CheckpointValues.get(data, "journal")));
                if (data.get("taskStates").isPresent())
                    fresh.nodes()
                            .restoreTaskStates(
                                    CheckpointValues.object(
                                            CheckpointValues.get(data, "taskStates")),
                                    configuration);
                var rows = CheckpointValues.list(data, "scopes");
                if (rows.isEmpty() || rows.size() > configuration.maxNodesPerRun())
                    throw CheckpointValues.invalid(
                            merak.api.InvalidCheckpointException.Reason.LIMIT);
                var controls = new LinkedHashMap<merak.api.AttemptIdentity, Values>();
                for (var raw : CheckpointValues.list(data, "controls")) {
                    var row = CheckpointValues.object(raw);
                    CheckpointValues.fields(
                            row,
                            "kind",
                            "definition",
                            "staged",
                            "state",
                            "metricsFinished",
                            "firstFailure");
                    var staged =
                            completionData(
                                    CheckpointValues.get(row, "staged"),
                                    recovered.sourceEpoch,
                                    epoch);
                    if (controls.put(staged.attempt(), row) != null)
                        throw CheckpointValues.invalid(
                                merak.api.InvalidCheckpointException.Reason.IDENTITY);
                }
                for (var raw : rows) {
                    var row = CheckpointValues.object(raw);
                    CheckpointValues.fields(
                            row,
                            "path",
                            "depth",
                            "depthLimit",
                            "kind",
                            "definition",
                            "parent",
                            "ordinal",
                            "coordinator");
                    String path = CheckpointValues.text(row, "path"),
                            kind = CheckpointValues.text(row, "kind");
                    var parents = CheckpointValues.list(row, "parent");
                    var image = CheckpointValues.object(CheckpointValues.get(row, "coordinator"));
                    Scope scope;
                    if (recovered.scopes.isEmpty()) {
                        if (!path.equals("/")
                                || !kind.equals("ROOT")
                                || !parents.isEmpty()
                                || !CheckpointValues.text(row, "definition").isEmpty()
                                || CheckpointValues.number(row, "ordinal") != -1
                                || CheckpointValues.count(row, "depth") != 0
                                || CheckpointValues.count(row, "depthLimit") != Integer.MAX_VALUE)
                            throw CheckpointValues.invalid(
                                    merak.api.InvalidCheckpointException.Reason.STATE);
                        var graph =
                                scopeDefinitions == null
                                        ? fresh.job().graph()
                                        : scopeDefinitions.current().get("/");
                        var coordinator =
                                ExecutionCoordinator.restore(
                                        fresh.id(),
                                        fresh.job().graph(),
                                        graph,
                                        fresh.identities(),
                                        fresh.nodes(),
                                        image,
                                        epoch);
                        scope = new Scope("/", 0, Integer.MAX_VALUE, coordinator, base, null, null);
                    } else {
                        if (parents.size() != 1)
                            throw CheckpointValues.invalid(
                                    merak.api.InvalidCheckpointException.Reason.STATE);
                        var parent =
                                CheckpointValues.owned(
                                        CheckpointValues.attempt(parents.get(0)), epoch);
                        var control =
                                restoreControl(
                                        parent, recovered, controls, fresh.resources(), epoch);
                        ActorAgentGraph graph;
                        Values parameters;
                        long iteration;
                        FanOutState.Child child = null;
                        int depthLimit, depth = control.owner.depth + 1;
                        if (control instanceof Expansion expansion) {
                            if (!kind.equals("FAN_OUT")
                                    || !CheckpointValues.text(row, "definition")
                                            .equals(expansion.definition.name()))
                                throw CheckpointValues.invalid(
                                        merak.api.InvalidCheckpointException.Reason.GRAPH);
                            int ordinal = CheckpointValues.count(row, "ordinal");
                            child =
                                    expansion.state.activeChildren().stream()
                                            .filter(value -> value.ordinal() == ordinal)
                                            .findFirst()
                                            .orElseThrow();
                            if (!child.path().equals(path))
                                throw CheckpointValues.invalid(
                                        merak.api.InvalidCheckpointException.Reason.IDENTITY);
                            graph = expansion.definition.graph();
                            parameters = child.parameters();
                            iteration = parent.node().iteration();
                            depthLimit =
                                    Math.min(
                                            control.owner.depthLimit,
                                            expansion.definition.limits().maxDepth());
                        } else if (control instanceof LoopExecution loop) {
                            var current = loop.state.child();
                            if (!kind.equals("LOOP")
                                    || !CheckpointValues.text(row, "definition")
                                            .equals(loop.definition.name())
                                    || CheckpointValues.number(row, "ordinal") != -1
                                    || !path.equals(current.path()))
                                throw CheckpointValues.invalid(
                                        merak.api.InvalidCheckpointException.Reason.IDENTITY);
                            graph = loop.definition.graph();
                            parameters = current.parameters();
                            iteration = current.iteration();
                            depthLimit =
                                    Math.min(
                                            control.owner.depthLimit,
                                            loop.definition.limits().maxDepth());
                        } else {
                            var evolution = (EvolutionExecution) control;
                            var admission = evolution.operation.admission().orElseThrow();
                            if (!kind.equals("EVOLUTION")
                                    || !evolution.leader
                                    || !evolution.operation.accepted()
                                    || !path.equals(admission.scope())
                                    || !CheckpointValues.text(row, "definition")
                                            .equals(evolution.request.operationId())
                                    || CheckpointValues.number(row, "ordinal") != -1)
                                throw CheckpointValues.invalid(
                                        merak.api.InvalidCheckpointException.Reason.IDENTITY);
                            graph = evolution.compiled.graph();
                            parameters = evolution.request.parameters();
                            iteration = parent.node().iteration();
                            depth =
                                    control.owner.depth
                                            + (evolution.request.mode()
                                                            == merak.api.GraphEvolutionMode
                                                                    .CONTINUE_WITH_GRAPH
                                                    ? 0
                                                    : 1);
                            depthLimit =
                                    Math.min(
                                            control.owner.depthLimit,
                                            evolution.policy.limits().maxDepth());
                        }
                        var effective =
                                scopeDefinitions == null
                                        ? graph
                                        : scopeDefinitions.current().get(path);
                        var coordinator =
                                recovered
                                        .scopes
                                        .get("/")
                                        .coordinator
                                        .restoreChildScope(graph, effective, image);
                        var decoded = CoordinatorCheckpoint.decode(image);
                        if (!decoded.path().equals(path)
                                || decoded.iteration() != iteration
                                || !decoded.parameters().equals(parameters)
                                || CheckpointValues.count(row, "depth") != depth
                                || CheckpointValues.count(row, "depthLimit") != depthLimit
                                || depth > depthLimit)
                            throw CheckpointValues.invalid(
                                    merak.api.InvalidCheckpointException.Reason.STATE);
                        var job =
                                new MerakJob(
                                        fresh.job().name(),
                                        effective,
                                        parameters,
                                        fresh.job().timeout());
                        job.setExtData(fresh.job().getExtData());
                        scope =
                                new Scope(
                                        path,
                                        depth,
                                        depthLimit,
                                        coordinator,
                                        new Submit(
                                                fresh.id(),
                                                job,
                                                base.started(),
                                                fresh.identities(),
                                                fresh.snapshot(),
                                                coordinator.index(),
                                                fresh.resources()),
                                        control,
                                        child);
                        control.activePaths.add(path);
                    }
                    if (scopeHistory == null) recordScopeOrigin(scope);
                    else {
                        var archived = scopeHistory.scopes().get(path);
                        var origin = archived == null ? null : archived.origin();
                        if (origin == null
                                || !origin.kind().name().equals(kind)
                                || origin.depth() != scope.depth
                                || origin.depthLimit() != scope.depthLimit
                                || !origin.definition()
                                        .equals(CheckpointValues.text(row, "definition"))
                                || origin.ordinal() != CheckpointValues.number(row, "ordinal")
                                || !origin.parent()
                                        .map(parent -> CheckpointValues.owned(parent, epoch))
                                        .equals(
                                                scope.parent == null
                                                        ? Optional.empty()
                                                        : Optional.of(
                                                                scope.parent.staged.attempt())))
                            throw CheckpointValues.invalid(
                                    merak.api.InvalidCheckpointException.Reason.IDENTITY);
                    }
                    if (recovered.scopes.put(path, scope) != null)
                        throw CheckpointValues.invalid(
                                merak.api.InvalidCheckpointException.Reason.IDENTITY);
                }
                if (!recovered
                        .scopes
                        .get("/")
                        .execution
                        .job()
                        .parameters()
                        .equals(
                                CoordinatorCheckpoint.decode(
                                                CheckpointValues.object(
                                                        CheckpointValues.get(
                                                                CheckpointValues.object(
                                                                        rows.get(0)),
                                                                "coordinator")))
                                        .parameters()))
                    throw CheckpointValues.invalid(
                            merak.api.InvalidCheckpointException.Reason.STATE);
                for (var parent : controls.keySet())
                    restoreControl(parent, recovered, controls, fresh.resources(), epoch);
                for (var control : recovered.controls.values()) {
                    var expected =
                            control instanceof Expansion expansion
                                    ? expansion.state.activeChildren().stream()
                                            .map(FanOutState.Child::path)
                                            .collect(java.util.stream.Collectors.toSet())
                                    : control instanceof LoopExecution loop
                                            ? Set.of(loop.state.child().path())
                                            : ((EvolutionExecution) control).leader
                                                            && ((EvolutionExecution) control)
                                                                    .operation.accepted()
                                                    ? Set.of(
                                                            ((EvolutionExecution) control)
                                                                    .operation
                                                                    .admission()
                                                                    .orElseThrow()
                                                                    .scope())
                                                    : Set.<String>of();
                    if (!expected.equals(control.activePaths))
                        throw CheckpointValues.invalid(
                                merak.api.InvalidCheckpointException.Reason.STATE);
                }
                if (scopeHistory == null
                        && (ScopeHistoryCheckpoint.required(fresh.job().graph())
                                || !restoredHistory.fanOuts().isEmpty()
                                || !restoredHistory.loops().isEmpty())) {
                    scopeHistory =
                            ScopeHistoryCheckpoint.legacy(
                                    fresh.job().graph(),
                                    fresh.nodes(),
                                    restoredHistory,
                                    configuration.maxNodesPerRun());
                    ScopeHistoryCheckpoint.validateHistory(scopeHistory, restoredHistory, epoch);
                    scopeDefinitions =
                            ScopeDefinitions.restore(
                                    fresh.job().graph(), scopeHistory, new EvolutionOperations());
                }
                if (scopeHistory != null)
                    fresh.nodes().restoreScopeHistory(scopeHistory, scopeDefinitions);
                if (format == 4) {
                    recovered.effects =
                            AttemptEffectCheckpoint.decode(
                                    CheckpointValues.object(
                                            CheckpointValues.get(data, "effectHistory")),
                                    configuration.maxRetainedAttemptRecords());
                    AttemptEffectCheckpoint.validate(
                            recovered.effects,
                            scopeHistory,
                            scopeDefinitions,
                            savedProtocol.ownerEpoch(),
                            savedProtocol.revision(),
                            configuration.maxAttemptsPerRun());
                    if (restoredHolds != null)
                        AttemptEffectCheckpoint.validateHolds(recovered.effects, restoredHolds);
                } else if (scopeHistory != null)
                    recovered.effects = AttemptEffectCheckpoint.legacy(scopeHistory);
                fresh.resources()
                        .restoreRecoveryRecords(
                                recovered.effects == null
                                        ? 0
                                        : AttemptEffectCheckpoint.recoveryRecords(
                                                recovered.effects.entries().keySet()),
                                CheckpointValues.number(
                                                CheckpointValues.object(
                                                        CheckpointValues.get(data, "resources")),
                                                "formatVersion")
                                        < 3);
                if (recovered.effects != null)
                    scopeHistory
                            .scopes()
                            .forEach(
                                    (path, scope) ->
                                            recovered.effectScopes.put(path, scope.origin()));
                fresh.nodes().restoreHistory(restoredHistory);
                var approvals =
                        recovered.controls.values().stream()
                                .filter(
                                        control ->
                                                control instanceof EvolutionExecution evolution
                                                        && evolution.awaitingApproval)
                                .map(control -> control.staged.attempt())
                                .collect(java.util.stream.Collectors.toSet());
                fresh.nodes()
                        .restoreWaits(
                                fresh.id(),
                                epoch,
                                configuration.maxEventWaitsPerRun(),
                                configuration.maxEventBytes(),
                                CheckpointValues.object(CheckpointValues.get(data, "waitHistory")),
                                approvals);
                restoreClocksAndActivations(data, recovered, base, epoch, wall, now);
                if (CheckpointValues.list(data, "waits").size()
                        != CheckpointValues.number(
                                CheckpointValues.object(CheckpointValues.get(data, "resources")),
                                "eventWaits"))
                    throw CheckpointValues.invalid(
                            merak.api.InvalidCheckpointException.Reason.STATE);
                for (var raw : CheckpointValues.list(data, "waits")) {
                    var row = CheckpointValues.object(raw);
                    CheckpointValues.fields(row, "waitId", "staged", "deadline");
                    var staged =
                            completionData(
                                    CheckpointValues.get(row, "staged"),
                                    recovered.sourceEpoch,
                                    epoch);
                    var snapshot =
                            fresh.nodes()
                                    .waitSnapshot(
                                            UUID.fromString(CheckpointValues.text(row, "waitId")))
                                    .orElseThrow();
                    if (snapshot.phase() != merak.api.WaitSnapshot.Phase.WAITING
                            || !snapshot.attempt().equals(staged.attempt())
                            || staged.failure() != null
                            || recovered.waits.containsKey(staged.attempt()))
                        throw CheckpointValues.invalid(
                                merak.api.InvalidCheckpointException.Reason.STATE);
                    recovered.waits.put(
                            staged.attempt(),
                            new EventWaiting(
                                    staged,
                                    snapshot,
                                    DeadlineBudget.restore(
                                            CheckpointValues.object(
                                                    CheckpointValues.get(row, "deadline")),
                                            wall,
                                            now,
                                            System::nanoTime),
                                    fresh.resources().claimRestoredEventWait()));
                }
                for (var raw : CheckpointValues.list(data, "pending")) {
                    var pending = completionData(raw, recovered.sourceEpoch, epoch);
                    if (recovered.pending.put(pending.eventId(), pending) != null)
                        throw CheckpointValues.invalid(
                                merak.api.InvalidCheckpointException.Reason.IDENTITY);
                }
                var holdScopes = new LinkedHashMap<String, ExecutionCoordinator>();
                recovered.scopes.forEach((path, scope) -> holdScopes.put(path, scope.coordinator));
                (restoredHolds == null ? new EvolutionHolds() : restoredHolds)
                        .restoreLive(
                                holdScopes,
                                recovered.sourceEpoch,
                                savedProtocol.revision(),
                                epoch,
                                recovered.savedAt,
                                wall,
                                now);
                var parameters = new LinkedHashMap<String, Values>();
                recovered.scopes.forEach(
                        (path, scope) -> parameters.put(path, scope.execution.job().parameters()));
                var savedNodes = new LinkedHashMap<String, merak.api.NodeSnapshot>();
                fresh.nodes()
                        .snapshots()
                        .forEach(
                                (key, node) ->
                                        savedNodes.put(
                                                key,
                                                new merak.api.NodeSnapshot(
                                                        node.identity(),
                                                        node.state(),
                                                        node.attemptsStarted(),
                                                        node.latestAttempt()
                                                                .map(
                                                                        attempt ->
                                                                                attempt.identity()
                                                                                                        .ownerEpoch()
                                                                                                == epoch
                                                                                        ? new merak
                                                                                                .api
                                                                                                .AttemptSnapshot(
                                                                                                CheckpointValues
                                                                                                        .owned(
                                                                                                                attempt
                                                                                                                        .identity(),
                                                                                                                recovered
                                                                                                                        .sourceEpoch),
                                                                                                attempt
                                                                                                        .state())
                                                                                        : attempt))));
                var parents = new LinkedHashMap<String, merak.api.TaskScopeParent>();
                if (scopeHistory != null)
                    scopeHistory
                            .scopes()
                            .forEach(
                                    (path, scope) ->
                                            scope.origin()
                                                    .parent()
                                                    .ifPresent(
                                                            parent ->
                                                                    parents.put(
                                                                            path,
                                                                            new merak.api
                                                                                    .TaskScopeParent(
                                                                                    parent
                                                                                                            .ownerEpoch()
                                                                                                    == epoch
                                                                                            ? CheckpointValues
                                                                                                    .owned(
                                                                                                            parent,
                                                                                                            recovered
                                                                                                                    .sourceEpoch)
                                                                                            : parent,
                                                                                    scope.origin()
                                                                                            .definition()))));
                var view =
                        new merak.api.TaskCheckpointView(
                                fresh.id(),
                                recovered.sourceEpoch,
                                true,
                                fresh.job().parameters(),
                                fresh.nodes().taskStateSnapshots(),
                                savedNodes,
                                parameters,
                                parents);
                if (recovered.effects != null) {
                    var entries = new LinkedHashMap<>(recovered.effects.entries());
                    var expirations = CheckpointValues.list(rootClock, "expiresAt");
                    var deadline =
                            expirations.isEmpty()
                                    ? java.time.Instant.MAX
                                    : java.time.Instant.parse((String) expirations.get(0));
                    var stoppingDeadlines =
                            new LinkedHashMap<merak.api.AttemptIdentity, java.time.Instant>();
                    if (restoredHolds != null)
                        for (var hold : restoredHolds.stoppingHolds())
                            for (var target :
                                    restoredHolds
                                            .pendingStops()
                                            .getOrDefault(
                                                    restoredHolds.issueId(hold.leaseId()),
                                                    List.of()))
                                stoppingDeadlines.merge(
                                        target.attempt(),
                                        hold.expiresAt(),
                                        (left, right) -> left.isBefore(right) ? left : right);
                    for (var savedEntry : recovered.effects.entries().values()) {
                        var entry = savedEntry;
                        if ((entry.needsView()
                                        || entry.executionRecoverable()
                                                && entry.pendingTarget().isPresent())
                                && entry.recoveryView().isEmpty()) {
                            entry = entry.withView(StopRecoveryViewCheckpoint.capture(view));
                            entries.put(entry.attempt(), entry);
                        }
                        var originalView =
                                entry.recoveryView()
                                        .map(
                                                value ->
                                                        StopRecoveryViewCheckpoint.decode(
                                                                value, configuration))
                                        .orElse(view);
                        if (entry.recoveryView().isPresent())
                            StopRecoveryViewCheckpoint.validate(
                                    originalView,
                                    entry.attempt(),
                                    fresh.id(),
                                    fresh.job().parameters(),
                                    fresh.nodes().taskStateSnapshots(),
                                    scopeHistory,
                                    recovered.sourceEpoch,
                                    savedProtocol.revision());
                        if (entry.resolvedEpoch() != 0
                                || entry.confirmed()
                                || entry.pendingTarget().isEmpty()) continue;
                        var target = entry.pendingTarget().orElseThrow();
                        var node =
                                OwnerCheckpoint.stopTargetDefinition(
                                        scopeDefinitions, target.attempt());
                        for (var saved : target.bindings()) {
                            var binding = StopRecoveryCheckpoint.resolve(node, saved);
                            var request =
                                    StopRecoveryCheckpoint.request(
                                            target,
                                            epoch,
                                            saved.pipelineIndex(),
                                            stoppingDeadlines.getOrDefault(
                                                    target.attempt(), deadline),
                                            originalView);
                            if (!target.executionFence()
                                    || !CheckpointValues.list(target.local(), "operations")
                                            .isEmpty()
                                    || stoppingDeadlines.containsKey(target.attempt()))
                                binding.validateStopRecovery(request);
                            recovered.historicalBindings.put(
                                    new EffectKey(target.attempt(), saved.pipelineIndex()),
                                    new StopBinding(binding, request));
                        }
                    }
                    recovered.effects =
                            new AttemptEffectCheckpoint.Image(
                                    entries, recovered.effects.unknownThrough());
                }
                if (restoredHolds != null && !restoredHolds.stoppingHolds().isEmpty()) {
                    for (var hold : restoredHolds.stoppingHolds())
                        for (var target :
                                restoredHolds
                                        .pendingStops()
                                        .getOrDefault(
                                                restoredHolds.issueId(hold.leaseId()), List.of())) {
                            var node =
                                    OwnerCheckpoint.stopTargetDefinition(
                                            scopeDefinitions, target.attempt());
                            for (var saved : target.bindings()) {
                                var binding = StopRecoveryCheckpoint.resolve(node, saved);
                                var historical =
                                        recovered.historicalBindings.get(
                                                new EffectKey(
                                                        target.attempt(), saved.pipelineIndex()));
                                var request =
                                        StopRecoveryCheckpoint.request(
                                                target,
                                                epoch,
                                                saved.pipelineIndex(),
                                                hold.expiresAt(),
                                                historical == null
                                                        ? view
                                                        : historical.request().checkpoint());
                                binding.validateStopRecovery(request);
                                recovered.stopBindings.put(
                                        new StopKey(
                                                hold.leaseId(),
                                                target.attempt(),
                                                saved.pipelineIndex()),
                                        new StopBinding(binding, request));
                            }
                        }
                }
                for (var control : recovered.controls.values())
                    if (control instanceof EvolutionExecution evolution
                            && evolution.leader
                            && evolution.request.holdId() != null) {
                        if (restoredHolds == null || evolution.restoredHoldIssue == null)
                            throw CheckpointValues.invalid(
                                    merak.api.InvalidCheckpointException.Reason.STATE);
                        evolution.restoredHoldToken =
                                restoredHolds.liveToken(
                                        evolution.restoredHoldIssue, evolution.staged.attempt());
                    }
                var dispatchIssues = new java.util.HashSet<UUID>();
                for (var control : recovered.controls.values())
                    if (control instanceof EvolutionExecution evolution
                            && evolution.restoredDispatch != null) {
                        if (restoredHolds == null
                                || !dispatchIssues.add(evolution.restoredDispatch.issueId()))
                            throw CheckpointValues.invalid(
                                    merak.api.InvalidCheckpointException.Reason.STATE);
                        var token =
                                restoredHolds.liveToken(
                                        evolution.restoredDispatch.issueId(),
                                        evolution.staged.attempt());
                        var issue =
                                restoredHolds.issuanceHistory().stream()
                                        .filter(
                                                value ->
                                                        value.leaseId()
                                                                .equals(
                                                                        evolution.restoredDispatch
                                                                                .issueId()))
                                        .findFirst()
                                        .orElseThrow();
                        var held = restoredHolds.get(token).orElseThrow().prepared();
                        if (issue.kind() != HoldCheckpoint.Kind.DISPATCH
                                || held.stopPhase()
                                        != (evolution.recoverDispatchRevocation
                                                ? merak.api.PreparedEvolution.StopPhase.STOPPING
                                                : merak.api.PreparedEvolution.StopPhase.CONFIRMED))
                            throw CheckpointValues.invalid(
                                    merak.api.InvalidCheckpointException.Reason.STATE);
                        var compiled = evolution.pendingPatch;
                        var original =
                                recovered.definitions.source(
                                        evolution.staged.attempt(), evolution.sourceRevision);
                        var changed =
                                RuntimeTopology.changedNodes(
                                        original, compiled.graph(), compiled.replacedNodes());
                        var names = new java.util.HashSet<>(changed);
                        names.retainAll(original.nodes().keySet());
                        long cost =
                                changed.stream()
                                        .filter(compiled.graph().nodes()::containsKey)
                                        .count();
                        if (evolution.sourceRevision != evolution.request.expectedTopologyRevision()
                                || !names.equals(held.members().keySet())
                                || cost != evolution.restoredDispatch.reservedNodes())
                            throw CheckpointValues.invalid(
                                    merak.api.InvalidCheckpointException.Reason.STATE);
                        evolution.dispatchHold = held;
                        evolution.nodeReservation =
                                fresh.resources()
                                        .claimRestoredExpansionNodes(
                                                evolution.restoredDispatch.reservedNodes());
                        evolution.restoredDispatch = null;
                    }
                if (restoredHolds != null
                        && restoredHolds.issuanceHistory().stream()
                                .anyMatch(
                                        issue ->
                                                !issue.closed()
                                                        && issue.kind()
                                                                == HoldCheckpoint.Kind.DISPATCH
                                                        && !dispatchIssues.contains(
                                                                issue.leaseId())))
                    throw CheckpointValues.invalid(
                            merak.api.InvalidCheckpointException.Reason.STATE);
                validateRestoredOwner(recovered, fresh, data);
                if (scopeHistory == null)
                    OwnerCheckpoint.validateResources(
                            fresh.job().graph(),
                            fresh.nodes(),
                            CheckpointValues.object(CheckpointValues.get(data, "resources")));
                else
                    OwnerCheckpoint.validateResources(
                            scopeHistory,
                            scopeDefinitions,
                            restoredHistory,
                            CheckpointValues.object(CheckpointValues.get(data, "resources")));
                var executable = new java.util.ArrayList<ActorAgentGraph>();
                recovered.scopes.values().forEach(scope -> executable.add(scope.graph()));
                for (var control : recovered.controls.values())
                    if (control instanceof EvolutionExecution evolution
                            && evolution.leader
                            && evolution.authorizedCandidate != null) {
                        var candidate = evolution.authorizedCandidate;
                        executable.add(
                                candidate.compiled() == null
                                        ? candidate.patch().graph()
                                        : candidate.compiled().graph());
                    }
                DurableGraphValidation.checkpoint(executable, view);
                authorize.accept(recoveryAuthorizations(recovered, scopeHistory, epoch));
                fresh.resources().admitRestored();
                recovered.definitions = null;
                fresh.snapshot()
                        .set(
                                new RunSnapshot(
                                        fresh.id(),
                                        state,
                                        CheckpointValues.number(data, "transitions")));
                return new Submit(
                        base.id(),
                        base.job(),
                        base.started(),
                        base.identities(),
                        base.snapshot(),
                        base.nodes(),
                        base.resources(),
                        recovered);
            } catch (merak.api.InvalidCheckpointException failure) {
                fresh.resources().close();
                throw failure;
            } catch (IllegalArgumentException
                    | IllegalStateException
                    | ArithmeticException
                    | java.time.DateTimeException
                    | NullPointerException
                    | ClassCastException
                    | java.util.NoSuchElementException failure) {
                fresh.resources().close();
                throw CheckpointValues.invalid(merak.api.InvalidCheckpointException.Reason.DATA);
            } catch (RuntimeException | Error failure) {
                fresh.resources().close();
                throw failure;
            }
        }

        private static List<RecoveryAuthorization> recoveryAuthorizations(
                Recovery recovered, ScopeHistoryCheckpoint.Image history, long epoch) {
            if (recovered.evolutionOperations == null) return List.of();
            var checks = new LinkedHashMap<EvolutionOperations.Key, RecoveryAuthorization>();
            for (var entry : recovered.evolutionOperations.admitted()) {
                var admission = entry.admission().orElseThrow();
                long revision =
                        entry.mode() == merak.api.GraphEvolutionMode.PATCH_SCOPE
                                ? admission.beforeRevision()
                                : history.scopes().get(admission.scope()).origin().parentRevision();
                recoveryAuthorization(checks, recovered, history, entry, revision, epoch, null);
            }
            for (var control : recovered.controls.values())
                if (control instanceof EvolutionExecution evolution && evolution.leader)
                    recoveryAuthorization(
                            checks,
                            recovered,
                            history,
                            evolution.operation,
                            evolution.sourceRevision,
                            epoch,
                            evolution);
            return List.copyOf(checks.values());
        }

        private static void recoveryAuthorization(
                Map<EvolutionOperations.Key, RecoveryAuthorization> checks,
                Recovery recovered,
                ScopeHistoryCheckpoint.Image history,
                EvolutionOperations.Entry entry,
                long revision,
                long epoch,
                EvolutionExecution control) {
            var graph = recovered.definitions.source(entry.source(), revision);
            var policy =
                    graph.nodes()
                            .get(entry.source().node().nodeId())
                            .evolutionPolicy()
                            .orElseThrow();
            if (!policy.contractHash().equals(entry.policyHash()))
                throw CheckpointValues.invalid(merak.api.InvalidCheckpointException.Reason.GRAPH);
            if (policy.authorization().isEmpty()) return;
            var attempt = CheckpointValues.owned(entry.source(), epoch);
            var request =
                    new merak.graph.GraphEvolutionAuthorization.Request(
                            attempt,
                            entry.request(),
                            policy.contractHash(),
                            history.scopes().get(attempt.node().path()).topology().revision(),
                            merak.graph.GraphEvolutionAuthorization.Stage.BEFORE_RECOVERY);
            var clock = recovered.attempts.get(attempt);
            var authorizationDeadline = control == null ? null : control.authorizationDeadline;
            var admissionDeadline = entry.accepted() ? null : entry.request().admissionDeadline();
            var holdDeadline =
                    control == null || control.dispatchHold == null
                            ? null
                            : control.dispatchHold.expiresAt();
            checks.put(
                    entry.key(),
                    new RecoveryAuthorization(
                            policy.authorization().orElseThrow(),
                            request,
                            () -> {
                                long remaining = recovered.budget.remainingNanos();
                                if (clock != null)
                                    remaining =
                                            Math.min(remaining, clock.remaining(System.nanoTime()));
                                if (authorizationDeadline != null)
                                    remaining =
                                            Math.min(
                                                    remaining,
                                                    authorizationDeadline.remainingNanos());
                                for (var deadline :
                                        new java.time.Instant[] {admissionDeadline, holdDeadline})
                                    if (deadline != null) {
                                        var now = java.time.Instant.now();
                                        if (!deadline.isAfter(now)) return 0;
                                        try {
                                            remaining =
                                                    Math.min(
                                                            remaining,
                                                            Duration.between(now, deadline)
                                                                    .toNanos());
                                        } catch (ArithmeticException ignored) {
                                        }
                                    }
                                return remaining;
                            }));
        }

        private static ChildControl restoreControl(
                merak.api.AttemptIdentity parent,
                Recovery recovered,
                Map<merak.api.AttemptIdentity, Values> rows,
                RunResources resources,
                long epoch) {
            var previous = recovered.controls.get(parent);
            if (previous != null) return previous;
            var row = rows.get(parent);
            var owner = recovered.scopes.get(parent.node().path());
            if (row == null
                    || owner == null
                    || owner.coordinator.nodeSnapshot(parent.node().nodeId()).state()
                            != merak.api.NodeState.CHILD_WAIT
                    || !owner.coordinator
                            .attempt(parent.node().nodeId())
                            .orElseThrow()
                            .equals(parent))
                throw CheckpointValues.invalid(merak.api.InvalidCheckpointException.Reason.STATE);
            var staged =
                    completionData(
                            CheckpointValues.get(row, "staged"), recovered.sourceEpoch, epoch);
            var node = owner.graph().nodes().get(parent.node().nodeId());
            String definition = CheckpointValues.text(row, "definition");
            if (!staged.attempt().equals(parent)
                    || staged.failure() != null
                    || CheckpointValues.flag(row, "metricsFinished"))
                throw CheckpointValues.invalid(merak.api.InvalidCheckpointException.Reason.STATE);
            staged.selection().ifPresent(node.controls()::validateSelection);
            ChildControl control;
            if (CheckpointValues.text(row, "kind").equals("EVOLUTION")) {
                if (staged.evolution().isEmpty()
                        || staged.selection().isPresent()
                        || !definition.equals(staged.evolution().orElseThrow().operationId())
                        || !CheckpointValues.list(row, "firstFailure").isEmpty())
                    throw CheckpointValues.invalid(
                            merak.api.InvalidCheckpointException.Reason.STATE);
                control =
                        restoreEvolutionControl(
                                owner,
                                staged,
                                CheckpointValues.object(CheckpointValues.get(row, "state")),
                                recovered,
                                epoch);
            } else if (staged.evolution().isPresent())
                throw CheckpointValues.invalid(merak.api.InvalidCheckpointException.Reason.STATE);
            else if (CheckpointValues.text(row, "kind").equals("FAN_OUT")) {
                var declared = node.fanOuts().get(definition);
                if (declared == null)
                    throw CheckpointValues.invalid(
                            merak.api.InvalidCheckpointException.Reason.GRAPH);
                var state =
                        FanOutState.restore(
                                parent,
                                declared,
                                CheckpointValues.object(CheckpointValues.get(row, "state")));
                if (state.phase() != FanOutState.Phase.RUNNING)
                    throw CheckpointValues.invalid(
                            merak.api.InvalidCheckpointException.Reason.STATE);
                var expansion = new Expansion(owner, staged, declared, state);
                expansion.firstFailure =
                        CheckpointFailure.decode(CheckpointValues.list(row, "firstFailure"));
                control = expansion;
            } else if (CheckpointValues.text(row, "kind").equals("LOOP")) {
                var declared = node.loops().get(definition);
                if (declared == null)
                    throw CheckpointValues.invalid(
                            merak.api.InvalidCheckpointException.Reason.GRAPH);
                var state =
                        LoopState.restore(
                                parent,
                                declared,
                                resources,
                                CheckpointValues.object(CheckpointValues.get(row, "state")));
                if (state.snapshot().phase() != merak.api.LoopSnapshot.Phase.RUNNING
                        || !CheckpointValues.list(row, "firstFailure").isEmpty())
                    throw CheckpointValues.invalid(
                            merak.api.InvalidCheckpointException.Reason.STATE);
                control = new LoopExecution(owner, staged, declared, state);
            } else throw CheckpointValues.invalid(merak.api.InvalidCheckpointException.Reason.DATA);
            recovered.controls.put(parent, control);
            return control;
        }

        private static EvolutionExecution restoreEvolutionControl(
                Scope owner, NodeCompleted staged, Values state, Recovery recovered, long epoch) {
            if (recovered.evolutionOperations == null || recovered.definitions == null)
                throw CheckpointValues.invalid(merak.api.InvalidCheckpointException.Reason.STATE);
            var image = EvolutionControlCheckpoint.decode(state);
            var request = staged.evolution().orElseThrow();
            if (image.authorization()
                            .filter(
                                    stage ->
                                            stage
                                                    == merak.graph.GraphEvolutionAuthorization.Stage
                                                            .BEFORE_COMMIT)
                            .isPresent()
                    && image.dispatch().isEmpty())
                throw CheckpointValues.invalid(merak.api.InvalidCheckpointException.Reason.STATE);
            var sourceGraph =
                    recovered.definitions.source(staged.attempt(), image.sourceRevision());
            var policy =
                    sourceGraph
                            .nodes()
                            .get(staged.attempt().node().nodeId())
                            .evolutionPolicy()
                            .orElseThrow();
            var operation =
                    recovered
                            .evolutionOperations
                            .lookup(owner.path, request, policy.contractHash())
                            .orElseThrow();
            boolean executing =
                    image.phase() == EvolutionControlCheckpoint.Phase.EXECUTING
                            || image.phase() == EvolutionControlCheckpoint.Phase.REAUTHORIZING;
            if (operation.terminal()
                    || !policy.modes().contains(request.mode())
                    || image.leader() && !operation.source().equals(staged.attempt())
                    || !image.leader() && operation.source().equals(staged.attempt())
                    || image.leader() && operation.accepted() != executing)
                throw CheckpointValues.invalid(
                        merak.api.InvalidCheckpointException.Reason.IDENTITY);
            var control =
                    new EvolutionExecution(
                            owner,
                            staged,
                            policy,
                            operation,
                            image.leader(),
                            image.sourceRevision());
            control.restoredDispatch = image.dispatch().orElse(null);
            control.recoverDispatchRevocation =
                    image.phase() == EvolutionControlCheckpoint.Phase.REVOKING;
            if (image.dispatch().isPresent()
                    && (request.mode() != merak.api.GraphEvolutionMode.PATCH_SCOPE
                            || request.holdId() != null))
                throw CheckpointValues.invalid(merak.api.InvalidCheckpointException.Reason.STATE);
            control.restoredHoldIssue = image.holdIssue().orElse(null);
            if (image.holdIssue().isPresent() && request.holdId() == null)
                throw CheckpointValues.invalid(merak.api.InvalidCheckpointException.Reason.STATE);
            control.recoveryAuthorizationRequired =
                    image.leader() && operation.accepted() && policy.authorization().isPresent();
            control.pendingRecovery =
                    image.leader()
                            && (!operation.accepted() || control.recoveryAuthorizationRequired);
            if (image.phase() == EvolutionControlCheckpoint.Phase.REAUTHORIZING
                    && !control.recoveryAuthorizationRequired)
                throw CheckpointValues.invalid(merak.api.InvalidCheckpointException.Reason.GRAPH);
            if (image.candidate().isPresent()) {
                var expected = image.candidate().orElseThrow();
                control.retiredRegions = expected.retiredRegions();
                if (request.mode() == merak.api.GraphEvolutionMode.PATCH_SCOPE) {
                    if (executing)
                        throw CheckpointValues.invalid(
                                merak.api.InvalidCheckpointException.Reason.STATE);
                    var compiled =
                            policy.compilePatch(
                                    request.patch(),
                                    EvolutionOperations.compilationBase(
                                            sourceGraph, expected.retiredRegions()),
                                    true);
                    if (!compiled.manifest().equals(expected.manifest())
                            || !compiled.cost().equals(expected.cost()))
                        throw CheckpointValues.invalid(
                                merak.api.InvalidCheckpointException.Reason.GRAPH);
                    control.authorizedCandidate =
                            new EvolutionCompiled(
                                    staged.attempt(), control.token, null, compiled, null);
                    if (image.phase() == EvolutionControlCheckpoint.Phase.REVOKING
                            || image.authorization()
                                    .filter(
                                            stage ->
                                                    stage
                                                            == merak.graph
                                                                    .GraphEvolutionAuthorization
                                                                    .Stage.BEFORE_COMMIT)
                                    .isPresent()) control.pendingPatch = compiled;
                } else {
                    if (!expected.retiredRegions().isEmpty())
                        throw CheckpointValues.invalid(
                                merak.api.InvalidCheckpointException.Reason.STATE);
                    var compiled = policy.compile(request.document(), request.mode(), true);
                    if (!compiled.manifest().equals(expected.manifest())
                            || !compiled.cost().equals(expected.cost()))
                        throw CheckpointValues.invalid(
                                merak.api.InvalidCheckpointException.Reason.GRAPH);
                    if (executing) {
                        var admission = operation.admission().orElseThrow();
                        if (!admission.manifest().equals(compiled.manifest())
                                || !admission.cost().equals(compiled.cost()))
                            throw CheckpointValues.invalid(
                                    merak.api.InvalidCheckpointException.Reason.STATE);
                        control.compiled = compiled;
                    } else
                        control.authorizedCandidate =
                                new EvolutionCompiled(
                                        staged.attempt(), control.token, compiled, null, null);
                }
            }
            if (image.authorization().isPresent()) {
                var authorization = policy.authorization().orElseThrow();
                var clock = image.authorizationDeadline().orElseThrow();
                if (!CheckpointValues.text(clock, "savedAt").equals(recovered.savedAt.toString())
                        || !CheckpointValues.flag(clock, "limited")
                        || CheckpointValues.number(clock, "remainingNanos")
                                > authorization.timeout().toNanos())
                    throw CheckpointValues.invalid(
                            merak.api.InvalidCheckpointException.Reason.STATE);
                control.authorizationStage = image.authorization().orElseThrow();
                control.authorizationDeadline =
                        DeadlineBudget.restore(
                                clock,
                                java.time.Instant.now(),
                                System.nanoTime(),
                                System::nanoTime);
            }
            if (image.approval().isPresent()) {
                var binding = image.approval().orElseThrow().binding();
                validateApprovalBinding(
                        binding, staged, policy, recovered.sourceEpoch, recovered.savedAt);
                control.approvalBinding = binding;
                control.approvalDeadline = binding.expiresAt();
                control.approvalHash =
                        binding.request().metadata().require("contentHash", String.class);
                control.awaitingApproval =
                        image.phase() == EvolutionControlCheckpoint.Phase.AWAITING_APPROVAL;
            }
            if (policy.authorization()
                            .flatMap(merak.graph.GraphEvolutionAuthorization::approval)
                            .isPresent()
                    && image.leader()
                    && !image.authorization()
                            .equals(
                                    Optional.of(
                                            merak.graph.GraphEvolutionAuthorization.Stage
                                                    .BEFORE_COMPILE))
                    && image.approval().isEmpty())
                throw CheckpointValues.invalid(merak.api.InvalidCheckpointException.Reason.STATE);
            return control;
        }

        private static void validateApprovalBinding(
                merak.api.WaitSnapshot binding,
                NodeCompleted staged,
                merak.graph.GraphEvolutionPolicy policy,
                long savedEpoch,
                java.time.Instant savedAt) {
            var authorization = policy.authorization().orElseThrow();
            var limits = authorization.approval().orElseThrow();
            var metadata = binding.request().metadata();
            CheckpointValues.fields(
                    metadata,
                    "kind",
                    "proposalHash",
                    "policyHash",
                    "authorization",
                    "attempt",
                    "waitId",
                    "expiresAt",
                    "contentHash");
            var source = CheckpointValues.attempt(CheckpointValues.get(metadata, "attempt"));
            var unhashed = new LinkedHashMap<>(metadata.asMap());
            unhashed.remove("contentHash");
            if (binding.attempt().ownerEpoch() > savedEpoch
                    || source.ownerEpoch() > savedEpoch
                    || !CheckpointValues.owned(binding.attempt(), staged.attempt().ownerEpoch())
                            .equals(staged.attempt())
                    || !CheckpointValues.owned(source, staged.attempt().ownerEpoch())
                            .equals(staged.attempt())
                    || !CheckpointValues.text(metadata, "kind").equals("graphEvolutionApproval")
                    || !CheckpointValues.text(metadata, "proposalHash")
                            .equals(staged.evolution().orElseThrow().proposalHash())
                    || !CheckpointValues.text(metadata, "policyHash").equals(policy.contractHash())
                    || !CheckpointValues.object(CheckpointValues.get(metadata, "authorization"))
                            .asMap()
                            .equals(
                                    Map.of(
                                            "type",
                                            authorization.reference().type(),
                                            "version",
                                            authorization.reference().version()))
                    || !binding.waitId()
                            .toString()
                            .equals(CheckpointValues.text(metadata, "waitId"))
                    || !binding.expiresAt()
                            .toString()
                            .equals(CheckpointValues.text(metadata, "expiresAt"))
                    || !JsonConfiguration.fingerprint(Values.copyOf(unhashed))
                            .equals(CheckpointValues.text(metadata, "contentHash"))
                    || !binding.request().key().equals("graph.approval." + binding.waitId())
                    || !binding.request().eventSchema().equals(evolutionApprovalSchema())
                    || !binding.request().timeout().equals(limits.timeout())
                    || binding.request().maxEventBytes() != limits.maxEventBytes()
                    || binding.expiresAt().isAfter(savedAt.plus(limits.timeout())))
                throw CheckpointValues.invalid(merak.api.InvalidCheckpointException.Reason.STATE);
        }

        private static void restoreClocksAndActivations(
                Values data,
                Recovery recovered,
                Submit base,
                long epoch,
                java.time.Instant wall,
                long now) {
            for (var raw : CheckpointValues.list(data, "retryClocks")) {
                var row = CheckpointValues.object(raw);
                CheckpointValues.fields(row, "node", "deadline");
                var node = CheckpointValues.node(CheckpointValues.get(row, "node"));
                var scope = recovered.scopes.get(node.path());
                if (!node.runId().equals(base.id())
                        || scope == null
                        || !scope.coordinator.nodeSnapshot(node.nodeId()).identity().equals(node))
                    throw CheckpointValues.invalid(
                            merak.api.InvalidCheckpointException.Reason.IDENTITY);
                var image = CheckpointValues.object(CheckpointValues.get(row, "deadline"));
                var clock = DeadlineBudget.restore(image, wall, now, System::nanoTime);
                long timeout =
                        scope.graph()
                                .nodes()
                                .get(node.nodeId())
                                .executionPolicy()
                                .retry()
                                .maxElapsed()
                                .toNanos();
                if (clock.limited() != (timeout != 0)
                        || timeout != 0
                                && CheckpointValues.number(image, "remainingNanos") > timeout
                        || recovered.retryBudgets.put(node, clock) != null)
                    throw CheckpointValues.invalid(
                            merak.api.InvalidCheckpointException.Reason.STATE);
            }
            for (var raw : CheckpointValues.list(data, "active")) {
                var row = CheckpointValues.object(raw);
                CheckpointValues.fields(row, "activation", "deadline", "continuation");
                var recorded = CheckpointValues.object(CheckpointValues.get(row, "activation"));
                var identity = CheckpointValues.attempt(CheckpointValues.get(recorded, "attempt"));
                var scope = recovered.scopes.get(identity.node().path());
                if (scope == null)
                    throw CheckpointValues.invalid(
                            merak.api.InvalidCheckpointException.Reason.IDENTITY);
                var activation = OwnerCheckpoint.activation(scope.graph(), recorded.asMap(), epoch);
                var attempt = activation.attempt();
                var node = scope.coordinator.nodeSnapshot(attempt.node().nodeId());
                var total = recovered.retryBudgets.get(attempt.node());
                if (node.state().terminal()
                        || node.state() == merak.api.NodeState.READY
                        || node.state() == merak.api.NodeState.PENDING
                        || node.state() == merak.api.NodeState.RETRY_WAIT
                        || !node.latestAttempt().orElseThrow().identity().equals(attempt)
                        || total == null
                        || recovered.activations.put(attempt, activation) != null)
                    throw CheckpointValues.invalid(
                            merak.api.InvalidCheckpointException.Reason.STATE);
                recovered.attempts.put(
                        attempt,
                        AttemptDeadline.restore(
                                attempt,
                                activation.node().executionPolicy(),
                                total,
                                CheckpointValues.object(CheckpointValues.get(row, "deadline")),
                                wall,
                                now));
                scope.coordinator.validateRestoredActivation(activation);
                var continuations = CheckpointValues.list(row, "continuation");
                if (continuations.size() > 1)
                    throw CheckpointValues.invalid(
                            merak.api.InvalidCheckpointException.Reason.DATA);
                if (!continuations.isEmpty()) {
                    var continuation = CheckpointValues.object(continuations.get(0));
                    var clock = ContinuationDeadline.restore(continuation, wall, now);
                    var deadline =
                            CheckpointValues.object(CheckpointValues.get(continuation, "deadline"));
                    long timeout = activation.node().executionPolicy().queueTimeout().toNanos();
                    if (clock.limited() != (timeout != 0)
                            || timeout != 0
                                    && CheckpointValues.number(deadline, "remainingNanos")
                                            > timeout)
                        throw CheckpointValues.invalid(
                                merak.api.InvalidCheckpointException.Reason.STATE);
                    recovered.continuations.put(attempt, clock);
                }
            }
            for (var raw : CheckpointValues.list(data, "retries")) {
                var row = CheckpointValues.object(raw);
                CheckpointValues.fields(row, "attempt", "delay", "failure");
                var previous = CheckpointValues.attempt(CheckpointValues.get(row, "attempt"));
                var attempt = CheckpointValues.owned(previous, epoch);
                var scope = recovered.scopes.get(attempt.node().path());
                if (previous.ownerEpoch() >= epoch
                        || scope == null
                        || !scope.coordinator
                                .attempt(attempt.node().nodeId())
                                .orElseThrow()
                                .equals(attempt)
                        || scope.coordinator.nodeSnapshot(attempt.node().nodeId()).state()
                                != merak.api.NodeState.RETRY_WAIT)
                    throw CheckpointValues.invalid(
                            merak.api.InvalidCheckpointException.Reason.IDENTITY);
                var failure = CheckpointFailure.decode(CheckpointValues.list(row, "failure"));
                var image = CheckpointValues.object(CheckpointValues.get(row, "delay"));
                var delay = DeadlineBudget.restore(image, wall, now, System::nanoTime);
                var policy =
                        scope.graph()
                                .nodes()
                                .get(attempt.node().nodeId())
                                .executionPolicy()
                                .retry();
                if (failure == null
                        || !policy.enabled()
                        || attempt.number() >= policy.maxAttempts()
                        || !delay.limited()
                        || CheckpointValues.number(image, "remainingNanos")
                                > Math.max(1, policy.maxBackoff().toNanos())
                        || !recovered.retryBudgets.containsKey(attempt.node())
                        || recovered.retries.put(attempt, new RetryWait(delay, failure)) != null)
                    throw CheckpointValues.invalid(
                            merak.api.InvalidCheckpointException.Reason.STATE);
            }
        }

        private static void validateRestoredOwner(Recovery recovered, Submit fresh, Values data) {
            var activeNodes = new java.util.HashSet<merak.api.NodeIdentity>();
            var pendingAttempts = new java.util.HashSet<merak.api.AttemptIdentity>();
            for (var pending : recovered.pending.values()) {
                if (!pendingAttempts.add(pending.attempt())
                        || !recovered.activations.containsKey(pending.attempt())
                        || recovered.controls.containsKey(pending.attempt())
                        || recovered.waits.containsKey(pending.attempt()))
                    throw CheckpointValues.invalid(
                            merak.api.InvalidCheckpointException.Reason.STATE);
                if (recovered
                                .scopes
                                .get(pending.attempt().node().path())
                                .coordinator
                                .nodeSnapshot(pending.attempt().node().nodeId())
                                .state()
                        != merak.api.NodeState.CHILD_WAIT)
                    throw CheckpointValues.invalid(
                            merak.api.InvalidCheckpointException.Reason.STATE);
                var activation = recovered.activations.get(pending.attempt());
                pending.selection().ifPresent(activation.node().controls()::validateSelection);
            }
            for (var scope : recovered.scopes.values())
                for (var node : scope.coordinator.index().scopeSnapshots().values()) {
                    if (scope.coordinator.stoppingAttempt(node.identity().nodeId()).isPresent()) {
                        var attempt = node.latestAttempt().orElseThrow().identity();
                        if (recovered.activations.containsKey(attempt)
                                || recovered.controls.containsKey(attempt)
                                || recovered.waits.containsKey(attempt)
                                || recovered.retries.containsKey(attempt)
                                || recovered.retryBudgets.containsKey(node.identity()))
                            throw CheckpointValues.invalid(
                                    merak.api.InvalidCheckpointException.Reason.STATE);
                        continue;
                    }
                    if (node.state().terminal()
                            || node.state() == merak.api.NodeState.PENDING
                            || node.state() == merak.api.NodeState.READY) continue;
                    var attempt = node.latestAttempt().orElseThrow().identity();
                    activeNodes.add(node.identity());
                    if (node.state() == merak.api.NodeState.RETRY_WAIT) {
                        if (!recovered.retries.containsKey(attempt))
                            throw CheckpointValues.invalid(
                                    merak.api.InvalidCheckpointException.Reason.STATE);
                    } else {
                        if (!recovered.activations.containsKey(attempt))
                            throw CheckpointValues.invalid(
                                    merak.api.InvalidCheckpointException.Reason.STATE);
                        boolean approval =
                                recovered.controls.get(attempt)
                                                instanceof EvolutionExecution evolution
                                        && evolution.awaitingApproval;
                        if (node.state() == merak.api.NodeState.WAITING_EVENT
                                        && !recovered.waits.containsKey(attempt)
                                || node.state() == merak.api.NodeState.CHILD_WAIT
                                        && !recovered.controls.containsKey(attempt)
                                        && !pendingAttempts.contains(attempt)
                                || approval && !recovered.waits.containsKey(attempt)
                                || recovered.waits.containsKey(attempt)
                                        && node.state()
                                                != (approval
                                                        ? merak.api.NodeState.CHILD_WAIT
                                                        : merak.api.NodeState.WAITING_EVENT)
                                || recovered.controls.containsKey(attempt)
                                        && node.state() != merak.api.NodeState.CHILD_WAIT)
                            throw CheckpointValues.invalid(
                                    merak.api.InvalidCheckpointException.Reason.STATE);
                    }
                }
            if (!activeNodes.equals(recovered.retryBudgets.keySet())
                    || recovered.waits.size()
                            != CheckpointValues.number(
                                    CheckpointValues.object(
                                            CheckpointValues.get(data, "resources")),
                                    "eventWaits"))
                throw CheckpointValues.invalid(merak.api.InvalidCheckpointException.Reason.STATE);
            long attempts = 0;
            for (var node : fresh.nodes().snapshots().values())
                attempts = Math.addExact(attempts, node.attemptsStarted());
            for (var scope : fresh.nodes().scopeHistory())
                for (var retired : scope.topology().retired().values())
                    attempts = Math.addExact(attempts, retired.node().attemptsStarted());
            var resources = CheckpointValues.object(CheckpointValues.get(data, "resources"));
            if (attempts != CheckpointValues.number(resources, "attemptRecords")
                    || fresh.nodes().snapshots().size()
                            > CheckpointValues.number(resources, "nodes"))
                throw CheckpointValues.invalid(merak.api.InvalidCheckpointException.Reason.STATE);
            for (var entry : recovered.waits.entrySet()) {
                if (!recovered.activations.containsKey(entry.getKey()))
                    throw CheckpointValues.invalid(
                            merak.api.InvalidCheckpointException.Reason.STATE);
                var staged = entry.getValue().staged();
                var control = recovered.controls.get(entry.getKey());
                if (staged.evolution().isPresent()) {
                    if (!(control instanceof EvolutionExecution evolution)
                            || !evolution.awaitingApproval
                            || !evolution.staged.equals(staged))
                        throw CheckpointValues.invalid(
                                merak.api.InvalidCheckpointException.Reason.STATE);
                    var binding = evolution.approvalBinding;
                    var wait = entry.getValue().snapshot();
                    if (!binding.waitId().equals(wait.waitId())
                            || !binding.request().equals(wait.request())
                            || !binding.expiresAt().equals(wait.expiresAt()))
                        throw CheckpointValues.invalid(
                                merak.api.InvalidCheckpointException.Reason.STATE);
                    evolution.approvalBinding = wait;
                } else if (control instanceof EvolutionExecution)
                    throw CheckpointValues.invalid(
                            merak.api.InvalidCheckpointException.Reason.STATE);
            }
            if (recovered.evolutionOperations != null)
                for (var operation : recovered.evolutionOperations.entries()) {
                    long leaders =
                            recovered.controls.values().stream()
                                    .filter(
                                            control ->
                                                    control instanceof EvolutionExecution evolution
                                                            && evolution.operation == operation
                                                            && evolution.leader)
                                    .count();
                    if (leaders != (operation.terminal() ? 0 : 1))
                        throw CheckpointValues.invalid(
                                merak.api.InvalidCheckpointException.Reason.STATE);
                }
            for (var control : recovered.controls.values()) {
                if (control instanceof EvolutionExecution evolution
                        && evolution.leader
                        && evolution.operation.accepted()
                        && evolution.request.mode()
                                == merak.api.GraphEvolutionMode.CONTINUE_WITH_GRAPH) {
                    if (recovered.effects == null)
                        throw CheckpointValues.invalid(
                                merak.api.InvalidCheckpointException.Reason.STATE);
                    try {
                        validateSegmentEffects(
                                fresh.nodes(),
                                evolution.owner.path,
                                evolution.staged.attempt(),
                                evolution.operation.admission().orElseThrow().scope(),
                                recovered.effects.entries(),
                                recovered.effects.unknownThrough());
                    } catch (merak.api.GraphEvolutionException invalid) {
                        throw CheckpointValues.invalid(
                                merak.api.InvalidCheckpointException.Reason.STATE);
                    }
                }
            }
            if (recovered.scopes.values().stream()
                    .anyMatch(scope -> scope.coordinator.isFinished()))
                throw CheckpointValues.invalid(merak.api.InvalidCheckpointException.Reason.STATE);
        }

        private void expireContinuation(
                merak.api.AttemptIdentity attempt, ContinuationDeadline deadline) {
            var clock = attemptDeadlines.get(attempt);
            if (clock == null || !deadline.expire(System.nanoTime())) return;
            var failure = clock.continuationExpired(System.nanoTime());
            if (failure != null)
                completed(
                        new NodeCompleted(
                                UUID.randomUUID(),
                                attempt,
                                Values.empty(),
                                Values.empty(),
                                failure));
        }

        @Override
        public Receive<JobCommand> createReceive() {
            ordinaryReceive =
                    newReceiveBuilder()
                            .onMessage(
                                    StateRequest.class,
                                    message -> {
                                        acceptState(message.request());
                                        return this;
                                    })
                            .onMessage(
                                    CaptureCheckpoint.class,
                                    message -> {
                                        captureCheckpoint(message.reply());
                                        return this;
                                    })
                            .onMessage(
                                    DeferredCompletion.class,
                                    message -> {
                                        var pending = pendingCompletions.get(message.eventId());
                                        var scope =
                                                pending == null ? null : scope(pending.attempt());
                                        if (pending != null
                                                && (scope == null || recoveryAuthorized(scope))) {
                                            pendingCompletions.remove(message.eventId());
                                            completed(pending);
                                        }
                                        return this;
                                    })
                            .onMessage(
                                    Compiled.class,
                                    message -> {
                                        if (submission.durability() == null && expireIfNeeded()
                                                || submission.snapshot().get().state()
                                                        != RunState.COMPILING) return this;
                                        if (message.failure() != null)
                                            finish(MerakJobResult.Status.FAILED, message.failure());
                                        else {
                                            execution =
                                                    new Submit(
                                                            submission.id(),
                                                            message.job(),
                                                            submission.started(),
                                                            submission.identities(),
                                                            submission.snapshot(),
                                                            submission.nodes(),
                                                            submission.resources());
                                            coordinator =
                                                    new ExecutionCoordinator(
                                                            submission.id(),
                                                            message.job().graph(),
                                                            submission.identities(),
                                                            submission.nodes(),
                                                            message.job().parameters(),
                                                            submission.durability() == null
                                                                    ? 0
                                                                    : submission
                                                                            .durability()
                                                                            .epoch());
                                            try {
                                                registerScope(
                                                        new Scope(
                                                                "/",
                                                                0,
                                                                Integer.MAX_VALUE,
                                                                coordinator,
                                                                execution,
                                                                null,
                                                                null));
                                            } catch (RuntimeException failure) {
                                                finish(MerakJobResult.Status.FAILED, failure);
                                                return this;
                                            }
                                            transition(RunState.RUNNING);
                                            if (submission.durability() == null) scheduleReady();
                                            else if (!expireIfNeeded()) {
                                                scheduleAfterInitialCommit = true;
                                                if (budget.limited())
                                                    scheduleDeadline(budget.remainingNanos());
                                            }
                                        }
                                        return this;
                                    })
                            .onMessage(
                                    NodeCompleted.class,
                                    message -> {
                                        completed(message);
                                        return this;
                                    })
                            .onMessage(
                                    EvolutionCompiled.class,
                                    message -> {
                                        evolutionCompiled(message);
                                        return this;
                                    })
                            .onMessage(
                                    EvolutionAuthorized.class,
                                    message -> {
                                        evolutionAuthorized(message);
                                        return this;
                                    })
                            .onMessage(
                                    EvolutionAuthorizationTimer.class,
                                    message -> {
                                        if (expireIfNeeded()) return this;
                                        var existing = childControls.get(message.attempt());
                                        if (existing instanceof EvolutionExecution control
                                                && control.token.equals(message.token())
                                                && message.authorization()
                                                        .equals(control.authorizationToken)) {
                                            if (control.authorizationDeadline.expired())
                                                finishEvolution(
                                                        control,
                                                        null,
                                                        new merak.api.GraphEvolutionException(
                                                                merak.api.GraphEvolutionException
                                                                        .Reason.DEADLINE));
                                            else scheduleEvolutionAuthorization(control);
                                        }
                                        return this;
                                    })
                            .onMessage(
                                    EvolutionAccessRequest.class,
                                    message -> {
                                        accessEvolution(message.request());
                                        return this;
                                    })
                            .onMessage(
                                    StopRecovered.class,
                                    message -> {
                                        stoppedRecovery(message);
                                        return this;
                                    })
                            .onMessage(
                                    RecoveredStopReady.class,
                                    message -> {
                                        var patch = revokingPatches.get(message.leaseId());
                                        if (patch != null && patch.recoverDispatchRevocation) {
                                            if (recoveryAuthorized(patch.owner))
                                                recoverPatchRevocation(patch);
                                            else patch.pendingRecovery = true;
                                        } else checkRecoveredStopping(message.leaseId());
                                        return this;
                                    })
                            .onMessage(
                                    EvolutionAdmissionTimer.class,
                                    message -> {
                                        if (expireIfNeeded()) return this;
                                        var existing = childControls.get(message.attempt());
                                        if (existing instanceof EvolutionExecution control
                                                && control.token.equals(message.token())
                                                && !control.operation.accepted()
                                                && !control.operation.terminal()) {
                                            try {
                                                validateEvolutionAdmissionDeadline(control);
                                                scheduleEvolutionAdmissionDeadline(control);
                                            } catch (RuntimeException expired) {
                                                var waiting =
                                                        eventWaits.get(control.staged.attempt());
                                                if (control.awaitingApproval && waiting != null)
                                                    expireEventWait(waiting);
                                                else finishEvolution(control, null, expired);
                                            }
                                        }
                                        return this;
                                    })
                            .onMessage(
                                    EvolutionHoldTimer.class,
                                    message -> {
                                        if (expireIfNeeded()) return this;
                                        var patch = revokingPatches.get(message.leaseId());
                                        if (patch != null) {
                                            checkPatchRevocation(patch);
                                            return this;
                                        }
                                        if (stoppingPreparations.containsKey(message.leaseId())) {
                                            checkStopping(message.leaseId());
                                            return this;
                                        }
                                        if (recoveredStopping.containsKey(message.leaseId())) {
                                            checkRecoveredStopping(message.leaseId());
                                            return this;
                                        }
                                        if (evolutionHolds.expired(
                                                message.leaseId(), java.time.Instant.now())) {
                                            releaseEvolutionHold(message.leaseId());
                                            if (!coordinator.isFinished()) scheduleReady();
                                        } else scheduleEvolutionHold(message.leaseId());
                                        return this;
                                    })
                            .onMessage(
                                    ReceiveEvent.class,
                                    message -> {
                                        receiveEvent(message);
                                        return this;
                                    })
                            .onMessage(
                                    EventWaitTimer.class,
                                    message -> {
                                        if (expireIfNeeded()) return this;
                                        var waiting = eventWaits.get(message.attempt());
                                        if (waiting != null
                                                && waiting.snapshot()
                                                        .waitId()
                                                        .equals(message.waitId())) {
                                            if (waiting.deadline().expired())
                                                expireEventWait(waiting);
                                            else scheduleEventWait(waiting);
                                        }
                                        return this;
                                    })
                            .onMessage(
                                    NodeStarted.class,
                                    message -> {
                                        if (!expireIfNeeded() && coordinator != null) {
                                            var scope = scope(message.attempt());
                                            if (scope != null) {
                                                scope.coordinator.started(message.attempt());
                                                scheduleAttemptTimer(message.attempt());
                                            }
                                        }
                                        return this;
                                    })
                            .onMessage(
                                    TaskMetadata.class,
                                    message -> {
                                        try {
                                            if (expireIfNeeded() || coordinator == null)
                                                return this;
                                            var scope = scope(message.attempt());
                                            if (scope != null
                                                    && !stoppingAttempts.containsKey(
                                                            message.attempt())
                                                    && scope.coordinator.acceptsTaskMetadata(
                                                            message.attempt())) {
                                                if (submission.durability() != null
                                                        && message.delivery()
                                                                .registration()
                                                                .filter(
                                                                        registration ->
                                                                                registration
                                                                                                .acquisition()
                                                                                        == null)
                                                                .isPresent())
                                                    throw new IllegalArgumentException(
                                                            "Durable diagnostic state requires an explicit checkpoint contract");
                                                message.delivery()
                                                        .event()
                                                        .ifPresent(
                                                                event ->
                                                                        scope.coordinator.taskEvent(
                                                                                message.attempt(),
                                                                                event));
                                                message.delivery()
                                                        .registration()
                                                        .ifPresent(
                                                                registration ->
                                                                        message.delivery()
                                                                                .ticket()
                                                                                .accept(
                                                                                        finalizer -> {
                                                                                            if (registration
                                                                                                            .acquisition()
                                                                                                    == null)
                                                                                                submission
                                                                                                        .nodes()
                                                                                                        .registerDiagnostic(
                                                                                                                registration
                                                                                                                        .key(),
                                                                                                                message
                                                                                                                        .attempt(),
                                                                                                                registration
                                                                                                                        .diagnostic(),
                                                                                                                finalizer);
                                                                                            else
                                                                                                registration
                                                                                                        .acquisition()
                                                                                                        .complete(
                                                                                                                submission
                                                                                                                        .nodes()
                                                                                                                        .acquireDiagnostic(
                                                                                                                                registration
                                                                                                                                        .key(),
                                                                                                                                message
                                                                                                                                        .attempt(),
                                                                                                                                registration
                                                                                                                                        .diagnostic(),
                                                                                                                                finalizer));
                                                                                        }));
                                            }
                                        } catch (RuntimeException failure) {
                                            finish(MerakJobResult.Status.FAILED, failure);
                                        } finally {
                                            message.delivery().ticket().close();
                                        }
                                        return this;
                                    })
                            .onMessage(
                                    NodeWaiting.class,
                                    message -> {
                                        if (!expireIfNeeded() && coordinator != null) {
                                            var scope = scope(message.attempt());
                                            if (scope != null
                                                    && scope.coordinator
                                                            .attempt(
                                                                    message.attempt()
                                                                            .node()
                                                                            .nodeId())
                                                            .filter(message.attempt()::equals)
                                                            .isPresent()
                                                    && scope.coordinator
                                                                    .nodeSnapshot(
                                                                            message.attempt()
                                                                                    .node()
                                                                                    .nodeId())
                                                                    .state()
                                                            != merak.api.NodeState.WAITING_EVENT
                                                    && scope.coordinator
                                                                    .nodeSnapshot(
                                                                            message.attempt()
                                                                                    .node()
                                                                                    .nodeId())
                                                                    .state()
                                                            != merak.api.NodeState.CHILD_WAIT
                                                    && scope.coordinator.waiting(
                                                            message.attempt(),
                                                            message.waiting()
                                                                    ? merak.api.NodeState.ASYNC_WAIT
                                                                    : merak.api.NodeState.RUNNING)
                                                    && message.waiting()) scheduleReady();
                                        }
                                        return this;
                                    })
                            .onMessage(
                                    ContinuationQueued.class,
                                    message -> {
                                        if (expireIfNeeded()
                                                || !attemptDeadlines.containsKey(message.attempt()))
                                            return this;
                                        if (message.deadline().expire(System.nanoTime()))
                                            expireContinuation(
                                                    message.attempt(), message.deadline());
                                        else if (message.deadline().queued()) {
                                            var previous =
                                                    continuationDeadlines.put(
                                                            message.attempt(), message.deadline());
                                            if (previous != null)
                                                timers.cancel(
                                                        new ContinuationTimer(
                                                                message.attempt(), previous.id()));
                                            scheduleContinuation(
                                                    message.attempt(), message.deadline());
                                        }
                                        return this;
                                    })
                            .onMessage(
                                    ContinuationStarted.class,
                                    message -> {
                                        if (expireIfNeeded()) return this;
                                        expireContinuation(message.attempt(), message.deadline());
                                        if (continuationDeadlines.remove(
                                                message.attempt(), message.deadline()))
                                            timers.cancel(
                                                    new ContinuationTimer(
                                                            message.attempt(),
                                                            message.deadline().id()));
                                        return this;
                                    })
                            .onMessage(
                                    ContinuationTimer.class,
                                    message -> {
                                        if (expireIfNeeded()) return this;
                                        var queued = continuationDeadlines.get(message.attempt());
                                        if (queued == null
                                                || !queued.id().equals(message.continuation()))
                                            return this;
                                        expireContinuation(message.attempt(), queued);
                                        if (attemptDeadlines.containsKey(message.attempt()))
                                            scheduleContinuation(message.attempt(), queued);
                                        return this;
                                    })
                            .onMessage(
                                    AttemptTimer.class,
                                    message -> {
                                        if (expireIfNeeded() || coordinator == null) return this;
                                        var clock = attemptDeadlines.get(message.attempt());
                                        if (clock != null) {
                                            Throwable failure = clock.expire(System.nanoTime());
                                            if (failure != null)
                                                completed(
                                                        new NodeCompleted(
                                                                UUID.randomUUID(),
                                                                message.attempt(),
                                                                Values.empty(),
                                                                Values.empty(),
                                                                failure));
                                            else scheduleAttemptTimer(message.attempt());
                                        }
                                        return this;
                                    })
                            .onMessage(
                                    NodeBudgetTimer.class,
                                    message -> {
                                        if (expireIfNeeded() || coordinator == null) return this;
                                        var scope = scopes.get(message.node().path());
                                        if (scope == null) return this;
                                        var total = retryBudgets.get(message.node());
                                        if (total == null) return this;
                                        if (!total.expired()) {
                                            scheduleNodeBudget(message.node());
                                            return this;
                                        }
                                        var attempt =
                                                scope.coordinator
                                                        .attempt(message.node().nodeId())
                                                        .orElseThrow();
                                        var clock = attemptDeadlines.get(attempt);
                                        if (clock != null) {
                                            Throwable failure = clock.expire(System.nanoTime());
                                            if (failure != null)
                                                completed(
                                                        new NodeCompleted(
                                                                UUID.randomUUID(),
                                                                attempt,
                                                                Values.empty(),
                                                                Values.empty(),
                                                                failure));
                                        } else {
                                            scope.coordinator
                                                    .retryExpired(
                                                            attempt, retryBudgetFailure(attempt))
                                                    .ifPresent(
                                                            result -> scopeFinished(scope, result));
                                            if (!coordinator.isFinished()) scheduleReady();
                                        }
                                        return this;
                                    })
                            .onMessage(
                                    RetryReady.class,
                                    message -> {
                                        if (expireIfNeeded() || coordinator == null) return this;
                                        RetryWait waiting = retryWaits.get(message.attempt());
                                        if (waiting == null) return this;
                                        var scope = scope(message.attempt());
                                        if (scope == null) return this;
                                        if (retryBudgets.get(message.attempt().node()).expired()) {
                                            var failure = retryBudgetFailure(message.attempt());
                                            retryWaits.remove(message.attempt());
                                            scope.coordinator
                                                    .retryExpired(message.attempt(), failure)
                                                    .ifPresent(
                                                            result -> scopeFinished(scope, result));
                                            if (!coordinator.isFinished()) scheduleReady();
                                        } else if (!waiting.delay().expired()) {
                                            timers.startSingleTimer(
                                                    message,
                                                    Duration.ofNanos(
                                                            Math.min(
                                                                    waiting.delay()
                                                                            .remainingNanos(),
                                                                    MAX_TIMER_SLICE_NANOS)));
                                        } else {
                                            retryWaits.remove(message.attempt());
                                            if (scope.coordinator.releaseRetry(message.attempt()))
                                                scheduleReady();
                                        }
                                        return this;
                                    })
                            .onMessage(
                                    NodeStopped.class,
                                    message -> {
                                        var lease = leases.remove(message.attempt());
                                        if (lease != null) lease.close();
                                        var stopRecord = stopRecords.get(message.attempt());
                                        if (stopRecord != null && stopRecord.discardable()) {
                                            historicalEffects.put(
                                                    message.attempt(),
                                                    effect(message.attempt(), stopRecord));
                                            stopRecords.remove(message.attempt());
                                        }
                                        boolean suspended =
                                                suspendedActors.remove(message.attempt());
                                        if (!expireIfNeeded() && coordinator != null) {
                                            var scope = scope(message.attempt());
                                            if (!suspended
                                                    && scope != null
                                                    && !stoppingAttempts.containsKey(
                                                            message.attempt()))
                                                scope.coordinator
                                                        .stopped(message.attempt())
                                                        .ifPresent(
                                                                result ->
                                                                        scopeFinished(
                                                                                scope, result));
                                            var patch =
                                                    revokingPatches.get(
                                                            stoppingAttempts.get(
                                                                    message.attempt()));
                                            if (patch != null) checkPatchRevocation(patch);
                                            if (!coordinator.isFinished()) scheduleReady();
                                        }
                                        return this;
                                    })
                            .onMessage(
                                    ResourceAvailable.class,
                                    message -> {
                                        wakeQueued.set(false);
                                        if (coordinator != null) scheduleReady();
                                        return this;
                                    })
                            .onMessage(
                                    Deadline.class,
                                    message -> {
                                        if (!expireIfNeeded() && budget.limited())
                                            scheduleDeadline(budget.remainingNanos());
                                        return this;
                                    })
                            .onMessage(
                                    CancelJob.class,
                                    message -> {
                                        finish(
                                                MerakJobResult.Status.CANCELLED,
                                                new CancellationException("Job cancelled"));
                                        return this;
                                    })
                            .onSignal(
                                    PostStop.class,
                                    signal -> {
                                        for (var reply : List.copyOf(recoveryReceipts))
                                            reply.completeExceptionally(
                                                    new CancellationException(
                                                            "Run owner stopped before event acceptance"));
                                        recoveryReceipts.clear();
                                        recoveryEvents.clear();
                                        if (submission.durability() != null) {
                                            var failure =
                                                    new merak.api.DurabilityException(
                                                            submission.id(),
                                                            merak.api.DurabilityException.Reason
                                                                    .UNAVAILABLE);
                                            submission
                                                    .durability()
                                                    .ready
                                                    .completeExceptionally(failure);
                                            var stored = submission.durability().current();
                                            if (stored != null
                                                    && (stored.state().terminal()
                                                            || stored.suspended()))
                                                for (var message : storedMessages)
                                                    if (message instanceof ReceiveEvent event)
                                                        event.receipt()
                                                                .complete(
                                                                        new merak.api.EventReceipt(
                                                                                event.event()
                                                                                        .eventId(),
                                                                                merak.api
                                                                                        .EventReceipt
                                                                                        .Status
                                                                                        .TERMINAL));
                                            durableReceipts.forEach(
                                                    reply -> reply.completeExceptionally(failure));
                                            for (var message : storedMessages)
                                                discardStoredMessage(message, failure);
                                            storedMessages.clear();
                                            durableEvolutionReplies.forEach(
                                                    reply -> reply.completeExceptionally(failure));
                                            durableEvolutionReplies.clear();
                                        }
                                        checkpointReplies.forEach(
                                                reply ->
                                                        reply.completeExceptionally(
                                                                new CancellationException(
                                                                        "Run owner stopped")));
                                        submission.nodes().closeTaskEvents();
                                        for (var attempt :
                                                new java.util.ArrayList<>(eventWaits.keySet()))
                                            cancelEventWait(
                                                    attempt,
                                                    merak.api.WaitSnapshot.Phase.CANCELLED);
                                        compilation.close();
                                        work.close();
                                        submission.resources().close();
                                        return this;
                                    })
                            .build();
            if (submission.durability() == null) return ordinaryReceive;
            return new Receive<>() {
                @Override
                public Behavior<JobCommand> receiveMessage(JobCommand message) throws Exception {
                    try {
                        receiveDurable(message);
                    } catch (RuntimeException failure) {
                        storageFailure(failure);
                    }
                    return JobActor.this;
                }

                @Override
                public Behavior<JobCommand> receiveSignal(akka.actor.typed.Signal signal)
                        throws Exception {
                    return ordinaryReceive.receiveSignal(signal);
                }
            };
        }

        private void publish(ExecutionCoordinator.Terminal terminal) {
            if (terminal()) return;
            if (submission.durability() != null && coordinator == null) {
                storageFailure(
                        new merak.api.DurabilityException(
                                submission.id(), merak.api.DurabilityException.Reason.PREFLIGHT));
                return;
            }
            checkpointReplies.forEach(
                    reply ->
                            reply.completeExceptionally(
                                    new CancellationException(
                                            "Run ended before checkpoint export")));
            submission.resources().seal();
            for (var id : List.copyOf(stoppingPreparations.keySet())) discardStopping(id);
            for (var id : List.copyOf(recoveredStopping.keySet()))
                clearRecoveredStopping(id, new CancellationException("Run completed"));
            stopRecords.forEach(
                    (attempt, record) -> historicalEffects.put(attempt, effect(attempt, record)));
            stopRecords.clear();
            evolutionHolds.clear();
            abortScopes(scopes.keySet().stream().filter(path -> !path.equals("/")).toList());
            childControls.values().forEach(this::cancelControl);
            childControls.clear();
            activations.clear();
            dispatchLeases.values().forEach(DispatchGate.Lease::revoke);
            dispatchLeases.clear();
            pendingCompletions.clear();
            for (var attempt : new java.util.ArrayList<>(eventWaits.keySet()))
                cancelEventWait(
                        attempt,
                        terminal.status() == MerakJobResult.Status.TIMED_OUT
                                ? merak.api.WaitSnapshot.Phase.TIMED_OUT
                                : merak.api.WaitSnapshot.Phase.CANCELLED);
            timers.cancelAll();
            retryWaits.clear();
            attemptDeadlines.clear();
            continuationDeadlines.clear();
            retryBudgets.clear();
            compilation.close();
            work.close();
            submission.nodes().closeTaskEvents();
            submission
                    .nodes()
                    .publishTerminalDiagnostics(
                            RunState.valueOf(terminal.status().name()),
                            submission.identities().get().revision());
            if (!transition(RunState.valueOf(terminal.status().name()))) return;
            diagnostics.event(
                    "-", terminal.status().name(), System.nanoTime() - submission.started());
            String name = submission.job().name();
            var result =
                    MerakJobResult.completed(
                            submission.id(),
                            name == null ? "unnamed" : name,
                            terminal.status(),
                            terminal.outputs(),
                            terminal.result(),
                            terminal.cause(),
                            merak.util.TimeUtil.elapsedSince(submission.started()),
                            submission.job().timeout());
            if (submission.durability() == null)
                guardian.tell(new Finished(submission.id(), result));
            else pendingTerminal = result;
        }
    }

    private interface NodeCommand {}

    private record Execute(
            Map<String, Values> inputs,
            Values inherited,
            Map<String, Values> inputResults,
            Map<String, merak.api.InputOutcome> inputOutcomes,
            java.util.Optional<String> joinWinner)
            implements NodeCommand {}

    private static final class NodeActor extends AbstractBehavior<NodeCommand> {
        private final boolean durable;
        private final boolean recovering;
        private final Submit submission;
        private final ActorAgentGraph.Node node;
        private final merak.api.AttemptIdentity attempt;
        private final AttemptDeadline attemptDeadline;
        private final DispatchGate.Lease dispatchLease;
        private final CancellationScope cancellationActions;
        private final WorkScope scope;
        private final ActorRef<JobCommand> parent;
        private final merak.MerakConfigurator configuration;
        private final AtomicBoolean cancelled = new AtomicBoolean();
        private final java.util.concurrent.atomic.AtomicInteger nodeActors;
        private final merak.metrics.Metrics metrics;
        private final DiagnosticLog diagnostics;
        private final merak.ExtensionRegistry extensions;
        private final TaskEventChannel taskEvents;
        private Future<?> work;
        private Pipeline pipeline;

        private NodeActor(
                ActorContext<NodeCommand> context,
                Submit submission,
                ActorAgentGraph.Node node,
                merak.api.AttemptIdentity attempt,
                AttemptDeadline attemptDeadline,
                DispatchGate.Lease dispatchLease,
                WorkScope scope,
                ActorRef<JobCommand> parent,
                merak.MerakConfigurator configuration,
                java.util.concurrent.atomic.AtomicInteger nodeActors,
                merak.metrics.Metrics metrics,
                DiagnosticLog diagnostics,
                merak.ExtensionRegistry extensions,
                boolean durable,
                boolean recovering) {
            super(context);
            this.durable = durable;
            this.recovering = recovering;
            this.submission = submission;
            this.node = node;
            this.attempt = attempt;
            this.attemptDeadline = attemptDeadline;
            this.dispatchLease = dispatchLease;
            this.cancellationActions = scope.newCancellationScope(attempt);
            this.scope = scope;
            this.parent = parent;
            this.configuration = configuration;
            this.nodeActors = nodeActors;
            this.metrics = metrics;
            this.diagnostics = diagnostics;
            this.extensions = extensions;
            taskEvents =
                    submission
                            .nodes()
                            .eventChannel(
                                    delivery -> parent.tell(new TaskMetadata(attempt, delivery)),
                                    scope.cancellationDispatcher(),
                                    attempt,
                                    request -> parent.tell(new StateRequest(request)),
                                    request -> parent.tell(new EvolutionAccessRequest(request)));
            nodeActors.incrementAndGet();
        }

        @Override
        public Receive<NodeCommand> createReceive() {
            return newReceiveBuilder()
                    .onMessage(
                            Execute.class,
                            message -> {
                                if (work == null) {
                                    long queuedAt = System.nanoTime();
                                    pipeline = new Pipeline(message, queuedAt);
                                    try {
                                        work = scope.submit(pipeline::start);
                                    } catch (RuntimeException | Error e) {
                                        if (e
                                                instanceof
                                                java.util.concurrent.RejectedExecutionException)
                                            metrics.onRejected();
                                        parent.tell(
                                                new NodeCompleted(
                                                        UUID.randomUUID(),
                                                        attempt,
                                                        Values.empty(),
                                                        Values.empty(),
                                                        e));
                                    }
                                }
                                return this;
                            })
                    .onSignal(
                            PostStop.class,
                            signal -> {
                                taskEvents.close();
                                nodeActors.decrementAndGet();
                                cancelled.set(true);
                                if (pipeline != null) pipeline.cancel();
                                cancellationActions.cancel();
                                if (work != null) {
                                    work.cancel(true);
                                }
                                var state = dispatchLease.state();
                                dispatchLease
                                        .stopProof()
                                        .actorStopped(
                                                state == DispatchGate.State.ISSUED
                                                        || state == DispatchGate.State.REVOKED);
                                return this;
                            })
                    .build();
        }

        private final class Pipeline {
            private static final class Preparation {
                private final java.util.concurrent.atomic.AtomicInteger phase =
                        new java.util.concurrent.atomic.AtomicInteger();
                private final AsyncOperations.Lease operation;

                Preparation(AsyncOperations.Lease operation) {
                    this.operation = operation;
                }

                boolean start() {
                    return phase.compareAndSet(0, 1);
                }

                boolean abort() {
                    if (!phase.compareAndSet(0, 2)) return false;
                    operation.complete(null);
                    return true;
                }
            }

            private final Execute activation;
            private final long queuedAt;
            private final AtomicBoolean finished = new AtomicBoolean();
            private volatile AsyncContinuations.Ticket ticket;
            private volatile AsyncCompletion bridge;
            private volatile AsyncOperations.Lease operation;
            private volatile Preparation preparation;
            private merak.api.AsyncTaskContext preparedContext;
            private MerakTaskContext context;
            private Task activeTask;
            private RuntimeTaskSequence sequence;
            private boolean sequenceOpened;
            private java.util.Iterator<Task> sequenceTasks = java.util.Collections.emptyIterator();
            private int next;
            private long started;
            private boolean retryEligible;

            Pipeline(Execute activation, long queuedAt) {
                this.activation = activation;
                this.queuedAt = queuedAt;
            }

            void start() {
                if (!dispatchLease.claim()) return;
                dispatchLease.stopProof().enter();
                try {
                    startClaimed();
                } finally {
                    dispatchLease.stopProof().leave();
                }
            }

            private void startClaimed() {
                started = System.nanoTime();
                metrics.onNodeStart(started - queuedAt);
                var failure =
                        recovering
                                ? attemptDeadline.resumeStart(started)
                                : attemptDeadline.start(started);
                if (failure != null) {
                    finish(failure);
                    return;
                }
                parent.tell(new NodeStarted(attempt));
                diagnostics.event(node.id(), "started", started - queuedAt);
                try (var diagnosticScope = DiagnosticScope.enter(submission.id(), node.id());
                        var extensionScope = ExtensionScope.enter(extensions)) {
                    var stop = cancelled;
                    var actions = cancellationActions;
                    var deadline = attemptDeadline;
                    context =
                            new MerakTaskContext(
                                    attempt,
                                    submission.job().parameters(),
                                    activation.inputs(),
                                    () ->
                                            stop.get()
                                                    || actions.isCancelled()
                                                    || deadline.expire(System.nanoTime()) != null,
                                    actions::register);
                    context.initializeJobMetadata(
                            submission.job().name(), configuration, submission.job().getExtData());
                    context.initializeInheritedResult(activation.inherited());
                    context.initializeControls(
                            node.controls(), activation.inputOutcomes(), activation.joinWinner());
                    context.initializeFanOuts(node.fanOuts().keySet());
                    context.initializeGraphEvolution(
                            node.evolutionPolicy()
                                    .map(merak.graph.GraphEvolutionPolicy::modes)
                                    .orElse(java.util.Set.of()));
                    context.initializeLoops(node.loops().keySet());
                    context.initializeEvents(taskEvents);
                    context.initializeBoundInputs(
                            BindingResolver.inputs(
                                    node.bindings(),
                                    submission.job().parameters(),
                                    activation.inputs(),
                                    activation.inputResults()));
                    pump();
                } catch (Throwable cause) {
                    completePipeline(cause);
                } finally {
                    var current = ticket;
                    if (current != null) current.yield();
                }
            }

            void cancel() {
                var pending = preparation;
                boolean notStarted = pending != null && pending.abort();
                var external = operation;
                if (external != null && !notStarted) external.requestCancellation();
                var current = bridge;
                if (current != null) current.detach();
                var registered = ticket;
                if (registered != null) registered.cancel();
            }

            private boolean cancelled() {
                return cancelled.get()
                        || cancellationActions.isCancelled()
                        || attemptDeadline.expire(System.nanoTime()) != null;
            }

            private void resume() {
                dispatchLease.stopProof().enter();
                try {
                    resumeActive();
                } finally {
                    dispatchLease.stopProof().leave();
                }
            }

            private void resumeActive() {
                if (finished.get()) return;
                try (var diagnosticScope = DiagnosticScope.enter(submission.id(), node.id());
                        var extensionScope = ExtensionScope.enter(extensions)) {
                    var deadline = ticket.deadline();
                    if (deadline != null) {
                        if (deadline.expired())
                            attemptDeadline.continuationExpired(System.nanoTime());
                        parent.tell(new ContinuationStarted(attempt, deadline));
                    }
                    var current = bridge;
                    bridge = null;
                    var external = operation;
                    var preparing = preparation;
                    var signal = current == null ? null : current.take();
                    parent.tell(new NodeWaiting(attempt, false));
                    Throwable failure = signal == null ? null : unwrap(signal.failure());
                    merak.api.TaskOutcome outcome = signal == null ? null : signal.outcome();
                    if (cancelled()) {
                        if (external != null) external.requestCancellation();
                        var cancellation = new InterruptedException("Async attempt cancelled");
                        if (failure != null) cancellation.addSuppressed(failure);
                        failure = cancellation;
                    } else if (failure == null && outcome == null) {
                        retryEligible = false;
                        failure =
                                new NullPointerException("Async task completed without an outcome");
                    }
                    if (preparing != null) {
                        if (failure == null)
                            try {
                                var data = JsonConfiguration.freeze(outcome.output());
                                ExpansionValues.bytes(data.asMap(), configuration.maxEventBytes());
                                var request = preparedContext;
                                if (!preparing.start())
                                    throw new InterruptedException(
                                            "Prepared attempt cancelled before SDK invocation");
                                preparation = null;
                                preparedContext = null;
                                if (finished.get())
                                    throw new InterruptedException(
                                            "Prepared attempt already ended");
                                context.checkCancelled();
                                var stage =
                                        ((merak.api.PreparedAsyncTask) activeTask)
                                                .executePrepared(request, data);
                                if (stage == null) {
                                    retryEligible = false;
                                    throw new NullPointerException(
                                            "Prepared SDK task returned a null stage");
                                }
                                awaitAsync(stage, external, false);
                                return;
                            } catch (Throwable startFailure) {
                                if (unwrap(startFailure)
                                                instanceof
                                                merak.api.UncertainAsyncOperationException
                                        && preparation == null) external.requestCancellation();
                                else external.complete(null);
                                failure = startFailure;
                            }
                        preparing.abort();
                        preparation = null;
                        preparedContext = null;
                    }
                    operation = null;
                    failure = finishTask(outcome, failure);
                    if (failure != null) completePipeline(failure);
                    else pump();
                } catch (Throwable cause) {
                    completePipeline(cause);
                }
            }

            private void pump() throws Throwable {
                while (sequence != null || next < node.pipeline().size()) {
                    context.checkCancelled();
                    retryEligible = true;
                    if (sequence != null && !sequenceTasks.hasNext()) {
                        closeSequence(null);
                        continue;
                    }
                    if (context.requestedFanOut().isPresent())
                        throw new merak.api.InvalidFanOutRequestException(
                                "Fan-out must be the final action of the node pipeline");
                    if (context.requestedLoop().isPresent())
                        throw new merak.api.InvalidLoopRequestException(
                                "Loop must be the final action of the node pipeline");
                    if (context.requestedGraphEvolution().isPresent())
                        throw new merak.api.GraphEvolutionException(
                                merak.api.GraphEvolutionException.Reason.INVALID_BOUNDARY);
                    if (context.requestedEventWait().isPresent())
                        throw new merak.api.InvalidWaitRequestException(
                                "Event wait must be the final action of the node pipeline");
                    boolean nested = sequence != null;
                    boolean write =
                            !nested
                                    && node.pipeline().get(next)
                                            instanceof merak.graph.TaskBinding binding
                                    && binding.descriptor()
                                            .filter(
                                                    descriptor ->
                                                            descriptor.effect()
                                                                    == merak.graph.TaskDescriptor
                                                                            .Effect.WRITE)
                                            .isPresent();
                    if (write) dispatchLease.stopProof().writeEntered();
                    Task task = nested ? sequenceTasks.next() : node.pipeline().get(next++).get();
                    if (task == null) {
                        retryEligible = false;
                        throw new NullTaskFactoryResult();
                    }
                    if (!nested
                            && node.executionPolicy().retry().enabled()
                            && !FactoryInstances.claim(task)) throw new TaskInstanceException();
                    if (task instanceof merak.core.task.Task legacy)
                        task = TaskGraphCompiler.strategySequence(legacy, context);
                    if (task instanceof RuntimeTaskSequence expanded) {
                        if (sequence != null)
                            throw new IllegalStateException(
                                    "Nested compatibility sequences are not supported");
                        boolean execute = expanded.preExecute(context);
                        sequence = expanded;
                        sequenceOpened = execute;
                        if (execute) sequenceTasks = expanded.open(context).iterator();
                        continue;
                    }
                    boolean execute = task.preExecute(context);
                    activeTask = task;
                    if (execute && task instanceof merak.api.AsyncTask asynchronous) {
                        try {
                            if (ticket == null)
                                ticket =
                                        scope.continuation(
                                                this::resume,
                                                this::abandon,
                                                this::continuationQueued);
                            context.checkCancelled();
                            var external = scope.openOperation(asynchronous.operationCategory());
                            operation = external;
                            dispatchLease.stopProof().external(external, write, next - 1);
                            var stop = cancelled;
                            var actions = cancellationActions;
                            var deadline = attemptDeadline;
                            var request =
                                    new merak.api.AsyncTaskContext(
                                            attempt,
                                            context.parameters(),
                                            context.boundInputs(),
                                            context.inputs(),
                                            context.output(),
                                            context.result(),
                                            context.inheritedResult(),
                                            () ->
                                                    stop.get()
                                                            || actions.isCancelled()
                                                            || deadline.expire(System.nanoTime())
                                                                    != null,
                                            actions::register,
                                            external::acknowledgeCancellation,
                                            context.allowedBranches(),
                                            context.inputOutcomes(),
                                            context.joinWinner(),
                                            context.allowedFanOuts(),
                                            context.allowedLoops(),
                                            taskEvents);
                            java.util.concurrent.CompletionStage<merak.api.TaskOutcome> stage;
                            try {
                                context.checkCancelled();
                                if (asynchronous instanceof merak.api.PreparedAsyncTask prepared) {
                                    preparation = new Preparation(external);
                                    preparedContext = request;
                                    var ready = prepared.prepareAsync(request);
                                    if (ready == null)
                                        throw new NullPointerException(
                                                "Prepared task returned a null preparation stage");
                                    int maxPreparedBytes = configuration.maxEventBytes();
                                    stage =
                                            ready.thenApply(
                                                    data -> {
                                                        var frozen = JsonConfiguration.freeze(data);
                                                        ExpansionValues.bytes(
                                                                frozen.asMap(), maxPreparedBytes);
                                                        return new merak.api.TaskOutcome(
                                                                frozen, Values.empty());
                                                    });
                                } else stage = asynchronous.executeAsync(request);
                                if (stage == null) {
                                    retryEligible = false;
                                    throw new NullPointerException(
                                            "Async task returned a null stage");
                                }
                            } catch (Throwable startFailure) {
                                if (preparation != null) {
                                    preparation.abort();
                                    preparation = null;
                                    preparedContext = null;
                                } else if (unwrap(startFailure)
                                        instanceof merak.api.UncertainAsyncOperationException)
                                    external.requestCancellation();
                                else external.complete(null);
                                operation = null;
                                throw startFailure;
                            }
                            awaitAsync(stage, external, preparation != null);
                            return;
                        } catch (Throwable cause) {
                            Throwable failure = finishTask(null, cause);
                            if (failure != null) throw failure;
                        }
                    } else {
                        Throwable failure = null;
                        try {
                            if (execute) task.execute(context);
                        } catch (Throwable cause) {
                            failure = cause;
                        }
                        failure = finishTask(null, failure);
                        if (failure != null) throw failure;
                    }
                }
                retryEligible = false;
                completePipeline(null);
            }

            private void awaitAsync(
                    java.util.concurrent.CompletionStage<merak.api.TaskOutcome> stage,
                    AsyncOperations.Lease external,
                    boolean preparing) {
                var completion = new AsyncCompletion(ticket, external, preparing);
                bridge = completion;
                try {
                    stage.whenComplete(completion::accept);
                } catch (Throwable registration) {
                    completion.registrationFailed(registration);
                }
                if (cancelled()) {
                    var pending = preparation;
                    if (pending == null || !pending.abort()) external.requestCancellation();
                    completion.detach();
                    ticket.cancel();
                } else parent.tell(new NodeWaiting(attempt, true));
            }

            private ContinuationDeadline continuationQueued(long now) {
                if (node.executionPolicy().queueTimeout().isZero()) return null;
                var deadline = new ContinuationDeadline(now, node.executionPolicy().queueTimeout());
                parent.tell(new ContinuationQueued(attempt, deadline));
                return deadline;
            }

            private Throwable finishTask(merak.api.TaskOutcome outcome, Throwable failure) {
                Task task = activeTask;
                activeTask = null;
                if (task == null) return failure;
                try {
                    if (failure == null && outcome != null) {
                        context.publishAdaptedValues(
                                context.output().mergedWith(outcome.output()),
                                context.result().mergedWith(outcome.result()));
                        outcome.selectedBranches().ifPresent(context::selectBranches);
                        outcome.fanOut().ifPresent(context::requestFanOut);
                        outcome.loop().ifPresent(context::requestLoop);
                        outcome.waitForEvent().ifPresent(context::requestEventWait);
                        outcome.evolution().ifPresent(context::requestGraphEvolution);
                    }
                } catch (Throwable cause) {
                    failure = cause;
                }
                try {
                    task.postExecute(context);
                } catch (Throwable post) {
                    cleanupFailure(merak.api.CleanupDiagnostic.Phase.POST, post);
                    if (failure == null) failure = post;
                    else if (failure != post) failure.addSuppressed(post);
                }
                if (task instanceof RuntimeTaskLifecycle lifecycle)
                    try {
                        lifecycle.afterTask(context, failure == null);
                    } catch (Throwable after) {
                        if (failure == null) failure = after;
                        else if (failure != after) failure.addSuppressed(after);
                    }
                return failure;
            }

            private void closeSequence(Throwable failure) throws Throwable {
                var current = sequence;
                boolean opened = sequenceOpened;
                sequence = null;
                sequenceOpened = false;
                sequenceTasks = java.util.Collections.emptyIterator();
                if (current == null) return;
                Throwable outcome = failure;
                try {
                    if (opened) current.close(context, outcome == null);
                } catch (Throwable closing) {
                    if (outcome == null) outcome = closing;
                    else if (outcome != closing) outcome.addSuppressed(closing);
                }
                try {
                    current.postExecute(context);
                } catch (Throwable post) {
                    cleanupFailure(merak.api.CleanupDiagnostic.Phase.POST, post);
                    if (outcome == null) outcome = post;
                    else if (outcome != post) outcome.addSuppressed(post);
                }
                if (failure == null && outcome != null) throw outcome;
            }

            private void completePipeline(Throwable failure) {
                try {
                    closeSequence(failure);
                } catch (Throwable closing) {
                    failure = closing;
                }
                finish(failure);
            }

            private void abandon(Throwable failure) {
                cleanupFailure(merak.api.CleanupDiagnostic.Phase.ABANDONED, failure);
                retryEligible = false;
                finish(failure);
            }

            private void cleanupFailure(
                    merak.api.CleanupDiagnostic.Phase phase, Throwable failure) {
                try {
                    submission
                            .nodes()
                            .cleanupFailure(
                                    attempt,
                                    phase,
                                    failure,
                                    submission.snapshot().get().state().terminal());
                } catch (Throwable unavailable) {
                    metrics.onDiagnosticDrop();
                }
            }

            private void finish(Throwable failure) {
                if (!finished.compareAndSet(false, true)) return;
                var preparing = preparation;
                if (preparing != null) preparing.abort();
                preparation = null;
                preparedContext = null;
                var current = bridge;
                bridge = null;
                if (current != null) current.detach();
                Values output = Values.empty(), result = Values.empty();
                if (failure == null)
                    try {
                        output =
                                context.requestedFanOut().isPresent()
                                                || context.requestedLoop().isPresent()
                                                || context.requestedEventWait().isPresent()
                                                || context.requestedGraphEvolution().isPresent()
                                        ? context.output()
                                        : BindingResolver.output(
                                                node.bindings(),
                                                submission.job().parameters(),
                                                activation.inputs(),
                                                activation.inputResults(),
                                                context.output(),
                                                context.result());
                        result = context.result();
                        if (durable) {
                            output = ExpansionValues.freeze(output);
                            result = ExpansionValues.freeze(result);
                        }
                    } catch (Throwable invalid) {
                        retryEligible = false;
                        failure = invalid;
                    }
                var requested =
                        failure == null && context != null
                                ? context.requestedFanOut()
                                : java.util.Optional.<merak.api.FanOutRequest>empty();
                var loop =
                        failure == null && context != null
                                ? context.requestedLoop()
                                : java.util.Optional.<merak.api.LoopRequest>empty();
                var waitForEvent =
                        failure == null && context != null
                                ? context.requestedEventWait()
                                : java.util.Optional.<merak.api.WaitRequest>empty();
                var evolution =
                        failure == null && context != null
                                ? context.requestedGraphEvolution()
                                : java.util.Optional.<merak.api.GraphEvolutionRequest>empty();
                boolean dynamic =
                        requested.isPresent()
                                || loop.isPresent()
                                || waitForEvent.isPresent()
                                || evolution.isPresent();
                var timeout =
                        dynamic
                                ? attemptDeadline.expire(System.nanoTime())
                                : attemptDeadline.finish(System.nanoTime());
                if (timeout != null) {
                    var expired = new merak.api.AttemptTimeoutException(attempt, timeout.phase());
                    if (failure != null) expired.addSuppressed(failure);
                    failure = expired;
                }
                if (failure == null) cancellationActions.finish();
                else {
                    output = Values.empty();
                    result = Values.empty();
                    cancellationActions.cancel();
                }
                var registered = ticket;
                if (registered != null) registered.close();
                long elapsed = System.nanoTime() - started;
                if (failure != null || !dynamic) metrics.onNodeFinish(elapsed, failure == null);
                diagnostics.event(
                        node.id(),
                        failure == null
                                ? dynamic ? "child-control-requested" : "completed"
                                : "failed",
                        elapsed);
                dispatchLease.finish();
                parent.tell(
                        new NodeCompleted(
                                UUID.randomUUID(),
                                attempt,
                                output,
                                result,
                                failure,
                                timeout != null || retryEligible,
                                context == null
                                        ? java.util.Optional.empty()
                                        : context.selectedBranches(),
                                failure == null ? requested : java.util.Optional.empty(),
                                failure == null ? loop : java.util.Optional.empty(),
                                failure == null ? waitForEvent : java.util.Optional.empty(),
                                failure == null ? evolution : java.util.Optional.empty()));
            }
        }

        private static Throwable unwrap(Throwable failure) {
            var seen =
                    java.util.Collections.newSetFromMap(
                            new java.util.IdentityHashMap<Throwable, Boolean>());
            while ((failure instanceof java.util.concurrent.CompletionException
                            || failure instanceof java.util.concurrent.ExecutionException)
                    && seen.add(failure)
                    && failure.getCause() != null) failure = failure.getCause();
            return failure;
        }
    }
}

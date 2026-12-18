package merak.internal;

import merak.runtime.spi.CellRef;
import merak.runtime.spi.CellContext;
import merak.runtime.spi.ScheduledSignal;
import merak.api.Task;
import merak.api.MerakTaskContext;
import merak.api.Values;
import merak.graph.ActorAgentGraph;

import java.time.Duration;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;

import merak.internal.ExecutionProtocol.EvolutionAccessRequest;
import merak.internal.ExecutionProtocol.Execute;
import merak.internal.ExecutionProtocol.JobCommand;
import merak.internal.ExecutionProtocol.NodeCommand;
import merak.internal.ExecutionProtocol.NodeCompleted;
import merak.internal.ExecutionProtocol.StateRequest;
import merak.internal.ExecutionProtocol.Submit;
import merak.internal.ExecutionProtocol.TaskInstanceException;
import merak.internal.ExecutionProtocol.TaskMetadata;

/** 节点尝试的任务生命周期、工作卸载、异步续接及停止结算；不拥有流程拓扑。 */
final class AttemptController extends CellController<NodeCommand> {
    private final boolean durable;
    private final boolean recovering;
    private final Submit submission;
    private final ActorAgentGraph.Node node;
    private final merak.api.AttemptIdentity attempt;
    private final AttemptDeadline attemptDeadline;
    private final DispatchGate.Lease dispatchLease;
    private final CancellationScope cancellationActions;
    private final WorkScope scope;
    private final CellRef<JobCommand> parent;
    private final AttemptNotifications notifications;
    private final merak.MerakConfigurator configuration;
    private final AtomicBoolean cancelled = new AtomicBoolean();
    private final java.util.concurrent.atomic.AtomicInteger nodeCells;
    private final merak.metrics.Metrics metrics;
    private final DiagnosticLog diagnostics;
    private final TaskEventChannel taskEvents;
    private Future<?> work;
    private Pipeline pipeline;
    private ScheduledSignal dispatchRetry;
    private boolean deferredForContinuation;

    AttemptController(
            CellContext<NodeCommand> context,
            Submit submission,
            ActorAgentGraph.Node node,
            merak.api.AttemptIdentity attempt,
            AttemptDeadline attemptDeadline,
            DispatchGate.Lease dispatchLease,
            WorkScope scope,
            CellRef<JobCommand> parent,
            AttemptNotifications notifications,
            merak.MerakConfigurator configuration,
            java.util.concurrent.atomic.AtomicInteger nodeCells,
            merak.metrics.Metrics metrics,
            DiagnosticLog diagnostics,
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
        this.scope = scope.executionProfile(node.executionPolicy().executionProfile());
        this.cancellationActions = this.scope.newCancellationScope(attempt);
        this.parent = parent;
        this.notifications = notifications;
        this.configuration = configuration;
        this.nodeCells = nodeCells;
        this.metrics = metrics;
        this.diagnostics = diagnostics;
        taskEvents =
                submission
                        .nodes()
                        .eventChannel(
                                parent.map(delivery -> new TaskMetadata(attempt, delivery)),
                                scope.cancellationDispatcher(),
                                attempt,
                                parent.map(StateRequest::new),
                                parent.map(EvolutionAccessRequest::new));
        nodeCells.incrementAndGet();
    }

    @Override
    public MessageReceiver<NodeCommand> createReceiver() {
        return messageBuilder()
                .onMessage(
                        Execute.class,
                        message -> {
                            if (dispatchRetry != null) {
                                dispatchRetry.cancel();
                                dispatchRetry = null;
                            }
                            if (work == null) {
                                if (pipeline == null) {
                                    pipeline = new Pipeline(message, System.nanoTime());
                                }
                                boolean handoff = scope.awaitingWorkerHandoff();
                                long pressureGeneration = scope.continuationPressureGeneration();
                                try {
                                    work = scope.submit(pipeline::start);
                                } catch (RuntimeException | Error e) {
                                    boolean continuation = deferredForContinuation
                                            || (e instanceof java.util.concurrent.RejectedExecutionException
                                                    && scope.hadContinuationPressureSince(pressureGeneration));
                                    if (e instanceof java.util.concurrent.RejectedExecutionException
                                            && !scope.dispatcherStopped()
                                            && !scope.isCancelled()
                                            && !cancelled.get()
                                            && (handoff || continuation || scope.awaitingWorkerHandoff())) {
                                        // Recheck the queue head on each retry. Only continuation
                                        // pressure persists after the competing task has drained.
                                        deferredForContinuation = continuation;
                                        dispatchRetry =
                                                context()
                                                        .scheduleOnce(
                                                                java.time.Duration.ofMillis(5),
                                                                message);
                                        return;
                                    }
                                    if (e
                                            instanceof
                                            java.util.concurrent.RejectedExecutionException)
                                        metrics.onRejected();
                                    notifications.completed(
                                            new NodeCompleted(
                                                    UUID.randomUUID(),
                                                    attempt,
                                                    Values.empty(),
                                                    Values.empty(),
                                                    e));
                                }
                            }
                            return;
                        })
                .onStop(
                        () -> {
                            if (dispatchRetry != null) {
                                dispatchRetry.cancel();
                                dispatchRetry = null;
                            }
                            taskEvents.close();
                            notifications.close();
                            nodeCells.decrementAndGet();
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
                            return;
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
        private volatile AttemptNotifications.Progress progress;
        private merak.api.AsyncTaskContext preparedContext;
        private MerakTaskContext context;
        private Task activeTask;
        private RuntimeTaskSequence sequence;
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
            notifications.started(attempt);
            diagnostics.event(node.id(), "started", started - queuedAt);
            try (var diagnosticScope = DiagnosticScope.enter(submission.id(), node.id())) {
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
            var currentProgress = progress;
            if (currentProgress != null) currentProgress.close();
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
            try (var diagnosticScope = DiagnosticScope.enter(submission.id(), node.id())) {
                var deadline = ticket.deadline();
                if (deadline != null) {
                    if (deadline.expired()) attemptDeadline.continuationExpired(System.nanoTime());
                }
                var current = bridge;
                bridge = null;
                var external = operation;
                var preparing = preparation;
                var signal = current == null ? null : current.take();
                var resumedProgress = progress;
                if (resumedProgress != null) resumedProgress.resumed(attempt, deadline);
                Throwable failure = signal == null ? null : unwrap(signal.failure());
                merak.api.TaskOutcome outcome = signal == null ? null : signal.outcome();
                if (cancelled()) {
                    if (external != null) external.requestCancellation();
                    var cancellation = new InterruptedException("Async attempt cancelled");
                    if (failure != null) cancellation.addSuppressed(failure);
                    failure = cancellation;
                } else if (failure == null && outcome == null) {
                    retryEligible = false;
                    failure = new NullPointerException("Async task completed without an outcome");
                }
                if (preparing != null) {
                    if (failure == null)
                        try {
                            var data = JsonConfiguration.freeze(outcome.output());
                            ExpansionValues.bytes(data.asMap(), configuration.maxEventBytes());
                            var request = preparedContext;
                            progress =
                                    notifications.progress(
                                            !node.executionPolicy().queueTimeout().isZero());
                            if (!preparing.start())
                                throw new InterruptedException(
                                        "Prepared attempt cancelled before SDK invocation");
                            preparation = null;
                            preparedContext = null;
                            if (finished.get())
                                throw new InterruptedException("Prepared attempt already ended");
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
                                            instanceof merak.api.UncertainAsyncOperationException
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
                                && binding.descriptor().effect()
                                        == merak.graph.TaskDescriptor.Effect.WRITE;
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
                        throw new IllegalStateException("Nested task sequences are not supported");
                    sequence = expanded;
                    sequenceTasks = expanded.open(context).iterator();
                    continue;
                }
                boolean execute = task.preExecute(context);
                activeTask = task;
                if (execute && task instanceof merak.api.AsyncTask asynchronous) {
                    try {
                        progress =
                                notifications.progress(
                                        !node.executionPolicy().queueTimeout().isZero());
                        if (ticket == null)
                            ticket =
                                    scope.continuation(
                                            this::resume, this::abandon, this::continuationQueued);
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
                                                            frozen,
                                                            Values.empty(),
                                                            java.util.Optional.empty(),
                                                            java.util.Optional.empty(),
                                                            java.util.Optional.empty(),
                                                            java.util.Optional.empty(),
                                                            java.util.Optional.empty());
                                                });
                            } else stage = asynchronous.executeAsync(request);
                            if (stage == null) {
                                retryEligible = false;
                                throw new NullPointerException("Async task returned a null stage");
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
            } else progress.waiting(attempt);
        }

        private ContinuationDeadline continuationQueued(long now) {
            if (node.executionPolicy().queueTimeout().isZero()) return null;
            var deadline = new ContinuationDeadline(now, node.executionPolicy().queueTimeout());
            progress.queued(attempt, deadline);
            return deadline;
        }

        private Throwable finishTask(merak.api.TaskOutcome outcome, Throwable failure) {
            Task task = activeTask;
            activeTask = null;
            if (task == null) return failure;
            try {
                if (failure == null && outcome != null) {
                    context.importExecutionValues(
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
            return TaskLifecycle.finish(
                    task,
                    context,
                    failure,
                    post -> cleanupFailure(merak.api.CleanupDiagnostic.Phase.POST, post));
        }

        private void closeSequence(Throwable failure) throws Throwable {
            var current = sequence;
            sequence = null;
            sequenceTasks = java.util.Collections.emptyIterator();
            if (current == null) return;
            Throwable outcome = failure;
            try {
                current.close(context, outcome == null);
            } catch (Throwable closing) {
                if (outcome == null) outcome = closing;
                else if (outcome != closing) outcome.addSuppressed(closing);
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

        private void cleanupFailure(merak.api.CleanupDiagnostic.Phase phase, Throwable failure) {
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
            var currentProgress = progress;
            if (currentProgress != null) currentProgress.close();
            long elapsed = System.nanoTime() - started;
            if (failure != null || !dynamic) metrics.onNodeFinish(elapsed, failure == null);
            diagnostics.event(
                    node.id(),
                    failure == null ? dynamic ? "child-control-requested" : "completed" : "failed",
                    elapsed);
            dispatchLease.finish();
            scope.noteWorkerCompletion();
            notifications.completed(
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

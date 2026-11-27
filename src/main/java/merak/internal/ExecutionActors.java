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
import merak.graph.ActorAgentGraph;

import java.time.Duration;
import java.util.HashMap;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.LinkedHashMap;
import java.util.Map;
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
    private ExecutionActors() { }

    public interface Command { }
    public record Submit(UUID id, MerakJob job, long started) implements Command { }
    public record Cancel(UUID id) implements Command { }
    public record Shutdown(CompletableFuture<Void> acknowledgement) implements Command { }
    private record Finished(UUID id, MerakJobResult result) implements Command { }
    private record Stopped(UUID id) implements Command { }
    private record Running(Submit submission, ActorRef<JobCommand> actor, WorkScope work) { }

    public static Behavior<Command> guardian(ThreadPoolExecutor workers, BiConsumer<UUID, MerakJobResult> completion) {
        return Behaviors.setup(context -> new Guardian(context, workers, completion));
    }

    private static final class Guardian extends AbstractBehavior<Command> {
        private final ThreadPoolExecutor workers;
        private final BiConsumer<UUID, MerakJobResult> completion;
        private final Map<UUID, Running> jobs = new HashMap<>();

        private Guardian(ActorContext<Command> context, ThreadPoolExecutor workers,
                         BiConsumer<UUID, MerakJobResult> completion) {
            super(context);
            this.workers = workers;
            this.completion = completion;
        }

        @Override public Receive<Command> createReceive() {
            return newReceiveBuilder()
                    .onMessage(Submit.class, this::submit)
                    .onMessage(Cancel.class, message -> {
                        Running running = jobs.get(message.id());
                        if (running != null) running.actor().tell(CancelJob.INSTANCE);
                        return this;
                    })
                    .onMessage(Finished.class, message -> {
                        Running running = jobs.remove(message.id());
                        if (running != null) {
                            running.work().close();
                            getContext().stop(running.actor());
                            completion.accept(message.id(), message.result());
                        }
                        return this;
                    })
                    .onMessage(Stopped.class, message -> {
                        Running running = jobs.remove(message.id());
                        if (running != null) {
                            running.work().close();
                            completion.accept(message.id(), terminal(running.submission(),
                                    MerakJobResult.Status.FAILED, new IllegalStateException("Job actor terminated")));
                        }
                        return this;
                    })
                    .onMessage(Shutdown.class, message -> {
                        jobs.forEach((id, running) -> {
                            running.work().close();
                            getContext().stop(running.actor());
                            completion.accept(id, terminal(running.submission(), MerakJobResult.Status.CANCELLED,
                                    new CancellationException("Engine closed")));
                        });
                        jobs.clear();
                        message.acknowledgement().complete(null);
                        return this;
                    }).build();
        }

        private Behavior<Command> submit(Submit submission) {
            WorkScope work = new WorkScope(workers);
            ActorRef<Command> guardian = getContext().getSelf();
            try {
                ActorRef<JobCommand> actor = getContext().spawn(
                        Behaviors.withTimers(timers -> Behaviors.setup(context -> {
                            JobActor job = new JobActor(context, timers, submission, work, guardian);
                            job.start();
                            return job;
                        })), "job-" + submission.id());
                jobs.put(submission.id(), new Running(submission, actor, work));
                getContext().watchWith(actor, new Stopped(submission.id()));
            } catch (RuntimeException e) {
                work.close();
                completion.accept(submission.id(), terminal(submission, MerakJobResult.Status.FAILED, e));
            }
            return this;
        }
    }

    private static MerakJobResult terminal(Submit submission, MerakJobResult.Status status, Throwable cause) {
        return MerakJobResult.completed(submission.id(), submission.job().name(), status, Map.of(), Values.empty(), cause,
                Duration.ofNanos(System.nanoTime() - submission.started()));
    }

    private interface JobCommand { }
    private enum CancelJob implements JobCommand { INSTANCE }
    private enum Deadline implements JobCommand { INSTANCE }
    private record NodeCompleted(String id, Values output, Values result, Throwable failure) implements JobCommand { }
    private record NodeStopped(String id) implements JobCommand { }

    private static final class JobActor extends AbstractBehavior<JobCommand> {
        private final Submit submission;
        private final WorkScope work;
        private final ActorRef<Command> guardian;
        private final TimerScheduler<JobCommand> timers;
        private final Map<String, ActorRef<NodeCommand>> nodes = new LinkedHashMap<>();
        private final Map<String, NodeCompleted> completed = new LinkedHashMap<>();
        private final Map<String, Integer> remaining = new HashMap<>();
        private final Map<String, List<String>> successors = new HashMap<>();
        private final ArrayDeque<String> ready = new ArrayDeque<>();
        private boolean finished;

        private JobActor(ActorContext<JobCommand> context, TimerScheduler<JobCommand> timers, Submit submission,
                         WorkScope work, ActorRef<Command> guardian) {
            super(context);
            this.timers = timers;
            this.submission = submission;
            this.work = work;
            this.guardian = guardian;
        }

        private void start() {
            Duration timeout = submission.job().timeout();
            if (!timeout.isZero()) {
                long remaining = timeout.toNanos() - (System.nanoTime() - submission.started());
                if (remaining <= 0) {
                    getContext().getSelf().tell(Deadline.INSTANCE);
                    return;
                }
                timers.startSingleTimer(Deadline.INSTANCE, Duration.ofNanos(remaining));
            }
            submission.job().graph().nodes().keySet().forEach(id -> successors.put(id, new ArrayList<>()));
            ActorRef<JobCommand> parent = getContext().getSelf();
            for (ActorAgentGraph.Node node : submission.job().graph().nodes().values()) {
                remaining.put(node.id(), node.dependencies().size());
                if (node.dependencies().isEmpty()) ready.add(node.id());
                node.dependencies().forEach(id -> successors.get(id).add(node.id()));
                ActorRef<NodeCommand> actor = getContext().spawn(
                        Behaviors.setup(context -> new NodeActor(context, submission, node, work, parent)),
                        "node-" + nodes.size());
                nodes.put(node.id(), actor);
                getContext().watchWith(actor, new NodeStopped(node.id()));
            }
            scheduleReady();
        }

        private void scheduleReady() {
            while (!ready.isEmpty()) {
                ActorAgentGraph.Node node = submission.job().graph().nodes().get(ready.remove());
                Map<String, Values> inputs = new LinkedHashMap<>();
                node.dependencies().forEach(id -> inputs.put(id, completed.get(id).output()));
                java.util.Set<String> ancestors = new java.util.HashSet<>();
                ArrayDeque<String> pending = new ArrayDeque<>(node.dependencies());
                while (!pending.isEmpty()) {
                    String id = pending.remove();
                    if (ancestors.add(id)) pending.addAll(submission.job().graph().nodes().get(id).dependencies());
                }
                Values inherited = Values.empty();
                for (String id : submission.job().graph().nodes().keySet()) {
                    if (ancestors.contains(id)) inherited = inherited.mergedWith(completed.get(id).result());
                }
                nodes.get(node.id()).tell(new Execute(inputs, inherited));
            }
        }

        @Override public Receive<JobCommand> createReceive() {
            return newReceiveBuilder()
                    .onMessage(NodeCompleted.class, message -> {
                        if (!finished && !completed.containsKey(message.id())) {
                            if (message.failure() != null) finish(MerakJobResult.Status.FAILED, message.failure());
                            else {
                                completed.put(message.id(), message);
                                for (String successor : successors.get(message.id())) {
                                    if (remaining.compute(successor, (id, count) -> count - 1) == 0) ready.add(successor);
                                }
                                if (completed.size() == nodes.size()) finish(MerakJobResult.Status.SUCCEEDED, null);
                                else scheduleReady();
                            }
                        }
                        return this;
                    })
                    .onMessage(NodeStopped.class, message -> {
                        if (!finished) finish(MerakJobResult.Status.FAILED,
                                new IllegalStateException("Node actor terminated: " + message.id()));
                        return this;
                    })
                    .onMessage(Deadline.class, message -> {
                        finish(MerakJobResult.Status.TIMED_OUT, new TimeoutException("Job deadline exceeded"));
                        return this;
                    })
                    .onMessage(CancelJob.class, message -> {
                        finish(MerakJobResult.Status.CANCELLED, new CancellationException("Job cancelled"));
                        return this;
                    })
                    .onSignal(PostStop.class, signal -> { work.close(); return this; })
                    .build();
        }

        private void finish(MerakJobResult.Status status, Throwable cause) {
            if (finished) return;
            finished = true;
            timers.cancelAll();
            work.close();
            Map<String, Values> outputs = new LinkedHashMap<>();
            Values result = Values.empty();
            // Merge in declared node order, independent of concurrent completion order.
            for (String id : submission.job().graph().nodes().keySet()) {
                NodeCompleted node = completed.get(id);
                if (node != null) {
                    outputs.put(id, node.output());
                    result = result.mergedWith(node.result());
                }
            }
            guardian.tell(new Finished(submission.id(), MerakJobResult.completed(submission.id(), submission.job().name(),
                    status, outputs, result, cause, Duration.ofNanos(System.nanoTime() - submission.started()))));
        }
    }

    private interface NodeCommand { }
    private record Execute(Map<String, Values> inputs, Values inherited) implements NodeCommand { }

    private static final class NodeActor extends AbstractBehavior<NodeCommand> {
        private final Submit submission;
        private final ActorAgentGraph.Node node;
        private final WorkScope scope;
        private final ActorRef<JobCommand> parent;
        private final AtomicBoolean cancelled = new AtomicBoolean();
        private Future<?> work;

        private NodeActor(ActorContext<NodeCommand> context, Submit submission, ActorAgentGraph.Node node,
                          WorkScope scope, ActorRef<JobCommand> parent) {
            super(context);
            this.submission = submission;
            this.node = node;
            this.scope = scope;
            this.parent = parent;
        }

        @Override public Receive<NodeCommand> createReceive() {
            return newReceiveBuilder().onMessage(Execute.class, message -> {
                if (work == null) {
                    try { work = scope.submit(() -> execute(message.inputs(), message.inherited())); }
                    catch (RuntimeException e) { parent.tell(new NodeCompleted(node.id(), Values.empty(), Values.empty(), e)); }
                }
                return this;
            }).onSignal(PostStop.class, signal -> {
                cancelled.set(true);
                if (work != null) {
                    work.cancel(true);
                }
                return this;
            }).build();
        }

        private void execute(Map<String, Values> inputs, Values inherited) {
            MerakTaskContext context = new MerakTaskContext(submission.id(), node.id(), submission.job().parameters(), inputs,
                    () -> cancelled.get() || scope.isCancelled());
            context.initializeInheritedResult(inherited);
            Throwable failure = null;
            try {
                for (java.util.function.Supplier<? extends Task> factory : node.pipeline()) {
                    context.checkCancelled();
                    Task task = java.util.Objects.requireNonNull(factory.get(), "Task factory returned null");
                    boolean execute = task.preExecute(context);
                    Throwable taskFailure = null;
                    try { if (execute) task.execute(context); }
                    catch (Throwable e) { taskFailure = e; throw e; }
                    finally {
                        try { task.postExecute(context); }
                        catch (Throwable e) {
                            if (taskFailure != null) { if (taskFailure != e) taskFailure.addSuppressed(e); }
                            else throw e;
                        }
                    }
                }
            } catch (Throwable e) { failure = e; }
            parent.tell(new NodeCompleted(node.id(), context.output(), context.result(), failure));
        }
    }
}

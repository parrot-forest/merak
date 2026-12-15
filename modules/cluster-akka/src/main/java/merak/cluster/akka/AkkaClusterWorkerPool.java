package merak.cluster.akka;

import akka.actor.typed.ActorRef;
import akka.actor.typed.ActorSystem;
import akka.actor.typed.Behavior;
import akka.actor.typed.javadsl.AskPattern;
import akka.actor.typed.javadsl.Behaviors;
import akka.actor.typed.receptionist.Receptionist;
import akka.actor.typed.receptionist.ServiceKey;
import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import merak.cluster.api.*;
import merak.graph.TaskDescriptor;
import merak.graph.TaskReference;

/**
 * Akka Typed {@code Cluster Receptionist} distributed JVM worker pool implementing
 * {@link RemoteTaskTransport} over Artery TCP + Jackson JSON (zero Java serialization).
 *
 * <p>Wave 2 hardening: supports durable {@link OperationLedger} (e.g. {@link JdbcOperationLedger}),
 * enforces {@code deadlineEpochMs} and atomic {@code tryBeginInProgress} for {@code Effect.WRITE},
 * records terminal failures, and fails closed to {@code UNKNOWN} on reconciliation whenever no
 * workers are discovered, unreachable workers exist in Receptionist, or any worker query fails.
 */
public final class AkkaClusterWorkerPool implements RemoteTaskTransport {

    @FunctionalInterface
    public interface TaskHandler {
        Map<String, Object> execute(RemoteTaskEnvelope envelope) throws Exception;
    }

    public interface WorkerCommand extends MerakClusterSerialization {}

    public static final class ExecuteTask implements WorkerCommand {
        public final RemoteTaskEnvelope envelope;
        public final ActorRef<TaskReply> replyTo;

        @JsonCreator
        public ExecuteTask(
                @JsonProperty("envelope") RemoteTaskEnvelope envelope,
                @JsonProperty("replyTo") ActorRef<TaskReply> replyTo) {
            this.envelope = envelope;
            this.replyTo = replyTo;
        }
    }

    public static final class ReconcileTask implements WorkerCommand {
        public final String operationKey;
        public final ActorRef<TaskReply> replyTo;

        @JsonCreator
        public ReconcileTask(
                @JsonProperty("operationKey") String operationKey,
                @JsonProperty("replyTo") ActorRef<TaskReply> replyTo) {
            this.operationKey = operationKey;
            this.replyTo = replyTo;
        }
    }

    public static final class TaskReply implements MerakClusterSerialization {
        public final RemoteTaskResult result;

        @JsonCreator
        public TaskReply(@JsonProperty("result") RemoteTaskResult result) {
            this.result = result;
        }
    }

    private record DiscoveryResult(
            List<ActorRef<WorkerCommand>> reachable, int totalIncludingUnreachable) {}

    private final ActorSystem<?> system;
    private final Duration askTimeout;
    private final AtomicInteger rr = new AtomicInteger(0);

    public AkkaClusterWorkerPool(ActorSystem<?> system, Duration askTimeout) {
        this.system = Objects.requireNonNull(system, "system");
        this.askTimeout = askTimeout == null ? Duration.ofSeconds(15) : askTimeout;
    }

    public static ServiceKey<WorkerCommand> serviceKey(String workerPool) {
        return ServiceKey.create(WorkerCommand.class, "merak.worker." + workerPool);
    }

    /** Creates an Akka Worker Actor behavior backed by an in-memory atomic {@link OperationLedger}. */
    public static Behavior<WorkerCommand> workerBehavior(
            String workerId, String workerPool, Map<TaskReference, TaskHandler> handlers) {
        return workerBehavior(workerId, workerPool, handlers, null);
    }

    /** Creates an Akka Worker Actor behavior backed by an explicit (durable or in-memory) {@link OperationLedger}. */
    public static Behavior<WorkerCommand> workerBehavior(
            String workerId,
            String workerPool,
            Map<TaskReference, TaskHandler> handlers,
            OperationLedger externalLedger) {
        Map<TaskReference, TaskHandler> safeHandlers = Map.copyOf(handlers);
        OperationLedger ledger = externalLedger != null ? externalLedger : OperationLedger.inMemory();
        return Behaviors.setup(
                ctx -> {
                    ctx.getSystem()
                            .receptionist()
                            .tell(Receptionist.register(serviceKey(workerPool), ctx.getSelf()));
                    return Behaviors.receive(WorkerCommand.class)
                            .onMessage(
                                    ExecuteTask.class,
                                    cmd -> {
                                        RemoteTaskEnvelope env = cmd.envelope;
                                        String opKey = env.getOperationKey();
                                        Optional<RemoteTaskResult> prev = ledger.find(opKey);
                                        if (prev.isPresent()
                                                && prev.get().getStatus()
                                                        == RemoteTaskResult.Status.COMPLETED) {
                                            cmd.replyTo.tell(new TaskReply(prev.get()));
                                            return Behaviors.same();
                                        }
                                        if (env.getDeadlineEpochMs() > 0
                                                && System.currentTimeMillis() > env.getDeadlineEpochMs()) {
                                            ledger.recordFencedNotStarted(opKey, workerId, "Deadline exceeded");
                                            cmd.replyTo.tell(
                                                    new TaskReply(
                                                            RemoteTaskResult.failed(
                                                                    opKey,
                                                                    workerId,
                                                                    "Remote task deadline exceeded")));
                                            return Behaviors.same();
                                        }
                                        TaskHandler h = safeHandlers.get(env.taskReference());
                                        if (h == null) {
                                            cmd.replyTo.tell(
                                                    new TaskReply(
                                                            RemoteTaskResult.failed(
                                                                    opKey,
                                                                    workerId,
                                                                    "Unknown task: " + env.taskReference())));
                                            return Behaviors.same();
                                        }
                                        if (env.getEffect() == TaskDescriptor.Effect.WRITE) {
                                            if (!ledger.tryBeginInProgress(opKey, workerId)) {
                                                RemoteTaskResult race =
                                                        ledger.find(opKey)
                                                                .orElseGet(
                                                                        () ->
                                                                                RemoteTaskResult.inProgress(
                                                                                        opKey, workerId));
                                                cmd.replyTo.tell(new TaskReply(race));
                                                return Behaviors.same();
                                            }
                                        } else {
                                            ledger.recordInProgress(opKey, workerId);
                                        }
                                        try {
                                            Map<String, Object> out = h.execute(env);
                                            Map<String, Object> safeOut = out == null ? Map.of() : out;
                                            RemoteTaskResult done =
                                                    RemoteTaskResult.completed(opKey, workerId, safeOut);
                                            ledger.recordCompleted(opKey, workerId, safeOut);
                                            cmd.replyTo.tell(new TaskReply(done));
                                        } catch (Exception err) {
                                            ledger.recordFailed(opKey, workerId, String.valueOf(err.getMessage()));
                                            cmd.replyTo.tell(
                                                    new TaskReply(
                                                            RemoteTaskResult.failed(
                                                                    opKey,
                                                                    workerId,
                                                                    String.valueOf(err.getMessage()))));
                                        }
                                        return Behaviors.same();
                                    })
                            .onMessage(
                                    ReconcileTask.class,
                                    cmd -> {
                                        RemoteTaskResult prev =
                                                ledger.find(cmd.operationKey)
                                                        .orElseGet(
                                                                () ->
                                                                        RemoteTaskResult.notStarted(
                                                                                cmd.operationKey));
                                        cmd.replyTo.tell(new TaskReply(prev));
                                        return Behaviors.same();
                                    })
                            .build();
                });
    }

    @Override
    public CompletionStage<RemoteTaskResult> dispatch(RemoteTaskEnvelope envelope) {
        return discoverWorkers(envelope.getWorkerPool())
                .thenCompose(
                        discovered -> {
                            List<ActorRef<WorkerCommand>> workers = discovered.reachable();
                            if (workers.isEmpty()) {
                                return CompletableFuture.failedStage(
                                        new IllegalStateException(
                                                "No Akka Cluster workers discovered in pool: "
                                                        + envelope.getWorkerPool()));
                            }
                            ActorRef<WorkerCommand> target =
                                    workers.get(Math.floorMod(rr.getAndIncrement(), workers.size()));
                            return AskPattern.<WorkerCommand, TaskReply>ask(
                                            target,
                                            replyTo -> new ExecuteTask(envelope, replyTo),
                                            askTimeout,
                                            system.scheduler())
                                    .thenApply(reply -> reply.result);
                        });
    }

    @Override
    public CompletionStage<RemoteTaskResult> reconcile(String workerPool, String operationKey) {
        return discoverWorkers(workerPool)
                .thenCompose(
                        discovered -> {
                            List<ActorRef<WorkerCommand>> workers = discovered.reachable();
                            if (workers.isEmpty()) {
                                return CompletableFuture.completedStage(
                                        RemoteTaskResult.unknown(
                                                operationKey,
                                                "No reachable Akka Cluster workers in pool: " + workerPool));
                            }
                            boolean hasUnreachable =
                                    discovered.totalIncludingUnreachable() > workers.size();
                            List<CompletableFuture<RemoteTaskResult>> queries =
                                    workers.stream()
                                            .map(
                                                    w ->
                                                            AskPattern.<WorkerCommand, TaskReply>ask(
                                                                            w,
                                                                            replyTo ->
                                                                                    new ReconcileTask(
                                                                                            operationKey,
                                                                                            replyTo),
                                                                            askTimeout,
                                                                            system.scheduler())
                                                                    .thenApply(r -> r.result)
                                                                    .exceptionally(
                                                                            err ->
                                                                                    RemoteTaskResult.unknown(
                                                                                            operationKey,
                                                                                            "Worker reconcile failed: "
                                                                                                    + err.getMessage()))
                                                                    .toCompletableFuture())
                                            .toList();
                            return CompletableFuture.allOf(queries.toArray(new CompletableFuture[0]))
                                    .thenApply(
                                            ignored -> {
                                                RemoteTaskResult inProgress = null;
                                                RemoteTaskResult unknown = null;
                                                for (var f : queries) {
                                                    RemoteTaskResult r = f.join();
                                                    if (r.getStatus()
                                                            == RemoteTaskResult.Status.COMPLETED) {
                                                        return r;
                                                    }
                                                    if (r.getStatus()
                                                            == RemoteTaskResult.Status.IN_PROGRESS) {
                                                        inProgress = r;
                                                    } else if (r.getStatus() == RemoteTaskResult.Status.UNKNOWN
                                                            || r.getStatus() == RemoteTaskResult.Status.FAILED) {
                                                        unknown = r;
                                                    }
                                                }
                                                if (inProgress != null) return inProgress;
                                                if (unknown != null) return unknown;
                                                if (hasUnreachable) {
                                                    return RemoteTaskResult.unknown(
                                                            operationKey,
                                                            "Some workers in pool " + workerPool + " are unreachable");
                                                }
                                                return RemoteTaskResult.notStarted(operationKey);
                                            });
                        })
                .exceptionally(
                        err ->
                                RemoteTaskResult.unknown(
                                        operationKey, "Receptionist query failed: " + err.getMessage()));
    }

    private CompletionStage<DiscoveryResult> discoverWorkers(String workerPool) {
        ServiceKey<WorkerCommand> key = serviceKey(workerPool);
        return AskPattern.<Receptionist.Command, Receptionist.Listing>ask(
                        system.receptionist(),
                        replyTo -> Receptionist.find(key, replyTo),
                        Duration.ofSeconds(5),
                        system.scheduler())
                .thenApply(
                        listing ->
                                new DiscoveryResult(
                                        new ArrayList<>(listing.getServiceInstances(key)),
                                        listing.getAllServiceInstances(key).size()));
    }
}

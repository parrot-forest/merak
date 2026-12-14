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
import merak.graph.TaskReference;

/**
 * Akka Typed {@code Cluster Receptionist} distributed JVM worker pool implementing
 * {@link RemoteTaskTransport} over Artery TCP + Jackson JSON (zero Java serialization).
 *
 * <p>Composable with {@code ParrotRemoteWorkerPool} via {@link RemoteTaskTransport.Composite} for
 * Hybrid JVM + Polyglot clusters.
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

    /** Creates an Akka Worker Actor behavior that registers itself with Cluster Receptionist. */
    public static Behavior<WorkerCommand> workerBehavior(
            String workerId, String workerPool, Map<TaskReference, TaskHandler> handlers) {
        Map<TaskReference, TaskHandler> safeHandlers = Map.copyOf(handlers);
        Map<String, RemoteTaskResult> ledger = new ConcurrentHashMap<>();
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
                                        RemoteTaskResult prev = ledger.get(env.getOperationKey());
                                        if (prev != null
                                                && prev.getStatus()
                                                        == RemoteTaskResult.Status.COMPLETED) {
                                            cmd.replyTo.tell(new TaskReply(prev));
                                            return Behaviors.same();
                                        }
                                        TaskHandler h = safeHandlers.get(env.taskReference());
                                        if (h == null) {
                                            cmd.replyTo.tell(
                                                    new TaskReply(
                                                            RemoteTaskResult.failed(
                                                                    env.getOperationKey(),
                                                                    workerId,
                                                                    "Unknown task: "
                                                                            + env.taskReference())));
                                            return Behaviors.same();
                                        }
                                        try {
                                            Map<String, Object> out = h.execute(env);
                                            RemoteTaskResult done =
                                                    RemoteTaskResult.completed(
                                                            env.getOperationKey(),
                                                            workerId,
                                                            out == null ? Map.of() : out);
                                            ledger.put(env.getOperationKey(), done);
                                            cmd.replyTo.tell(new TaskReply(done));
                                        } catch (Exception err) {
                                            cmd.replyTo.tell(
                                                    new TaskReply(
                                                            RemoteTaskResult.failed(
                                                                    env.getOperationKey(),
                                                                    workerId,
                                                                    String.valueOf(
                                                                            err.getMessage()))));
                                        }
                                        return Behaviors.same();
                                    })
                            .onMessage(
                                    ReconcileTask.class,
                                    cmd -> {
                                        RemoteTaskResult prev = ledger.get(cmd.operationKey);
                                        cmd.replyTo.tell(
                                                new TaskReply(
                                                        prev != null
                                                                ? prev
                                                                : RemoteTaskResult.notStarted(
                                                                        cmd.operationKey)));
                                        return Behaviors.same();
                                    })
                            .build();
                });
    }

    @Override
    public CompletionStage<RemoteTaskResult> dispatch(RemoteTaskEnvelope envelope) {
        return findWorkers(envelope.getWorkerPool())
                .thenCompose(
                        workers -> {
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
        return findWorkers(workerPool)
                .thenCompose(
                        workers -> {
                            if (workers.isEmpty()) {
                                return CompletableFuture.completedStage(
                                        RemoteTaskResult.notStarted(operationKey));
                            }
                            // Query all discovered workers in pool for authoritative completion record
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
                                                                    .toCompletableFuture())
                                            .toList();
                            return CompletableFuture.allOf(queries.toArray(new CompletableFuture[0]))
                                    .thenApply(
                                            ignored -> {
                                                for (var f : queries) {
                                                    RemoteTaskResult r = f.join();
                                                    if (r.getStatus()
                                                            == RemoteTaskResult.Status.COMPLETED) {
                                                        return r;
                                                    }
                                                }
                                                return RemoteTaskResult.notStarted(operationKey);
                                            });
                        });
    }

    private CompletionStage<List<ActorRef<WorkerCommand>>> findWorkers(String workerPool) {
        ServiceKey<WorkerCommand> key = serviceKey(workerPool);
        return AskPattern.<Receptionist.Command, Receptionist.Listing>ask(
                        system.receptionist(),
                        replyTo -> Receptionist.find(key, replyTo),
                        Duration.ofSeconds(5),
                        system.scheduler())
                .thenApply(listing -> new ArrayList<>(listing.getServiceInstances(key)));
    }
}

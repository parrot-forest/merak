package merak.cluster.akka;

import akka.actor.typed.ActorRef;
import akka.actor.typed.Behavior;
import akka.actor.typed.javadsl.Behaviors;
import akka.cluster.sharding.typed.javadsl.EntityTypeKey;
import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import merak.MerakEngine;
import merak.api.*;
import merak.cluster.api.*;
import merak.graph.GraphRegistry;
import merak.graph.PublishedGraph;

/**
 * Akka Typed {@code ClusterSharding} entity with {@code entityId = runId}.
 *
 * <p>Combines Akka Cluster Sharding automatic routing/rebalancing/passivation with
 * {@link JdbcRunLeaseStore} fencing {@code generation} CAS so split-brain stale owners can never
 * commit duplicate side effects.
 */
public final class MerakRunEntity {
    public static final EntityTypeKey<Command> ENTITY_TYPE_KEY =
            EntityTypeKey.create(Command.class, "MerakRunEntity");

    public interface Command extends MerakClusterSerialization {}

    public static final class SubmitRun implements Command {
        public final String graphName;
        public final String graphVersion;
        public final Map<String, Object> parameters;
        public final ActorRef<RunStatusReply> replyTo;

        @JsonCreator
        public SubmitRun(
                @JsonProperty("graphName") String graphName,
                @JsonProperty("graphVersion") String graphVersion,
                @JsonProperty("parameters") Map<String, Object> parameters,
                @JsonProperty("replyTo") ActorRef<RunStatusReply> replyTo) {
            this.graphName = graphName;
            this.graphVersion = graphVersion;
            this.parameters = parameters == null ? Map.of() : Map.copyOf(parameters);
            this.replyTo = replyTo;
        }
    }

    public static final class DeliverEvent implements Command {
        public final String eventKey;
        public final Map<String, Object> payload;
        public final ActorRef<BooleanReply> replyTo;

        @JsonCreator
        public DeliverEvent(
                @JsonProperty("eventKey") String eventKey,
                @JsonProperty("payload") Map<String, Object> payload,
                @JsonProperty("replyTo") ActorRef<BooleanReply> replyTo) {
            this.eventKey = eventKey;
            this.payload = payload == null ? Map.of() : Map.copyOf(payload);
            this.replyTo = replyTo;
        }
    }

    public static final class CancelRun implements Command {
        public final ActorRef<BooleanReply> replyTo;

        @JsonCreator
        public CancelRun(@JsonProperty("replyTo") ActorRef<BooleanReply> replyTo) {
            this.replyTo = replyTo;
        }
    }

    public static final class QueryStatus implements Command {
        public final ActorRef<RunStatusReply> replyTo;

        @JsonCreator
        public QueryStatus(@JsonProperty("replyTo") ActorRef<RunStatusReply> replyTo) {
            this.replyTo = replyTo;
        }
    }

    public static final class RunStatusReply implements MerakClusterSerialization {
        public final String runId;
        public final String ownerNodeId;
        public final long generation;
        public final String status;
        public final Map<String, Object> result;
        public final String error;

        @JsonCreator
        public RunStatusReply(
                @JsonProperty("runId") String runId,
                @JsonProperty("ownerNodeId") String ownerNodeId,
                @JsonProperty("generation") long generation,
                @JsonProperty("status") String status,
                @JsonProperty("result") Map<String, Object> result,
                @JsonProperty("error") String error) {
            this.runId = runId;
            this.ownerNodeId = ownerNodeId;
            this.generation = generation;
            this.status = status;
            this.result = result == null ? Map.of() : Map.copyOf(result);
            this.error = error == null ? "" : error;
        }
    }

    public static final class BooleanReply implements MerakClusterSerialization {
        public final boolean ok;

        @JsonCreator
        public BooleanReply(@JsonProperty("ok") boolean ok) {
            this.ok = ok;
        }
    }

    private MerakRunEntity() {}

    public static Behavior<Command> create(
            String entityId,
            String nodeId,
            MerakEngine engine,
            GraphRegistry graphs,
            JdbcRunLeaseStore leaseStore,
            Duration leaseDuration) {
        return Behaviors.setup(
                ctx -> new EntityState(entityId, nodeId, engine, graphs, leaseStore, leaseDuration).behavior());
    }

    private static final class EntityState {
        private final String entityId;
        private final String nodeId;
        private final MerakEngine engine;
        private final GraphRegistry graphs;
        private final JdbcRunLeaseStore leaseStore;
        private final Duration leaseDuration;
        private volatile JobHandle activeHandle;
        private volatile long generation;
        private volatile RunLease.Status status = RunLease.Status.RUNNING;
        private volatile Map<String, Object> terminalResult = Map.of();
        private volatile String terminalError = "";

        EntityState(
                String entityId,
                String nodeId,
                MerakEngine engine,
                GraphRegistry graphs,
                JdbcRunLeaseStore leaseStore,
                Duration leaseDuration) {
            this.entityId = entityId;
            this.nodeId = nodeId;
            this.engine = engine;
            this.graphs = graphs;
            this.leaseStore = leaseStore;
            this.leaseDuration = leaseDuration;
        }

        Behavior<Command> behavior() {
            return Behaviors.receive(Command.class)
                    .onMessage(SubmitRun.class, this::onSubmit)
                    .onMessage(DeliverEvent.class, this::onDeliverEvent)
                    .onMessage(CancelRun.class, this::onCancel)
                    .onMessage(QueryStatus.class, this::onQueryStatus)
                    .build();
        }

        private Behavior<Command> onSubmit(SubmitRun cmd) {
            if (activeHandle != null) {
                cmd.replyTo.tell(currentReply());
                return Behaviors.same();
            }
            // Dual-safety: claim or advance JDBC fencing generation!
            Optional<RunLease> lease =
                    leaseStore.claimOrAdvanceGeneration(entityId, nodeId, "akka://" + nodeId, leaseDuration);
            if (lease.isEmpty()) {
                Optional<RunLease> existing = leaseStore.find(entityId);
                cmd.replyTo.tell(
                        new RunStatusReply(
                                entityId,
                                existing.map(RunLease::ownerNodeId).orElse(nodeId),
                                existing.map(RunLease::generation).orElse(1L),
                                existing.map(l -> l.status().name()).orElse(RunLease.Status.FAILED.name()),
                                Map.of(),
                                "Run already terminal"));
                return Behaviors.same();
            }
            this.generation = lease.get().generation();
            PublishedGraph published = graphs.resolveVersion(cmd.graphName, cmd.graphVersion);
            MerakJob job =
                    MerakJob.published(entityId, published)
                            .withParameters(
                                    cmd.parameters.isEmpty()
                                            ? Values.empty()
                                            : Values.copyOf(cmd.parameters));
            engine.submitDurable(job)
                    .whenComplete(
                            (handle, err) -> {
                                if (err != null) {
                                    status = RunLease.Status.FAILED;
                                    terminalError = err.getMessage() == null ? err.toString() : err.getMessage();
                                    leaseStore.markFinished(entityId, nodeId, generation, RunLease.Status.FAILED);
                                    cmd.replyTo.tell(currentReply());
                                    return;
                                }
                                activeHandle = handle;
                                leaseStore.updateEndpoint(
                                        entityId,
                                        nodeId,
                                        generation,
                                        "akka://" + nodeId + "?uuid=" + handle.id());
                                cmd.replyTo.tell(currentReply());
                                watchCompletion(handle);
                            });
            return Behaviors.same();
        }

        private Behavior<Command> onDeliverEvent(DeliverEvent cmd) {
            JobHandle handle = ensureResumedHandle();
            if (handle == null) {
                cmd.replyTo.tell(new BooleanReply(false));
                return Behaviors.same();
            }
            Optional<WaitSnapshot> wait =
                    handle.waitSnapshots().values().stream()
                            .filter(
                                    w ->
                                            w.phase() == WaitSnapshot.Phase.WAITING
                                                    && cmd.eventKey.equals(w.request().key()))
                            .findFirst();
            if (wait.isEmpty()) {
                cmd.replyTo.tell(new BooleanReply(false));
                return Behaviors.same();
            }
            WaitEvent event =
                    wait.get()
                            .event(
                                    UUID.randomUUID(),
                                    cmd.payload.isEmpty() ? Values.empty() : Values.copyOf(cmd.payload));
            handle.signal(event)
                    .whenComplete(
                            (receipt, err) ->
                                    cmd.replyTo.tell(
                                            new BooleanReply(
                                                    err == null
                                                            && receipt.status()
                                                                    == EventReceipt.Status.ACCEPTED)));
            return Behaviors.same();
        }

        private Behavior<Command> onCancel(CancelRun cmd) {
            JobHandle handle = ensureResumedHandle();
            if (handle == null) {
                cmd.replyTo.tell(new BooleanReply(false));
                return Behaviors.same();
            }
            boolean ok = handle.cancel();
            status = RunLease.Status.CANCELLED;
            leaseStore.markFinished(entityId, nodeId, generation, RunLease.Status.CANCELLED);
            cmd.replyTo.tell(new BooleanReply(ok));
            return Behaviors.same();
        }

        private Behavior<Command> onQueryStatus(QueryStatus cmd) {
            if (activeHandle == null && status == RunLease.Status.RUNNING) {
                ensureResumedHandle();
            }
            cmd.replyTo.tell(currentReply());
            return Behaviors.same();
        }

        private synchronized JobHandle ensureResumedHandle() {
            if (activeHandle != null) {
                return activeHandle;
            }
            Optional<RunLease> existing = leaseStore.find(entityId);
            if (existing.isEmpty()) {
                return null;
            }
            if (existing.get().status() != RunLease.Status.RUNNING) {
                this.generation = existing.get().generation();
                this.status = existing.get().status();
                return null;
            }
            UUID merakUuid = extractUuid(existing.get().ownerEndpoint());
            if (merakUuid == null) {
                return null;
            }
            Optional<RunLease> claimed =
                    leaseStore.claimOrAdvanceGeneration(
                            entityId, nodeId, "akka://" + nodeId + "?uuid=" + merakUuid, leaseDuration);
            if (claimed.isEmpty()) {
                return null;
            }
            this.generation = claimed.get().generation();
            try {
                JobHandle resumed = engine.resume(merakUuid).toCompletableFuture().join();
                this.activeHandle = resumed;
                this.status = RunLease.Status.RUNNING;
                watchCompletion(resumed);
                return resumed;
            } catch (Exception err) {
                this.terminalError = err.getMessage() == null ? err.toString() : err.getMessage();
                return null;
            }
        }

        private static UUID extractUuid(String endpoint) {
            if (endpoint == null) {
                return null;
            }
            int idx = endpoint.indexOf("?uuid=");
            if (idx < 0) {
                return null;
            }
            try {
                return UUID.fromString(endpoint.substring(idx + 6).trim());
            } catch (IllegalArgumentException ignored) {
                return null;
            }
        }

        private void watchCompletion(JobHandle handle) {
            CompletableFuture.runAsync(
                    () -> {
                        try {
                            MerakJobResult res = handle.await();
                            if (res.isSucceed()) {
                                status = RunLease.Status.SUCCEEDED;
                                terminalResult = res.result().asMap();
                            } else if (res.status() == MerakJobResult.Status.CANCELLED) {
                                status = RunLease.Status.CANCELLED;
                            } else {
                                status = RunLease.Status.FAILED;
                                terminalError =
                                        res.cause() != null ? String.valueOf(res.cause().getMessage()) : "failed";
                            }
                            leaseStore.markFinished(entityId, nodeId, generation, status);
                        } catch (Exception err) {
                            status = RunLease.Status.FAILED;
                            terminalError = String.valueOf(err.getMessage());
                        }
                    });
        }

        private RunStatusReply currentReply() {
            return new RunStatusReply(
                    entityId,
                    nodeId,
                    Math.max(1L, generation),
                    status.name(),
                    terminalResult,
                    terminalError);
        }
    }
}

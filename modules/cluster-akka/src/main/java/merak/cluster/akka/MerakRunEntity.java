package merak.cluster.akka;

import akka.actor.typed.ActorRef;
import akka.actor.typed.Behavior;
import akka.actor.typed.PostStop;
import akka.actor.typed.javadsl.ActorContext;
import akka.actor.typed.javadsl.Behaviors;
import akka.actor.typed.javadsl.TimerScheduler;
import akka.cluster.sharding.typed.javadsl.EntityTypeKey;
import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import merak.MerakEngine;
import merak.api.*;
import merak.cluster.api.*;
import merak.graph.GraphRegistry;
import merak.graph.PublishedGraph;

/**
 * Akka Typed {@code ClusterSharding} entity with {@code entityId = runId}.
 *
 * <p>Wave 2 hardening:
 * <ul>
 *   <li>Periodic {@link TimerScheduler} lease renewal: fences and immediately cancels local
 *       execution if {@link JdbcRunLeaseStore#renew} fails;</li>
 *   <li>Graceful {@link StopEntity} + {@link PostStop} handoff suspending active handles cleanly
 *       during rebalance/passivation;</li>
 *   <li>Blocking JDBC and {@code engine.resume()} offloaded to a dedicated blocking {@link Executor}
 *       via {@code ctx.pipeToSelf} so the Akka actor dispatcher is never blocked;</li>
 *   <li>Strictly read-only {@link QueryStatus} (never triggers lease mutation or resume);</li>
 *   <li>Proactive {@link EnsureRecovered} command for expired-lease auto-recovery.</li>
 * </ul>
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

    public static final class EnsureRecovered implements Command {
        @JsonCreator
        public EnsureRecovered() {}
    }

    public static final class StopEntity implements Command {
        @JsonCreator
        public StopEntity() {}
    }

    private enum RenewLeaseTick implements Command {
        INSTANCE
    }

    private record RenewOutcome(long generation, boolean renewed) implements Command {}

    private record RunCompleted(
            long generation, RunLease.Status status, Map<String, Object> result, String error)
            implements Command {}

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
        return create(entityId, nodeId, engine, graphs, leaseStore, leaseDuration, ForkJoinPoolFallback.INSTANCE);
    }

    public static Behavior<Command> create(
            String entityId,
            String nodeId,
            MerakEngine engine,
            GraphRegistry graphs,
            JdbcRunLeaseStore leaseStore,
            Duration leaseDuration,
            Executor blockingExecutor) {
        return Behaviors.setup(
                ctx ->
                        Behaviors.withTimers(
                                timers ->
                                        new EntityState(
                                                        ctx,
                                                        timers,
                                                        entityId,
                                                        nodeId,
                                                        engine,
                                                        graphs,
                                                        leaseStore,
                                                        leaseDuration,
                                                        blockingExecutor)
                                                .behavior()));
    }

    private static final class ForkJoinPoolFallback {
        static final Executor INSTANCE = CompletableFuture.delayedExecutor(0, TimeUnit.MILLISECONDS);
    }

    private static final class EntityState {
        private static final String RENEW_TIMER_KEY = "lease-renew";

        private final ActorContext<Command> ctx;
        private final TimerScheduler<Command> timers;
        private final String entityId;
        private final String nodeId;
        private final MerakEngine engine;
        private final GraphRegistry graphs;
        private final JdbcRunLeaseStore leaseStore;
        private final Duration leaseDuration;
        private final Executor blockingExecutor;
        private volatile JobHandle activeHandle;
        private volatile long generation;
        private volatile RunLease.Status status = RunLease.Status.RUNNING;
        private volatile Map<String, Object> terminalResult = Map.of();
        private volatile String terminalError = "";

        EntityState(
                ActorContext<Command> ctx,
                TimerScheduler<Command> timers,
                String entityId,
                String nodeId,
                MerakEngine engine,
                GraphRegistry graphs,
                JdbcRunLeaseStore leaseStore,
                Duration leaseDuration,
                Executor blockingExecutor) {
            this.ctx = ctx;
            this.timers = timers;
            this.entityId = entityId;
            this.nodeId = nodeId;
            this.engine = engine;
            this.graphs = graphs;
            this.leaseStore = leaseStore;
            this.leaseDuration = leaseDuration == null ? Duration.ofSeconds(10) : leaseDuration;
            this.blockingExecutor = blockingExecutor;
        }

        Behavior<Command> behavior() {
            return Behaviors.receive(Command.class)
                    .onMessage(SubmitRun.class, this::onSubmit)
                    .onMessage(DeliverEvent.class, this::onDeliverEvent)
                    .onMessage(CancelRun.class, this::onCancel)
                    .onMessage(QueryStatus.class, this::onQueryStatus)
                    .onMessage(EnsureRecovered.class, this::onEnsureRecovered)
                    .onMessage(RenewLeaseTick.class, this::onRenewTick)
                    .onMessage(RenewOutcome.class, this::onRenewOutcome)
                    .onMessage(RunCompleted.class, this::onRunCompleted)
                    .onMessage(StopEntity.class, this::onStopEntity)
                    .onSignal(PostStop.class, this::onPostStop)
                    .build();
        }

        private void startRenewTimer() {
            long renewMs = Math.max(100L, leaseDuration.toMillis() / 3);
            timers.startTimerAtFixedRate(RENEW_TIMER_KEY, RenewLeaseTick.INSTANCE, Duration.ofMillis(renewMs));
        }

        private Behavior<Command> onRenewTick(RenewLeaseTick tick) {
            JobHandle h = activeHandle;
            long gen = generation;
            if (h == null || status != RunLease.Status.RUNNING || gen < 1) {
                timers.cancel(RENEW_TIMER_KEY);
                return Behaviors.same();
            }
            CompletionStage<Boolean> renewCall =
                    CompletableFuture.supplyAsync(
                            () -> leaseStore.renew(entityId, nodeId, gen, leaseDuration), blockingExecutor);
            ctx.pipeToSelf(
                    renewCall,
                    (ok, err) -> new RenewOutcome(gen, err == null && Boolean.TRUE.equals(ok)));
            return Behaviors.same();
        }

        private Behavior<Command> onRenewOutcome(RenewOutcome outcome) {
            if (outcome.generation() != generation) {
                return Behaviors.same();
            }
            if (!outcome.renewed() && activeHandle != null && status == RunLease.Status.RUNNING) {
                // Fenced out! Immediately stop local execution and stop entity!
                timers.cancel(RENEW_TIMER_KEY);
                JobHandle stale = activeHandle;
                activeHandle = null;
                try {
                    stale.cancel();
                } catch (Throwable ignored) {
                }
                return Behaviors.stopped();
            }
            return Behaviors.same();
        }

        private Behavior<Command> onSubmit(SubmitRun cmd) {
            if (activeHandle != null) {
                cmd.replyTo.tell(currentReply());
                return Behaviors.same();
            }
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
                                startRenewTimer();
                                cmd.replyTo.tell(currentReply());
                                watchCompletion(handle, generation);
                            });
            return Behaviors.same();
        }

        private Behavior<Command> onDeliverEvent(DeliverEvent cmd) {
            CompletableFuture.runAsync(
                    () -> {
                        JobHandle handle = ensureResumedHandle();
                        if (handle == null) {
                            cmd.replyTo.tell(new BooleanReply(false));
                            return;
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
                            return;
                        }
                        WaitEvent event =
                                wait.get()
                                        .event(
                                                UUID.randomUUID(),
                                                cmd.payload.isEmpty()
                                                        ? Values.empty()
                                                        : Values.copyOf(cmd.payload));
                        handle.signal(event)
                                .whenComplete(
                                        (receipt, err) ->
                                                cmd.replyTo.tell(
                                                        new BooleanReply(
                                                                err == null
                                                                        && receipt.status()
                                                                                == EventReceipt.Status.ACCEPTED)));
                    },
                    blockingExecutor);
            return Behaviors.same();
        }

        private Behavior<Command> onCancel(CancelRun cmd) {
            CompletableFuture.runAsync(
                    () -> {
                        JobHandle handle = ensureResumedHandle();
                        if (handle == null) {
                            cmd.replyTo.tell(new BooleanReply(false));
                            return;
                        }
                        boolean ok = handle.cancel();
                        status = RunLease.Status.CANCELLED;
                        timers.cancel(RENEW_TIMER_KEY);
                        leaseStore.markFinished(entityId, nodeId, generation, RunLease.Status.CANCELLED);
                        cmd.replyTo.tell(new BooleanReply(ok));
                    },
                    blockingExecutor);
            return Behaviors.same();
        }

        /** Strictly read-only status query: NEVER advances generation or resumes a run. */
        private Behavior<Command> onQueryStatus(QueryStatus cmd) {
            if (activeHandle != null || status != RunLease.Status.RUNNING) {
                cmd.replyTo.tell(currentReply());
                return Behaviors.same();
            }
            CompletableFuture.runAsync(
                    () -> {
                        Optional<RunLease> existing = leaseStore.find(entityId);
                        if (existing.isPresent()) {
                            RunLease l = existing.get();
                            cmd.replyTo.tell(
                                    new RunStatusReply(
                                            entityId,
                                            l.ownerNodeId(),
                                            l.generation(),
                                            l.status().name(),
                                            terminalResult,
                                            terminalError));
                        } else {
                            cmd.replyTo.tell(currentReply());
                        }
                    },
                    blockingExecutor);
            return Behaviors.same();
        }

        private Behavior<Command> onEnsureRecovered(EnsureRecovered cmd) {
            if (activeHandle == null && status == RunLease.Status.RUNNING) {
                CompletableFuture.runAsync(this::ensureResumedHandle, blockingExecutor);
            }
            return Behaviors.same();
        }

        private Behavior<Command> onRunCompleted(RunCompleted done) {
            if (done.generation() != generation) {
                return Behaviors.same();
            }
            timers.cancel(RENEW_TIMER_KEY);
            status = done.status();
            terminalResult = done.result();
            terminalError = done.error();
            activeHandle = null;
            return Behaviors.same();
        }

        private Behavior<Command> onStopEntity(StopEntity cmd) {
            suspendOrCancelActive();
            return Behaviors.stopped();
        }

        private Behavior<Command> onPostStop(PostStop sig) {
            suspendOrCancelActive();
            return Behaviors.same();
        }

        private void suspendOrCancelActive() {
            timers.cancel(RENEW_TIMER_KEY);
            JobHandle h = activeHandle;
            activeHandle = null;
            if (h != null && !h.completion().toCompletableFuture().isDone()) {
                try {
                    engine.suspend(h.id()).toCompletableFuture().get(3, TimeUnit.SECONDS);
                } catch (Exception ignored) {
                    try {
                        h.cancel();
                    } catch (Throwable ignored2) {
                    }
                }
            }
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
            long newGen = claimed.get().generation();
            this.generation = newGen;
            try {
                JobHandle resumed = engine.resume(merakUuid).toCompletableFuture().join();
                this.activeHandle = resumed;
                this.status = RunLease.Status.RUNNING;
                startRenewTimer();
                watchCompletion(resumed, newGen);
                return resumed;
            } catch (Exception err) {
                leaseStore.expireForRetry(entityId, nodeId, newGen);
                this.terminalError = err.getMessage() == null ? err.toString() : err.getMessage();
                return null;
            }
        }

        private static UUID extractUuid(String endpoint) {
            if (endpoint == null) return null;
            int idx = endpoint.indexOf("?uuid=");
            if (idx < 0) return null;
            try {
                return UUID.fromString(endpoint.substring(idx + 6).trim());
            } catch (IllegalArgumentException ignored) {
                return null;
            }
        }

        private void watchCompletion(JobHandle handle, long ownedGen) {
            handle.completion()
                    .whenComplete(
                            (res, err) -> {
                                RunLease.Status term;
                                Map<String, Object> resultMap = Map.of();
                                String errMsg = "";
                                if (err != null || res == null) {
                                    term = RunLease.Status.FAILED;
                                    errMsg = err != null ? String.valueOf(err.getMessage()) : "failed";
                                } else if (res.isSucceed()) {
                                    term = RunLease.Status.SUCCEEDED;
                                    resultMap = res.result().asMap();
                                } else if (res.status() == MerakJobResult.Status.CANCELLED) {
                                    term = RunLease.Status.CANCELLED;
                                } else {
                                    term = RunLease.Status.FAILED;
                                    errMsg =
                                            res.cause() != null
                                                    ? String.valueOf(res.cause().getMessage())
                                                    : "failed";
                                }
                                final RunLease.Status finalTerm = term;
                                final Map<String, Object> finalResult = resultMap;
                                final String finalErr = errMsg;
                                // Persist terminal status to JDBC BEFORE exposing terminal state in the actor
                                // (durable-before-visible, offloaded to blockingExecutor so Akka dispatcher never blocks).
                                CompletableFuture.runAsync(
                                        () -> {
                                            try {
                                                leaseStore.markFinished(entityId, nodeId, ownedGen, finalTerm);
                                            } finally {
                                                ctx.getSelf()
                                                        .tell(
                                                                new RunCompleted(
                                                                        ownedGen,
                                                                        finalTerm,
                                                                        finalResult,
                                                                        finalErr));
                                            }
                                        },
                                        blockingExecutor);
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

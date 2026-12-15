package merak.cluster.akka;

import akka.actor.typed.ActorRef;
import akka.actor.typed.ActorSystem;
import akka.actor.typed.Behavior;
import akka.actor.typed.Props;
import akka.actor.typed.javadsl.Behaviors;
import akka.cluster.sharding.typed.javadsl.ClusterSharding;
import akka.cluster.sharding.typed.javadsl.Entity;
import akka.cluster.sharding.typed.javadsl.EntityRef;
import akka.cluster.typed.Cluster;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import merak.MerakEngine;
import merak.cluster.api.*;
import merak.graph.GraphRegistry;
import merak.store.DurabilityOptions;
import merak.store.JdbcRunStore;

/**
 * Akka Typed Cluster control-plane coordinator implementing {@link RunClusterCoordinator} via
 * {@code ClusterSharding} ({@code EntityId = runId}) + {@link JdbcRunLeaseStore} generation CAS
 * fencing + {@link AkkaClusterWorkerPool} Receptionist worker discovery.
 *
 * <p>Wave 2 hardening: builds configuration safely via {@link ConfigFactory#parseMap(Map)} (zero
 * HOCON injection), tunes SBR {@code stable-after < leaseDuration}, wires {@code StopEntity}
 * graceful handoff + dedicated blocking executor for entity JDBC/resume, and runs a periodic
 * expired-lease scanner so dead-node runs auto-recover proactively.
 */
public final class AkkaClusterCoordinator implements RunClusterCoordinator {

    public interface GuardianCommand {}

    private static final AtomicInteger BLOCKING_SEQ = new AtomicInteger(1);

    private final String nodeId;
    private final MerakEngine engine;
    private final ActorSystem<GuardianCommand> system;
    private final ClusterSharding sharding;
    private final AkkaClusterWorkerPool workerPool;
    private final Duration askTimeout;
    private final ThreadPoolExecutor blockingExecutor;
    private final ScheduledExecutorService recoveryScanner;

    public AkkaClusterCoordinator(
            String clusterSystemName,
            String nodeId,
            String host,
            int port,
            List<String> seedNodes,
            JdbcRunLeaseStore leaseStore,
            JdbcRunStore runStore,
            GraphRegistry graphs,
            Duration leaseDuration) {
        this.nodeId = Objects.requireNonNull(nodeId, "nodeId");
        Objects.requireNonNull(leaseStore, "leaseStore");
        Objects.requireNonNull(runStore, "runStore");
        Objects.requireNonNull(graphs, "graphs");
        this.askTimeout = Duration.ofSeconds(10);
        Duration effectiveLease = leaseDuration == null ? Duration.ofSeconds(10) : leaseDuration;
        this.engine =
                MerakEngine.createAndStart(
                        merak.MerakConfigurator.builder()
                                .workerThreads(4)
                                .extensions(new merak.ExtensionRegistry())
                                .durability(DurabilityOptions.using(runStore, graphs))
                                .build());

        this.blockingExecutor =
                new ThreadPoolExecutor(
                        4,
                        16,
                        60L,
                        TimeUnit.SECONDS,
                        new ArrayBlockingQueue<>(256),
                        r -> {
                            Thread t =
                                    new Thread(
                                            r,
                                            "merak-akka-blocking-" + nodeId + "-" + BLOCKING_SEQ.getAndIncrement());
                            t.setDaemon(true);
                            return t;
                        },
                        new ThreadPoolExecutor.AbortPolicy());
        this.blockingExecutor.allowCoreThreadTimeOut(true);

        long sbrStableAfterMs = Math.max(1000L, Math.min(5000L, effectiveLease.toMillis() / 2));
        Map<String, Object> cfgMap = new LinkedHashMap<>();
        cfgMap.put("akka.loglevel", "WARNING");
        cfgMap.put("akka.jvm-exit-on-fatal-error", "off");
        cfgMap.put("akka.actor.provider", "cluster");
        cfgMap.put("akka.actor.allow-java-serialization", "off");
        cfgMap.put(
                "akka.actor.serializers.jackson-json",
                "akka.serialization.jackson.JacksonJsonSerializer");
        cfgMap.put(
                "akka.actor.serialization-bindings.\"merak.cluster.akka.MerakClusterSerialization\"",
                "jackson-json");
        cfgMap.put("akka.remote.artery.transport", "tcp");
        cfgMap.put("akka.remote.artery.canonical.hostname", Objects.requireNonNull(host, "host"));
        cfgMap.put("akka.remote.artery.canonical.port", port);
        cfgMap.put("akka.cluster.seed-nodes", List.copyOf(Objects.requireNonNull(seedNodes, "seedNodes")));
        cfgMap.put("akka.cluster.jmx.multi-mbeans-in-same-jvm", "on");
        cfgMap.put("akka.cluster.downing-provider-class", "akka.cluster.sbr.SplitBrainResolverProvider");
        cfgMap.put("akka.cluster.split-brain-resolver.stable-after", sbrStableAfterMs + "ms");

        Config hocon = ConfigFactory.parseMap(cfgMap).withFallback(ConfigFactory.load());

        this.system = ActorSystem.create(guardianBehavior(), clusterSystemName, hocon);
        this.sharding = ClusterSharding.get(system);
        this.sharding.init(
                Entity.of(
                                MerakRunEntity.ENTITY_TYPE_KEY,
                                entityCtx ->
                                        MerakRunEntity.create(
                                                entityCtx.getEntityId(),
                                                nodeId,
                                                engine,
                                                graphs,
                                                leaseStore,
                                                effectiveLease,
                                                blockingExecutor))
                        .withStopMessage(new MerakRunEntity.StopEntity()));
        this.workerPool = new AkkaClusterWorkerPool(system, askTimeout);

        this.recoveryScanner =
                Executors.newSingleThreadScheduledExecutor(
                        r -> {
                            Thread t = new Thread(r, "merak-akka-recovery-scanner-" + nodeId);
                            t.setDaemon(true);
                            return t;
                        });
        long scanMs = Math.max(250L, effectiveLease.toMillis() / 2);
        this.recoveryScanner.scheduleAtFixedRate(
                () -> {
                    try {
                        for (RunLease expired : leaseStore.findExpiredRunning()) {
                            if (expired.ownerEndpoint() != null
                                    && expired.ownerEndpoint().startsWith("akka://")) {
                                sharding.entityRefFor(MerakRunEntity.ENTITY_TYPE_KEY, expired.runId())
                                        .tell(new MerakRunEntity.EnsureRecovered());
                            }
                        }
                    } catch (Throwable ignored) {
                    }
                },
                scanMs,
                scanMs,
                TimeUnit.MILLISECONDS);
    }

    private static Behavior<GuardianCommand> guardianBehavior() {
        return Behaviors.empty();
    }

    /** Spawns a remote task worker actor registered in Cluster Receptionist on this cluster node. */
    public ActorRef<AkkaClusterWorkerPool.WorkerCommand> spawnWorker(
            String workerId,
            String poolName,
            Map<merak.graph.TaskReference, AkkaClusterWorkerPool.TaskHandler> handlers) {
        return spawnWorker(workerId, poolName, handlers, null);
    }

    /** Spawns a remote task worker actor backed by an optional persistent {@link OperationLedger}. */
    public ActorRef<AkkaClusterWorkerPool.WorkerCommand> spawnWorker(
            String workerId,
            String poolName,
            Map<merak.graph.TaskReference, AkkaClusterWorkerPool.TaskHandler> handlers,
            OperationLedger ledger) {
        return system.systemActorOf(
                AkkaClusterWorkerPool.workerBehavior(workerId, poolName, handlers, ledger),
                "worker-" + workerId,
                Props.empty());
    }

    public Cluster cluster() {
        return Cluster.get(system);
    }

    public AkkaClusterWorkerPool workerPool() {
        return workerPool;
    }

    @Override
    public String nodeId() {
        return nodeId;
    }

    @Override
    public CompletionStage<ClusterRunStatus> submit(
            String runId, String graphName, String graphVersion, Map<String, Object> parameters) {
        EntityRef<MerakRunEntity.Command> ref =
                sharding.entityRefFor(MerakRunEntity.ENTITY_TYPE_KEY, runId);
        return ref.<MerakRunEntity.RunStatusReply>ask(
                        replyTo ->
                                new MerakRunEntity.SubmitRun(
                                        graphName, graphVersion, parameters, replyTo),
                        askTimeout)
                .thenApply(AkkaClusterCoordinator::toStatus);
    }

    @Override
    public CompletionStage<Boolean> routeEvent(
            String runId, String eventKey, Map<String, Object> payload) {
        EntityRef<MerakRunEntity.Command> ref =
                sharding.entityRefFor(MerakRunEntity.ENTITY_TYPE_KEY, runId);
        return ref.<MerakRunEntity.BooleanReply>ask(
                        replyTo -> new MerakRunEntity.DeliverEvent(eventKey, payload, replyTo),
                        askTimeout)
                .thenApply(r -> r.ok);
    }

    @Override
    public CompletionStage<Boolean> cancel(String runId) {
        EntityRef<MerakRunEntity.Command> ref =
                sharding.entityRefFor(MerakRunEntity.ENTITY_TYPE_KEY, runId);
        return ref.<MerakRunEntity.BooleanReply>ask(MerakRunEntity.CancelRun::new, askTimeout)
                .thenApply(r -> r.ok);
    }

    @Override
    public CompletionStage<ClusterRunStatus> status(String runId) {
        EntityRef<MerakRunEntity.Command> ref =
                sharding.entityRefFor(MerakRunEntity.ENTITY_TYPE_KEY, runId);
        return ref.<MerakRunEntity.RunStatusReply>ask(MerakRunEntity.QueryStatus::new, askTimeout)
                .thenApply(AkkaClusterCoordinator::toStatus);
    }

    private static ClusterRunStatus toStatus(MerakRunEntity.RunStatusReply r) {
        return new ClusterRunStatus(
                r.runId, r.ownerNodeId, r.generation, RunLease.Status.valueOf(r.status), r.result, r.error);
    }

    @Override
    public void close() {
        recoveryScanner.shutdownNow();
        system.terminate();
        try {
            system.getWhenTerminated().toCompletableFuture().get(10, TimeUnit.SECONDS);
        } catch (Exception ignored) {
        }
        blockingExecutor.shutdownNow();
        engine.close();
    }
}

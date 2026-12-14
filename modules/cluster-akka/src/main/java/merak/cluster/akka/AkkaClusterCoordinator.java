package merak.cluster.akka;

import akka.actor.typed.ActorRef;
import akka.actor.typed.ActorSystem;
import akka.actor.typed.Behavior;
import akka.actor.typed.Props;
import akka.actor.typed.javadsl.AskPattern;
import akka.actor.typed.javadsl.Behaviors;
import akka.cluster.sharding.typed.javadsl.ClusterSharding;
import akka.cluster.sharding.typed.javadsl.Entity;
import akka.cluster.sharding.typed.javadsl.EntityRef;
import akka.cluster.typed.Cluster;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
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
 * <p>Java serialization is strictly disabled ({@code akka.actor.allow-java-serialization = off});
 * all cluster messages use Jackson JSON ({@link MerakClusterSerialization}).
 */
public final class AkkaClusterCoordinator implements RunClusterCoordinator {

    public interface GuardianCommand {}

    private final String nodeId;
    private final MerakEngine engine;
    private final ActorSystem<GuardianCommand> system;
    private final ClusterSharding sharding;
    private final AkkaClusterWorkerPool workerPool;
    private final Duration askTimeout;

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
        this.askTimeout = Duration.ofSeconds(10);
        this.engine =
                MerakEngine.createAndStart(
                        merak.MerakConfigurator.builder()
                                .workerThreads(4)
                                .extensions(new merak.ExtensionRegistry())
                                .durability(DurabilityOptions.using(runStore, graphs))
                                .build());

        String seedsHocon =
                seedNodes.stream()
                        .map(s -> "\"" + s + "\"")
                        .reduce((a, b) -> a + ", " + b)
                        .orElse("");
        Config hocon =
                ConfigFactory.parseString(
                                """
                                akka {
                                  loglevel = "WARNING"
                                  jvm-exit-on-fatal-error = off
                                  actor {
                                    provider = "cluster"
                                    allow-java-serialization = off
                                    serializers {
                                      jackson-json = "akka.serialization.jackson.JacksonJsonSerializer"
                                    }
                                    serialization-bindings {
                                      "merak.cluster.akka.MerakClusterSerialization" = jackson-json
                                    }
                                  }
                                  remote.artery {
                                    transport = tcp
                                    canonical.hostname = "%s"
                                    canonical.port = %d
                                  }
                                  cluster {
                                    seed-nodes = [%s]
                                    jmx.multi-mbeans-in-same-jvm = on
                                    downing-provider-class = "akka.cluster.sbr.SplitBrainResolverProvider"
                                  }
                                }
                                """
                                        .formatted(host, port, seedsHocon))
                        .withFallback(ConfigFactory.load());

        this.system = ActorSystem.create(guardianBehavior(), clusterSystemName, hocon);
        this.sharding = ClusterSharding.get(system);
        Duration effectiveLease = leaseDuration == null ? Duration.ofSeconds(10) : leaseDuration;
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
                                        effectiveLease)));
        this.workerPool = new AkkaClusterWorkerPool(system, askTimeout);
    }

    private static Behavior<GuardianCommand> guardianBehavior() {
        return Behaviors.empty();
    }

    /** Spawns a remote task worker actor registered in Cluster Receptionist on this cluster node. */
    public ActorRef<AkkaClusterWorkerPool.WorkerCommand> spawnWorker(
            String workerId,
            String poolName,
            Map<merak.graph.TaskReference, AkkaClusterWorkerPool.TaskHandler> handlers) {
        return system.systemActorOf(
                AkkaClusterWorkerPool.workerBehavior(workerId, poolName, handlers),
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
        system.terminate();
        try {
            system.getWhenTerminated().toCompletableFuture().get(10, TimeUnit.SECONDS);
        } catch (Exception ignored) {
        }
        engine.close();
    }
}

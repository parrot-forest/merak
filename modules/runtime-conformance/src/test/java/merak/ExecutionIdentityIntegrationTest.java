package merak;

import merak.api.AttemptIdentity;
import merak.api.MerakJob;
import merak.api.MerakStrategyTask;
import merak.api.MerakTaskContext;
import merak.api.Task;
import merak.graph.ActorAgentGraph;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class ExecutionIdentityIntegrationTest {
    @Test
    void directTaskLifecycleSharesOneAttemptAndRunsHaveDistinctTokens() throws Exception {
        var identities = new ConcurrentHashMap<java.util.UUID, List<AttemptIdentity>>();
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "one",
                                List.of(),
                                () ->
                                        new Task() {
                                            private void record(MerakTaskContext context) {
                                                var attempt =
                                                        context.attemptIdentity().orElseThrow();
                                                assertEquals(
                                                        context.jobId(), attempt.node().runId());
                                                assertEquals("one", attempt.node().nodeId());
                                                assertEquals("/", attempt.node().path());
                                                assertEquals(0, attempt.node().iteration());
                                                assertEquals(1, attempt.number());
                                                assertEquals(0, attempt.ownerEpoch());
                                                assertTrue(attempt.createdRevision() > 0);
                                                identities
                                                        .computeIfAbsent(
                                                                context.jobId(),
                                                                ignored ->
                                                                        new CopyOnWriteArrayList<>())
                                                        .add(attempt);
                                            }

                                            @Override
                                            public boolean preExecute(MerakTaskContext context) {
                                                record(context);
                                                return true;
                                            }

                                            @Override
                                            public void execute(MerakTaskContext context) {
                                                record(context);
                                            }

                                            @Override
                                            public void postExecute(MerakTaskContext context) {
                                                record(context);
                                            }
                                        })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(2)
                                .queueCapacity(64)
                                .maxActiveJobs(32)
                                .build())) {
            var first = engine.submit(MerakJob.of("identity", graph));
            var second = engine.submit(MerakJob.of("identity", graph));
            assertTrue(first.await().isSucceed());
            assertTrue(second.await().isSucceed());
            assertNotEquals(first.id(), second.id());
            for (var handle : List.of(first, second)) {
                var values = identities.get(handle.id());
                assertEquals(3, values.size());
                values.forEach(value -> assertSame(values.get(0), value));
                var snapshot = handle.identitySnapshot().orElseThrow();
                assertEquals(handle.id(), snapshot.runId());
                assertEquals(values.get(0), snapshot.lastAttempt().orElseThrow());
                assertEquals(1, snapshot.acceptedCompletions());
                assertTrue(snapshot.revision() >= 3);
            }
            assertNotEquals(
                    identities.get(first.id()).get(0).id(),
                    identities.get(second.id()).get(0).id());
        }
    }

    @Test
    void strategyViewsCarryIdentityAndPreviouslyReadSnapshotsNeverChange() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var views = new CopyOnWriteArrayList<AttemptIdentity>();
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "strategy",
                                List.of(),
                                () ->
                                        new MerakStrategyTask() {
                                            @Override
                                            public boolean preExecute(MerakTaskContext context) {
                                                views.add(context.attemptIdentity().orElseThrow());
                                                return true;
                                            }

                                            @Override
                                            public void execute(MerakTaskContext context) {
                                                views.add(context.attemptIdentity().orElseThrow());
                                                entered.countDown();
                                                try {
                                                    assertTrue(release.await(5, TimeUnit.SECONDS));
                                                } catch (InterruptedException failure) {
                                                    Thread.currentThread().interrupt();
                                                    throw new AssertionError(failure);
                                                }
                                            }

                                            @Override
                                            public void postExecute(MerakTaskContext context) {
                                                views.add(context.attemptIdentity().orElseThrow());
                                            }
                                        })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(2)
                                .queueCapacity(64)
                                .maxActiveJobs(32)
                                .build())) {
            var handle =
                    engine.submit(
                            MerakJob.of("snapshot", graph).withTimeout(Duration.ofSeconds(10)));
            try {
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                assertTimeoutPreemptively(
                        Duration.ofSeconds(5),
                        () -> {
                            while (handle.identitySnapshot().orElseThrow().revision() < 2)
                                Thread.sleep(1);
                        });
                var during = handle.identitySnapshot().orElseThrow();
                assertEquals(0, during.acceptedCompletions());
                assertEquals(2, during.revision());
                release.countDown();
                assertTrue(handle.await().isSucceed());
                var after = handle.identitySnapshot().orElseThrow();
                assertEquals(0, during.acceptedCompletions());
                assertEquals(2, during.revision());
                assertEquals(1, after.acceptedCompletions());
                assertTrue(after.revision() > during.revision());
                assertEquals(3, views.size());
                views.forEach(value -> assertSame(views.get(0), value));
                assertEquals(handle.id(), views.get(0).node().runId());
            } finally {
                release.countDown();
            }
        }
    }
}

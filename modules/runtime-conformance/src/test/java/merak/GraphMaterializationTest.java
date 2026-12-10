package merak;

import merak.api.MerakJob;
import merak.graph.ActorAgentGraph;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class GraphMaterializationTest {
    @Test
    void blockedRootDoesNotMaterializeItsTwoThousandDescendantsAndCancelReleasesActors()
            throws Exception {
        var entered = new CountDownLatch(1);
        var hold = new CountDownLatch(1);
        var descendants = new AtomicInteger();
        var builder =
                ActorAgentGraph.builder()
                        .node(
                                "root",
                                List.of(),
                                () ->
                                        context -> {
                                            entered.countDown();
                                            hold.await();
                                        });
        for (int i = 0; i < 2000; i++) {
            builder.node(
                    "n" + i,
                    List.of(i == 0 ? "root" : "n" + (i - 1)),
                    () -> {
                        descendants.incrementAndGet();
                        return context -> {};
                    });
        }
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(2)
                                .queueCapacity(64)
                                .maxActiveJobs(32)
                                .build())) {
            var handle =
                    engine.submit(
                            MerakJob.of("lazy", builder.build())
                                    .withTimeout(Duration.ofSeconds(5)));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            assertEquals(1, engine.materializedNodeCount());
            assertEquals(0, descendants.get());
            assertTrue(handle.cancel());
            assertEquals(merak.api.MerakJobResult.Status.CANCELLED, handle.await().status());
            awaitActorsReleased(engine);
            assertEquals(0, descendants.get());
        } finally {
            hold.countDown();
        }
    }

    @Test
    void completedActorsAreReleasedAndMultipleRootsFinishAllNodes() throws Exception {
        var builder = ActorAgentGraph.builder();
        for (int i = 0; i < 100; i++)
            builder.node("n" + i, List.of(), () -> ctx -> ctx.setResult("value", 1));
        try (var engine =
                MerakEngine.createAndStart(
                        merak.RuntimeTestConfiguration.builder()
                                .workerThreads(4)
                                .queueCapacity(256)
                                .maxActiveJobs(32)
                                .build())) {
            var result = engine.submit(MerakJob.of("many", builder.build())).await();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(100, result.outputs().size());
            awaitActorsReleased(engine);
        }
    }

    @Test
    void ancestorsAreUniqueInDeclarationOrderAndIndexesStayImmutable() {
        var graph =
                ActorAgentGraph.builder()
                        .node("sink", List.of("left", "right"), () -> ctx -> {})
                        .node("right", List.of("root"), () -> ctx -> {})
                        .node("root", List.of(), () -> ctx -> {})
                        .node("left", List.of("root"), () -> ctx -> {})
                        .node("other", List.of(), () -> ctx -> {})
                        .build();
        assertEquals(List.of("right", "root", "left"), graph.ancestors("sink"));
        assertEquals(List.of("root"), graph.ancestors("left"));
        assertEquals(List.of(), graph.ancestors("root"));
        assertThrows(IllegalArgumentException.class, () -> graph.ancestors("missing"));
        assertThrows(UnsupportedOperationException.class, () -> graph.ancestors("sink").clear());
        assertThrows(
                UnsupportedOperationException.class, () -> graph.successors().get("root").clear());
    }

    private static void awaitActorsReleased(MerakEngine engine) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(5),
                () -> {
                    while (engine.materializedNodeCount() != 0) Thread.sleep(2);
                });
    }
}

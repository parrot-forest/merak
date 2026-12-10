package merak;

import merak.api.MerakJob;
import merak.api.MerakStrategyTask;
import merak.api.MerakTaskContext;
import merak.graph.ActorAgentGraph;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class ContextReuseTest {
    @Test
    void hooksShareOneViewWithinEachNodeAndRunsHaveDistinctViews() throws Exception {
        var views = new CopyOnWriteArrayList<MerakTaskContext>();
        var calls = new CopyOnWriteArrayList<String>();
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "one",
                                List.of(),
                                () ->
                                        new MerakStrategyTask() {
                                            @Override
                                            public io.vavr.control.Try<Void> verifyBeforeExecute() {
                                                calls.add("verify");
                                                return io.vavr.control.Try.success(null);
                                            }

                                            @Override
                                            public boolean preExecute(MerakTaskContext context) {
                                                views.add(context);
                                                calls.add("pre");
                                                context.setOutput("pre", 1);
                                                return true;
                                            }

                                            @Override
                                            public void execute(MerakTaskContext context) {
                                                views.add(context);
                                                calls.add("execute");
                                                assertEquals(
                                                        1,
                                                        context.output()
                                                                .require("pre", Integer.class));
                                                context.setResult("value", 2);
                                            }

                                            @Override
                                            public void postExecute(MerakTaskContext context) {
                                                views.add(context);
                                                calls.add("post");
                                                assertEquals(
                                                        2, context.getResultInteger("value").get());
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
            var handles = new ArrayList<merak.api.JobHandle>();
            for (int i = 0; i < 8; i++)
                handles.add(
                        engine.submit(
                                MerakJob.of("views", graph).withTimeout(Duration.ofSeconds(5))));
            for (var handle : handles) assertTrue(handle.await().isSucceed());
        }
        var byRun =
                views.stream()
                        .collect(java.util.stream.Collectors.groupingBy(MerakTaskContext::jobId));
        assertEquals(8, byRun.size());
        byRun.values()
                .forEach(
                        run -> {
                            assertEquals(3, run.size());
                            run.forEach(view -> assertSame(run.get(0), view));
                        });
        assertEquals(8, calls.stream().filter("verify"::equals).count());
        assertEquals(24, views.size());
    }

    @Test
    void directPipelineViewsPreserveOrderAndExceptionSuppression() {
        MerakTaskContext context =
                new MerakTaskContext(
                        java.util.UUID.randomUUID(),
                        "node.1",
                        merak.api.Values.empty(),
                        java.util.Map.of(),
                        () -> false);
        var views = new ArrayList<MerakTaskContext>();
        var calls = new ArrayList<String>();
        var executeFailure = new IllegalStateException("execute");
        var postFailure = new IllegalStateException("post");
        var task =
                new MerakStrategyTask() {
                    @Override
                    public io.vavr.control.Try<Void> verifyBeforeExecute() {
                        calls.add("verify");
                        return io.vavr.control.Try.success(null);
                    }

                    @Override
                    public boolean preExecute(MerakTaskContext ctx) {
                        views.add(ctx);
                        calls.add("pre");
                        return true;
                    }

                    @Override
                    public void execute(MerakTaskContext ctx) {
                        views.add(ctx);
                        calls.add("execute");
                        throw executeFailure;
                    }

                    @Override
                    public void postExecute(MerakTaskContext ctx) {
                        views.add(ctx);
                        calls.add("post");
                        throw postFailure;
                    }
                };
        assertSame(
                executeFailure,
                assertThrows(
                        IllegalStateException.class,
                        () -> merak.internal.TaskLifecycle.executeSynchronously(task, context)));
        assertEquals(List.of("verify", "pre", "execute", "post"), calls);
        assertArrayEquals(new Throwable[] {postFailure}, executeFailure.getSuppressed());
        views.forEach(view -> assertSame(views.get(0), view));
    }
}

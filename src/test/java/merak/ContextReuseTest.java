package merak;

import merak.api.MerakJob;
import merak.api.MerakStrategyTask;
import merak.api.MerakTaskContext;
import merak.core.task.TaskContext;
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
                                            public boolean preMerakStrategyExecute(
                                                    MerakTaskContext context) {
                                                views.add(context);
                                                calls.add("pre");
                                                context.setOutput("pre", 1);
                                                return true;
                                            }

                                            @Override
                                            public void merakStrategyExecute(
                                                    MerakTaskContext context) {
                                                views.add(context);
                                                calls.add("execute");
                                                assertEquals(
                                                        1,
                                                        context.output()
                                                                .require("pre", Integer.class));
                                                context.setResult("value", 2);
                                            }

                                            @Override
                                            public void postMerakStrategyExecute(
                                                    MerakTaskContext context) {
                                                views.add(context);
                                                calls.add("post");
                                                assertEquals(
                                                        2, context.getResultInteger("value").get());
                                            }
                                        })
                        .build();
        try (var engine = MerakEngine.createAndStart(new MerakConfigurator(2, 64, 32))) {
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
        TaskContext context = new TaskContext(null, null) {};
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
                    public boolean preMerakStrategyExecute(MerakTaskContext ctx) {
                        views.add(ctx);
                        calls.add("pre");
                        return true;
                    }

                    @Override
                    public void merakStrategyExecute(MerakTaskContext ctx) {
                        views.add(ctx);
                        calls.add("execute");
                        throw executeFailure;
                    }

                    @Override
                    public void postMerakStrategyExecute(MerakTaskContext ctx) {
                        views.add(ctx);
                        calls.add("post");
                        throw postFailure;
                    }
                };
        assertSame(
                executeFailure,
                assertThrows(
                        IllegalStateException.class, () -> task.executeWithLifecycle(context)));
        assertEquals(List.of("verify", "pre", "execute", "post"), calls);
        assertArrayEquals(new Throwable[] {postFailure}, executeFailure.getSuppressed());
        views.forEach(view -> assertSame(views.get(0), view));
    }
}

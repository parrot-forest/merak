package merak;

import merak.api.JobHandle;
import merak.api.MerakJob;
import merak.api.Values;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.lang.ref.ReferenceQueue;
import java.lang.ref.WeakReference;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;

class PublicationRetentionTest {
    private record Probe(
            JobHandle handle,
            WeakReference<GraphRegistry> registry,
            WeakReference<Object> factoryPayload) {}

    @Test
    @Timeout(20)
    void completedHandleKeepsReferenceAndPlanWithoutRetainingPublicationRegistryOrFactoryPayload()
            throws Exception {
        var queue = new ReferenceQueue<Object>();
        try (var engine = MerakEngine.createAndStart()) {
            var probe = run(engine, queue);
            for (int i = 0;
                    i < 30
                            && (probe.registry().get() != null
                                    || probe.factoryPayload().get() != null);
                    i++) {
                System.gc();
                queue.remove(100);
            }
            assertNull(probe.registry().get(), "完成句柄不得持有源发布表");
            assertNull(probe.factoryPayload().get(), "计划和引用不得持有已完成图的工厂闭包");
            assertEquals("1", probe.handle().graphReference().orElseThrow().graphVersion());
            assertEquals(
                    "1",
                    probe.handle()
                            .plan()
                            .orElseThrow()
                            .graphReference()
                            .orElseThrow()
                            .graphVersion());
            var plan = probe.handle().plan().orElseThrow();
            assertEquals(
                    probe.handle().graphReference().orElseThrow().definitionHash(),
                    plan.definitionHash("h"));
            assertNotEquals(plan.definitionHash("h"), plan.definitionHash("after-completion"));
            assertEquals(42, probe.handle().await().result().get("answer", Integer.class).get());
        }
    }

    private static Probe run(MerakEngine engine, ReferenceQueue<Object> queue) throws Exception {
        var payload = new Object();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                TaskDescriptor.inMemory("value", "1"),
                                config ->
                                        context -> {
                                            assertNotNull(payload);
                                            context.setResult("answer", 42);
                                        });
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "result",
                                List.of(),
                                tasks.bind(
                                        new merak.graph.TaskReference("value", "1"),
                                        Values.empty()))
                        .build();
        var published = PublishedGraph.prepare("g", "1", "h", graph);
        var registry = new GraphRegistry().publish(published, "stable");
        var handle =
                engine.submit(
                        MerakJob.referenced("retention", registry.selectAlias("g", "stable")));
        assertEquals(42, handle.await().result().get("answer", Integer.class).get());
        return new Probe(
                handle, new WeakReference<>(registry, queue), new WeakReference<>(payload, queue));
    }
}

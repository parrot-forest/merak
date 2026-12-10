package example;

import merak.MerakConfigurator;
import merak.MerakEngine;
import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class TaskCompositionConsumerTest {
    @Test
    void publishedJarExecutesAHostComposedCapabilityInsideANewRuntimeGraph() throws Exception {
        assertTrue(
                TaskRegistry.class.getResource("TaskRegistry.class").toString().startsWith("jar:"));
        var privateRef = new TaskReference("host.private.invoke", "1");
        var publicRef = new TaskReference("host.public.tool", "1");
        var calls = new AtomicInteger();
        var privateTasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        privateRef,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.READ_ONLY,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context -> {
                                            calls.incrementAndGet();
                                            context.setResult(
                                                    "value",
                                                    context.parameters()
                                                            .require("value", Integer.class));
                                            context.setResult("private", "not-exported");
                                        });
        var child =
                ActorAgentGraph.builder()
                        .node("invoke", List.of(), privateTasks.bind(privateRef, Values.empty()))
                        .output(
                                "value",
                                ValueBinding.required(ValueReference.result("invoke", "value")))
                        .build();
        var body =
                new FanOutDefinition(
                        "private.body",
                        child,
                        new FanOutLimits(1, 1, 8, 1, 4096, 4096),
                        FanOutDefinition.FailurePolicy.FAIL_FAST,
                        FanOutDefinition.ResultMode.SINGLE_CHILD);
        var tasks =
                new TaskRegistry()
                        .registerComposedVersion(
                                new TaskDescriptor(
                                        publicRef,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.READ_ONLY,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                body,
                                config ->
                                        context ->
                                                context.requestFanOut(
                                                        new FanOutRequest(
                                                                body.name(),
                                                                List.of(
                                                                        new FanOutItem(
                                                                                "call", config)))));
        var policy =
                GraphEvolutionPolicy.builder(tasks, "host.1")
                        .allowTask(publicRef)
                        .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH))
                        .build();
        var doc =
                GraphDocument.of(
                        Values.copyOf(
                                Map.of(
                                        "schemaVersion",
                                        1,
                                        "nodes",
                                        List.of(
                                                Map.of(
                                                        "id",
                                                        "unknown.to.host",
                                                        "tasks",
                                                        List.of(
                                                                Map.of(
                                                                        "type",
                                                                        publicRef.type(),
                                                                        "version",
                                                                        "1",
                                                                        "config",
                                                                        Map.of("value", 42))))))));
        var compiled = policy.compile(doc, GraphEvolutionMode.EXECUTE_SUBGRAPH, false);
        assertEquals(
                compiled.manifest(),
                GraphBindingManifest.fromValues(compiled.manifest().toValues()));
        assertEquals(0, calls.get());
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "plan",
                                List.of(),
                                policy,
                                () ->
                                        context ->
                                                context.requestGraphEvolution(
                                                        GraphEvolutionRequest.subgraph(
                                                                "actual.plan",
                                                                doc,
                                                                Values.empty())))
                        .node(
                                "after",
                                List.of("plan"),
                                () ->
                                        context -> {
                                            var result =
                                                    GraphEvolutionResult.from(
                                                            context.input("plan"));
                                            assertEquals(
                                                    Set.of("value"),
                                                    result.result().asMap().keySet());
                                            context.setResult(
                                                    "answer",
                                                    result.result()
                                                            .require("value", Integer.class));
                                        })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        MerakConfigurator.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var result = engine.submit(MerakJob.of("composed.jar", graph)).await();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(42, result.result().get("answer", Integer.class).get());
            assertEquals(1, calls.get());
        }
    }
}

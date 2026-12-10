package merak;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class RuntimeEvolutionOutputSchemaTest {
    static Stream<Arguments> cases() {
        return Stream.of(
                        GraphEvolutionMode.EXECUTE_SUBGRAPH,
                        GraphEvolutionMode.REWRITE_SELF,
                        GraphEvolutionMode.CONTINUE_WITH_GRAPH)
                .flatMap(
                        mode ->
                                Arrays.stream(GraphEvolutionRequest.FailurePolicy.values())
                                        .flatMap(
                                                policy ->
                                                        Stream.of(false, true)
                                                                .map(
                                                                        valid ->
                                                                                Arguments.of(
                                                                                        mode,
                                                                                        policy,
                                                                                        valid))));
    }

    @ParameterizedTest
    @MethodSource("cases")
    void sourceSchemaIsAppliedAfterChildSuccessAndBeforeAnyDownstream(
            GraphEvolutionMode mode,
            GraphEvolutionRequest.FailurePolicy failurePolicy,
            boolean valid)
            throws Exception {
        var calls = new AtomicInteger();
        var after = new AtomicInteger();
        var ref = new TaskReference("schema.child", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        ref,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context -> {
                                            calls.incrementAndGet();
                                            context.setResult("answer", 42);
                                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(ref)
                        .modes(Set.of(mode))
                        .build();
        var document =
                GraphDocument.of(
                        Values.copyOf(
                                Map.of(
                                        "schemaVersion",
                                        1,
                                        "nodes",
                                        List.of(
                                                Map.of(
                                                        "id",
                                                        "child",
                                                        "tasks",
                                                        List.of(
                                                                Map.of(
                                                                        "type",
                                                                        ref.type(),
                                                                        "version",
                                                                        ref.version())))))));
        var request =
                new GraphEvolutionRequest(
                                "schema",
                                mode,
                                0,
                                document,
                                Values.empty(),
                                null,
                                null,
                                merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                                null)
                        .withFailurePolicy(failurePolicy);
        var schema =
                ConfigurationSchema.of(
                        valid
                                ? "{\"required\":[\"graphEvolution\"]}"
                                : "{\"required\":[\"missing\"]}");
        var builder =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner",
                                List.of(),
                                NodeBindings.builder().outputSchema(schema).build(),
                                NodeExecutionPolicy.defaults(),
                                policy,
                                () -> context -> context.requestGraphEvolution(request));
        if (mode != GraphEvolutionMode.CONTINUE_WITH_GRAPH)
            builder.node(
                    "after",
                    List.of("planner"),
                    () ->
                            context -> {
                                assertEquals(
                                        42,
                                        GraphEvolutionResult.from(context.input("planner"))
                                                .result()
                                                .require("answer", Integer.class));
                                after.incrementAndGet();
                            });
        try (var engine = MerakEngine.createAndStart()) {
            var handle = engine.submit(MerakJob.of("source.schema", builder.build()));
            var result = handle.await();
            assertEquals(
                    valid ? MerakJobResult.Status.SUCCEEDED : MerakJobResult.Status.FAILED,
                    result.status());
            assertEquals(
                    1, calls.get(), "Schema validation must follow the actual child execution");
            assertEquals(
                    valid && mode != GraphEvolutionMode.CONTINUE_WITH_GRAPH ? 1 : 0, after.get());
            var operation = handle.graphEvolutions(10, 65536).operations().get(0);
            assertTrue(operation.accepted());
            assertEquals(GraphEvolutionSnapshot.Phase.COMPLETED, operation.phase());
            if (valid)
                assertEquals(
                        42,
                        GraphEvolutionResult.from(result.outputs().get("planner"))
                                .result()
                                .require("answer", Integer.class));
            else {
                assertEquals(
                        GraphEvolutionException.Reason.INPUT_CONTRACT,
                        assertInstanceOf(GraphEvolutionException.class, result.cause()).reason());
                assertEquals(NodeState.FAILED, handle.nodeSnapshots().get("planner").state());
            }
        }
    }
}

package merak;

import merak.api.*;
import merak.core.dag.Dag;
import merak.api.MerakTaskContext;
import merak.core.task.tasknode.SerialPipelineTaskNode;
import merak.graph.ActorAgentGraph;
import merak.graph.JsonGraphParser;
import merak.graph.TaskRegistry;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class StrategyContributionTest {
    enum Entry {
        CODE,
        JSON,
        DAG
    }

    @Test
    void mixedPipelineKeepsLocalContributionsSeparateFromReadableAncestors() throws Exception {
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "root",
                                List.of(),
                                () ->
                                        context -> {
                                            context.setResult("ancestor", "root");
                                            context.setResultObject("root-default");
                                        })
                        .node(
                                "pipeline",
                                List.of("root"),
                                () ->
                                        context -> {
                                            context.setResult("local", "first");
                                            context.setResultObject("local-default");
                                        },
                                () ->
                                        strategy(
                                                context -> {
                                                    assertEquals(
                                                            "root",
                                                            context.getResultString("ancestor")
                                                                    .get());
                                                    assertEquals(
                                                            "local-default",
                                                            context.getResultString().get());
                                                    assertEquals(
                                                            Values.of("ancestor", "root").asMap(),
                                                            context.inheritedResult().asMap());
                                                    assertFalse(
                                                            context.result()
                                                                    .asMap()
                                                                    .containsKey("ancestor"));
                                                    assertEquals(
                                                            "first",
                                                            context.result()
                                                                    .require(
                                                                            "local", String.class));
                                                    context.setResult("strategy", "second");
                                                }),
                                () ->
                                        context -> {
                                            assertFalse(
                                                    context.result()
                                                            .asMap()
                                                            .containsKey("ancestor"));
                                            assertEquals(
                                                    "second",
                                                    context.result()
                                                            .require("strategy", String.class));
                                            assertEquals(
                                                    "root",
                                                    context.getResultString("ancestor").get());
                                        })
                        .build();
        try (var engine = MerakEngine.createAndStart()) {
            var result = engine.submit(MerakJob.of("mixed_contributions", graph)).await();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(
                    "local-default",
                    java.util.Optional.ofNullable(result.result().defaultValue()).get());
            assertEquals(3, result.result().size());
        }
    }

    @ParameterizedTest
    @EnumSource(Entry.class)
    void readOnlySiblingDoesNotRepublishAncestorAndOverwriteOtherBranch(Entry entry)
            throws Exception {
        AtomicInteger reads = new AtomicInteger();
        Consumer<MerakTaskContext> source =
                context -> {
                    context.setResult("shared", "root");
                    context.setResultObject("root-default");
                };
        Consumer<MerakTaskContext> left =
                context -> {
                    assertEquals("root", context.getResultString("shared").get());
                    context.setResult("shared", "left");
                    context.setResultObject("left-default");
                };
        Consumer<MerakTaskContext> right =
                context -> {
                    assertEquals("root", context.getResultString("shared").get());
                    assertEquals("root-default", context.getResultString().get());
                    assertEquals(Values.empty(), context.result(), "祖先不是本节点贡献");
                    reads.incrementAndGet();
                };
        Consumer<MerakTaskContext> join =
                context -> {
                    assertEquals("left", context.getResultString("shared").get());
                    assertEquals("left-default", context.getResultString().get());
                    assertEquals(Values.empty(), context.result());
                };
        try (var engine = MerakEngine.createAndStart()) {
            MerakJob job;
            if (entry == Entry.DAG) {
                var root = SerialPipelineTaskNode.create("root");
                var begin =
                        new MerakStrategyStartTask() {
                            @Override
                            public void execute(MerakTaskContext context) {
                                source.accept(context);
                            }
                        };
                begin.setJobName("contributions");
                root.setTaskNode(List.of(begin));
                root.setStart().getOutEdgeIndexes(new int[] {10, 20});
                var leftNode = SerialPipelineTaskNode.create("left");
                leftNode.setTaskNode(List.of(strategy(left)))
                        .setTaskNodeIndex(10)
                        .setInEdgeIndexes(new int[] {0})
                        .getOutEdgeIndexes(new int[] {-1});
                var rightNode = SerialPipelineTaskNode.create("right");
                rightNode
                        .setTaskNode(List.of(strategy(right)))
                        .setTaskNodeIndex(20)
                        .setInEdgeIndexes(new int[] {0})
                        .getOutEdgeIndexes(new int[] {-1});
                var end = SerialPipelineTaskNode.create("join");
                var finish =
                        new MerakStrategyEndTask() {
                            @Override
                            public void execute(MerakTaskContext context) {
                                join.accept(context);
                            }
                        };
                finish.setJobName("contributions");
                end.setTaskNode(List.of(finish));
                end.setEnd().setInEdgeIndexes(new int[] {10, 20});
                job = engine.newJob();
                job.setJobName("contributions");
                job.setJobDSL(
                        new MerakJobDSL(
                                new Dag()
                                        .addTaskNode(root)
                                        .addTaskNode(leftNode)
                                        .addTaskNode(rightNode)
                                        .addTaskNode(end)));
            } else {
                ActorAgentGraph graph;
                if (entry == Entry.CODE) {
                    graph =
                            ActorAgentGraph.builder()
                                    .node("root", List.of(), () -> strategy(source))
                                    .node("left", List.of("root"), () -> strategy(left))
                                    .node("right", List.of("root"), () -> strategy(right))
                                    .node("join", List.of("left", "right"), () -> strategy(join))
                                    .build();
                } else {
                    var registry =
                            new TaskRegistry()
                                    .registerVersion(
                                            merak.graph.TaskDescriptor.inMemory("root", "1"),
                                            config -> strategy(source))
                                    .registerVersion(
                                            merak.graph.TaskDescriptor.inMemory("left", "1"),
                                            config -> strategy(left))
                                    .registerVersion(
                                            merak.graph.TaskDescriptor.inMemory("right", "1"),
                                            config -> strategy(right))
                                    .registerVersion(
                                            merak.graph.TaskDescriptor.inMemory("join", "1"),
                                            config -> strategy(join));
                    graph =
                            new JsonGraphParser(registry)
                                    .parse(
                                            """
                            {"schemaVersion":1,"nodes":[{"id":"root","tasks":[{"type":"root","version":"1"}]},
                            {"id":"left","dependsOn":["root"],"tasks":[{"type":"left","version":"1"}]},
                            {"id":"right","dependsOn":["root"],"tasks":[{"type":"right","version":"1"}]},
                            {"id":"join","dependsOn":["left","right"],"tasks":[{"type":"join","version":"1"}]}]}
                            """);
                }
                job = MerakJob.of("contributions", graph);
            }
            var result = engine.submit(job).await();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals("left", result.result().get("shared", String.class).get());
            assertEquals(
                    "left-default",
                    java.util.Optional.ofNullable(result.result().defaultValue()).get());
            assertEquals(1, reads.get());
            assertEquals(4, result.outputs().size());
        }
    }

    private static MerakStrategyTask strategy(Consumer<MerakTaskContext> body) {
        var task =
                new MerakStrategyTask() {
                    @Override
                    public boolean preExecute(MerakTaskContext context) {
                        return true;
                    }

                    @Override
                    public void postExecute(MerakTaskContext context) {}

                    @Override
                    public void execute(MerakTaskContext context) {
                        body.accept(context);
                    }
                };
        task.setJobName("contributions");
        return task;
    }
}

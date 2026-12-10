package merak;

import io.vavr.control.Try;
import merak.api.MerakJob;
import merak.api.MerakJobDSL;
import merak.api.MerakJobResult;
import merak.api.MerakStrategyTask;
import merak.api.MerakTaskContext;
import merak.core.dag.Dag;
import merak.core.task.TaskNode;
import merak.graph.ActorAgentGraph;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class UnifiedStrategyContractTest {
    enum Outcome {
        SUCCESS,
        SKIP,
        VERIFY_FAILURE,
        CHECKED_VERIFY_FAILURE,
        PRE_FAILURE,
        EXECUTION_FAILURE,
        POST_FAILURE,
        BOTH_FAILURES
    }

    @ParameterizedTest
    @EnumSource(Outcome.class)
    void strategyLifecycleIsIdenticalForCodeGraphsAndStrategyDags(Outcome outcome)
            throws Exception {
        try (MerakEngine engine = MerakEngine.createAndStart()) {
            for (boolean strategyDag : List.of(false, true)) {
                List<String> calls = new ArrayList<>();
                IllegalStateException execution = new IllegalStateException("execute");
                java.io.IOException validation = new java.io.IOException("checked validation");
                IllegalArgumentException post = new IllegalArgumentException("post");
                MerakStrategyTask task =
                        new MerakStrategyTask() {
                            @Override
                            public Try<Void> verifyBeforeExecute() {
                                calls.add("verify");
                                if (outcome == Outcome.CHECKED_VERIFY_FAILURE)
                                    return Try.failure(validation);
                                return outcome == Outcome.VERIFY_FAILURE
                                        ? Try.failure(execution)
                                        : Try.success(null);
                            }

                            @Override
                            public boolean preExecute(MerakTaskContext context) {
                                calls.add("pre");
                                if (outcome == Outcome.PRE_FAILURE) throw execution;
                                return outcome != Outcome.SKIP;
                            }

                            @Override
                            public void execute(MerakTaskContext context) {
                                calls.add("execute");
                                if (outcome == Outcome.EXECUTION_FAILURE
                                        || outcome == Outcome.BOTH_FAILURES) throw execution;
                                context.setResult("answer", 42);
                            }

                            @Override
                            public void postExecute(MerakTaskContext context) {
                                calls.add("post");
                                if (outcome == Outcome.POST_FAILURE
                                        || outcome == Outcome.BOTH_FAILURES) throw post;
                            }
                        };
                MerakJob job;
                if (strategyDag) {
                    task.setJobName("lifecycle");
                    Dag dag =
                            MerakEngineTest.dag("lifecycle", MerakEngineTest.DoubleValue.TASK_TYPE);
                    dag.getTaskNodes().get(1).setTaskNode(List.of(task));
                    // 此测试只检查中间策略任务的生命周期，终点不读取它的输出。
                    dag.getTaskNodes()
                            .get(2)
                            .setTaskNode(
                                    List.of(
                                            new MerakEngineTest.Finish() {
                                                @Override
                                                public void execute(MerakTaskContext context) {}
                                            }));
                    job = engine.newJob();
                    job.setJobName("lifecycle");
                    job.setParamInteger("n", 1);
                    job.setJobDSL(new MerakJobDSL(dag));
                } else {
                    job =
                            MerakJob.of(
                                    "lifecycle",
                                    ActorAgentGraph.builder()
                                            .node("strategy", List.of(), () -> task)
                                            .build());
                }
                MerakJobResult result = engine.submit(job).await();
                List<String> expected =
                        switch (outcome) {
                            case VERIFY_FAILURE, CHECKED_VERIFY_FAILURE -> List.of("verify");
                            case PRE_FAILURE -> List.of("verify", "pre");
                            case SKIP -> List.of("verify", "pre", "post");
                            default -> List.of("verify", "pre", "execute", "post");
                        };
                assertEquals(expected, calls, "strategyDag=" + strategyDag);
                if (outcome == Outcome.SUCCESS || outcome == Outcome.SKIP) {
                    assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                    if (outcome == Outcome.SUCCESS)
                        assertEquals(42, result.result().get("answer", Integer.class).get());
                } else {
                    assertEquals(MerakJobResult.Status.FAILED, result.status());
                    assertSame(
                            outcome == Outcome.CHECKED_VERIFY_FAILURE
                                    ? validation
                                    : outcome == Outcome.POST_FAILURE ? post : execution,
                            result.cause());
                    if (outcome == Outcome.BOTH_FAILURES)
                        assertArrayEquals(new Throwable[] {post}, result.cause().getSuppressed());
                    assertTrue(
                            result.result().get("answer", Integer.class).isEmpty(), "失败节点不发布局部结果");
                }
                // 完成或任意类型的前置失败之后，都必须释放可变任务实例的执行占用。
                try (var released = task.beginRuntimeExecution()) {
                    assertNotNull(released);
                }
            }
        }
    }

    enum InvalidDag {
        DUPLICATE_INPUT,
        DUPLICATE_OUTPUT,
        UNKNOWN_INPUT,
        UNKNOWN_OUTPUT,
        INCONSISTENT_INPUT,
        INCONSISTENT_OUTPUT,
        NULL_INPUT,
        NULL_OUTPUT,
        MISSING_START,
        MISSING_END,
        RESERVED_ID,
        UNKNOWN_DECLARED_PORT,
        MISSING_FAILURE_INPUT,
        CYCLE
    }

    @ParameterizedTest
    @EnumSource(InvalidDag.class)
    void malformedStrategyDagsFailThroughTheUnifiedResult(InvalidDag invalid) throws Exception {
        Dag dag = MerakEngineTest.dag("invalid", MerakEngineTest.DoubleValue.TASK_TYPE);
        TaskNode<?> start = dag.getTaskNodes().get(0),
                middle = dag.getTaskNodes().get(1),
                end = dag.getTaskNodes().get(2);
        switch (invalid) {
            case DUPLICATE_INPUT -> middle.setInEdgeIndexes(new int[] {0, 0});
            case DUPLICATE_OUTPUT -> middle.getOutEdgeIndexes(new int[] {-1, -1});
            case UNKNOWN_INPUT -> middle.setInEdgeIndexes(new int[] {0, 99});
            case UNKNOWN_OUTPUT -> middle.getOutEdgeIndexes(new int[] {-1, 99});
            case INCONSISTENT_INPUT -> middle.setInEdgeIndexes(new int[] {});
            case INCONSISTENT_OUTPUT -> middle.getOutEdgeIndexes(new int[] {});
            case NULL_INPUT -> middle.setInEdgeIndexes(null);
            case NULL_OUTPUT -> middle.getOutEdgeIndexes(null);
            case MISSING_START -> dag = new Dag().addTaskNode(middle).addTaskNode(end);
            case MISSING_END -> dag = new Dag().addTaskNode(start).addTaskNode(middle);
            case RESERVED_ID -> middle.setTaskNodeIndex(-3);
            case UNKNOWN_DECLARED_PORT, MISSING_FAILURE_INPUT -> {
                var controls =
                        invalid == InvalidDag.UNKNOWN_DECLARED_PORT
                                ? merak.graph.NodeControls.branch(
                                        java.util.Map.of("next", "node.999"))
                                : new merak.graph.NodeControls(
                                        java.util.Map.of(),
                                        merak.graph.JoinPolicy.ALL_TERMINAL,
                                        java.util.Set.of("node.999"));
                var task = middle.getTaskPipeline().get(0);
                dag.declareNode(
                        middle,
                        new merak.core.dag.StrategyNodeDeclaration(
                                "hooks-1",
                                List.of(
                                        new merak.core.dag.StrategyTaskDeclaration(
                                                task.getClass(),
                                                merak.graph.TaskDescriptor.inMemory(
                                                        "invalid-declaration", "1"),
                                                merak.api.Values.empty())),
                                controls));
            }
            case CYCLE -> {
                middle.setInEdgeIndexes(new int[] {0, 7});
                middle.getOutEdgeIndexes(new int[] {7, -1});
            }
        }
        try (MerakEngine engine = MerakEngine.createAndStart()) {
            MerakJob job = engine.newJob();
            job.setJobName("invalid");
            job.setJobDSL(new MerakJobDSL(dag));
            MerakJobResult result = engine.submit(job).await();
            assertEquals(MerakJobResult.Status.FAILED, result.status());
            assertTrue(
                    result.cause() instanceof IllegalArgumentException
                            || result.cause() instanceof UnsupportedOperationException,
                    () -> "应当报告明确的构图错误: " + result.cause());
            assertTrue(result.outputs().isEmpty());
            assertEquals(0, engine.activeJobCount());
        }
    }
}

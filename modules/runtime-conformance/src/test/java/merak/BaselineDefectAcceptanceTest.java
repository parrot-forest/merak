package merak;

import merak.api.MerakJob;
import merak.api.MerakJobResult;
import merak.core.base.ValueMap;
import merak.core.job.JobInfo;
import merak.core.task.TaskNode;
import merak.core.task.tasknode.SerialPipelineTaskNode;
import merak.algorithm.graph.JobTaskTricolorMarking;
import merak.graph.ActorAgentGraph;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.StreamSupport;
import static org.junit.jupiter.api.Assertions.*;

/** 七个已知反例对应的行为断言；不会通过断言旧类型不存在冒充修复。 */
@Timeout(10)
class BaselineDefectAcceptanceTest {
    @Test
    void duplicateInputCannotReleaseJoin() {
        TaskNode<String> node = SerialPipelineTaskNode.create("join");
        node.setInEdgeIndexes(new int[] {1, 2});
        node.resetInput();
        node.addInput(1, "first");
        node.addInput(1, "duplicate");
        assertFalse(node.isAllInputComplete());
        node.addInput(2, "second");
        assertTrue(node.isAllInputComplete());
        assertEquals(2, node.getInputs().size());
    }

    @Test
    void replacementCopiesContainerAndDefaultSlot() {
        ValueMap source = new ValueMap();
        source.setInteger("a", 1);
        source.setString("default");
        ValueMap copy = new ValueMap();
        copy.replace(source);
        copy.setInteger("a", 2);
        copy.setString("changed");
        assertEquals(1, source.getInteger("a").get());
        assertEquals("default", source.getString().get());
    }

    @Test
    void timeoutFactoryPreservesExceptionAndStatus() {
        TimeoutException cause = new TimeoutException("deadline");
        var result =
                MerakJobResult.completed(
                        java.util.UUID.randomUUID(),
                        "timeout",
                        MerakJobResult.Status.TIMED_OUT,
                        java.util.Map.of(),
                        merak.api.Values.empty(),
                        cause,
                        java.time.Duration.ZERO,
                        java.time.Duration.ofMillis(123));
        assertAll(
                () -> assertEquals(MerakJobResult.Status.TIMED_OUT, result.status()),
                () ->
                        assertEquals(
                                java.time.Duration.ofMillis(123),
                                result.configuredTimeout().orElseThrow()),
                () -> assertSame(cause, result.cause()));
    }

    @Test
    void sparseNodeIdsAreValid() {
        JobInfo info = fixture();
        assertTrue(JobTaskTricolorMarking.findCircle(info).isEmpty());
        assertTrue(info.getTaskNodeById(97).isDefined());
    }

    @Test
    void validationDoesNotReuseStaleColors() {
        JobInfo info = fixture();
        assertTrue(JobTaskTricolorMarking.findCircle(info).isEmpty());
        info.getTaskNodeById(97).get().getOutEdgeIndexes(new int[] {97});
        assertFalse(JobTaskTricolorMarking.findCircle(info).isEmpty());
    }

    @Test
    void taskCollectionCanBeEnumeratedWithoutListCast() {
        JobInfo info = fixture();
        List<TaskNode<?>> nodes =
                StreamSupport.stream(info.taskNodeIterable().spliterator(), false).toList();
        assertEquals(List.of(0, 97, -1), nodes.stream().map(TaskNode::getTaskNodeIndex).toList());
        assertSame(info.getTaskNodeById(97).get(), nodes.get(1));
    }

    @Test
    void realRuntimeElapsedUsesCorrectUnits() throws Exception {
        CountDownLatch never = new CountDownLatch(1);
        ActorAgentGraph graph =
                ActorAgentGraph.builder()
                        .node("wait", List.of(), () -> context -> never.await())
                        .build();
        try (MerakEngine engine = MerakEngine.createAndStart()) {
            long start = System.nanoTime();
            var result =
                    engine.submit(MerakJob.of("elapsed", graph).withTimeout(Duration.ofMillis(50)))
                            .await();
            long outside = System.nanoTime() - start;
            assertEquals(MerakJobResult.Status.TIMED_OUT, result.status());
            assertTrue(result.elapsed().toNanos() > 0);
            assertTrue(result.elapsed().toNanos() <= outside);
            assertEquals(
                    TimeUnit.NANOSECONDS.toMillis(result.elapsed().toNanos()),
                    result.elapsed().toMillis());
        }
    }

    private static JobInfo fixture() {
        JobInfo info = JobInfo.builder().jobName("sparse").build();
        TaskNode<?> first = SerialPipelineTaskNode.create("start");
        first.setTaskNodeIndex(0).setInEdgeIndexes(new int[0]).getOutEdgeIndexes(new int[] {97});
        TaskNode<?> middle = SerialPipelineTaskNode.create("middle");
        middle.setTaskNodeIndex(97)
                .setInEdgeIndexes(new int[] {0})
                .getOutEdgeIndexes(new int[] {-1});
        TaskNode<?> last = SerialPipelineTaskNode.create("end");
        last.setTaskNodeIndex(-1)
                .setInEdgeIndexes(new int[] {97})
                .getOutEdgeIndexes(new int[] {-2});
        // 此处只测试校验器的索引合同，不构造策略生命周期。
        info.getTaskMap().put(0, first);
        info.getTaskMap().put(97, middle);
        info.getTaskMap().put(-1, last);
        return info;
    }
}

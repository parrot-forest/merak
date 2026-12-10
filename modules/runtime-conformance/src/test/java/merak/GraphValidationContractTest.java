package merak;

import merak.algorithm.graph.JobTaskTricolorMarking;
import merak.algorithm.graph.Tricolor;
import merak.core.job.JobInfo;
import merak.core.task.TaskNode;
import merak.core.task.tasknode.SerialPipelineTaskNode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class GraphValidationContractTest {
    @Test
    void deepSparseGraphValidationIsIterativeAndRepeatable() {
        JobInfo info = chain(25_000);
        assertTrue(info.checkJobInfo().isSuccess());
        assertTrue(JobTaskTricolorMarking.findCircle(info).isEmpty());
        assertTrue(JobTaskTricolorMarking.findCircle(info).isEmpty());
        int last = (25_000 - 2) * 10;
        info.getTaskNodeById(last).get().getOutEdgeIndexes(new int[] {10, -1});
        info.getTaskNodeById(10).get().setInEdgeIndexes(new int[] {0, last});
        assertFalse(JobTaskTricolorMarking.findCircle(info).isEmpty());
        assertTrue(info.checkJobInfo().isFailure());
    }

    @Test
    void cycleChecksDoNotModifyColorsAndDoNotReportBlackSuccessorsAsCycles() {
        JobInfo info = chain(4);
        info.getTaskNodeById(0).get().setMarkColor(Tricolor.Gray);
        info.getTaskNodeById(10).get().setMarkColor(Tricolor.Black);
        assertTrue(JobTaskTricolorMarking.findCircle(info).isEmpty());
        assertEquals(Tricolor.Gray, info.getTaskNodeById(0).get().getMarkColor());
        assertEquals(Tricolor.Black, info.getTaskNodeById(10).get().getMarkColor());
        info.getTaskNodeById(20).get().getOutEdgeIndexes(new int[] {10});
        var cycles = JobTaskTricolorMarking.findCircle(info).get();
        assertEquals(List.of(new io.vavr.Tuple2<>(20, 10)), cycles);
        assertEquals(Tricolor.Gray, info.getTaskNodeById(0).get().getMarkColor());
    }

    @Test
    void emptyEdgesAndSparseIdsAreLegalForGeneralJobInfo() {
        var info = JobInfo.builder().jobName("isolated").build();
        var node = SerialPipelineTaskNode.create("isolated");
        node.setTaskNodeIndex(97).setInEdgeIndexes(new int[0]).getOutEdgeIndexes(new int[0]);
        info.getTaskMap().put(97, node);
        assertTrue(info.checkJobInfo().isSuccess());
        assertTrue(JobTaskTricolorMarking.findCircle(info).isEmpty());
    }

    @Test
    void unknownOrInconsistentOrDuplicateEdgesFailAsValidationResults() {
        for (String defect : List.of("unknown", "inconsistent", "duplicate", "null", "index")) {
            JobInfo info = chain(4);
            var node = info.getTaskNodeById(10).get();
            switch (defect) {
                case "unknown" -> node.getOutEdgeIndexes(new int[] {999});
                case "inconsistent" -> node.setInEdgeIndexes(new int[0]);
                case "duplicate" -> node.getOutEdgeIndexes(new int[] {20, 20});
                case "null" -> node.setInEdgeIndexes(null);
                case "index" -> node.setTaskNodeIndex(999);
            }
            assertTrue(info.checkJobInfo().isFailure(), defect);
        }
    }

    @Test
    void repeatedAnalyzerUseClearsOldCyclesAndPreservesEarlierSnapshot() {
        var info = chain(4);
        info.getTaskNodeById(20).get().getOutEdgeIndexes(new int[] {10});
        var analyzer = new JobTaskTricolorMarking(info);
        analyzer.marking();
        var earlier = analyzer.getCircle();
        assertEquals(1, analyzer.circleCount());
        info.getTaskNodeById(20).get().getOutEdgeIndexes(new int[] {-1});
        analyzer.marking();
        assertEquals(0, analyzer.circleCount());
        assertEquals(1, earlier.size());
    }

    @Test
    void structuralValidationDoesNotInvokeBusinessVerification() {
        var calls = new java.util.concurrent.atomic.AtomicInteger();
        var task =
                new MerakEngineTest.DoubleValue() {
                    @Override
                    public io.vavr.control.Try<Void> verifyBeforeAddJobInfo() {
                        calls.incrementAndGet();
                        return io.vavr.control.Try.failure(
                                new IllegalStateException("business check"));
                    }
                };
        var node = SerialPipelineTaskNode.create("definition");
        node.setTaskNodeIndex(97)
                .setInEdgeIndexes(new int[0])
                .getOutEdgeIndexes(new int[0])
                .setTaskNode(List.of(task));
        var info = JobInfo.builder().jobName("pure").build();
        info.getTaskMap().put(97, node);
        assertTrue(info.checkJobInfo().isSuccess());
        assertEquals(0, calls.get());
    }

    private static JobInfo chain(int size) {
        JobInfo info = JobInfo.builder().jobName("deep").build();
        for (int index = 0; index < size; index++) {
            int id = index == size - 1 ? -1 : index * 10;
            TaskNode<?> node = SerialPipelineTaskNode.create("n" + index);
            int previous = index == 0 ? -2 : (index - 1) * 10;
            int next = index == size - 1 ? -2 : index == size - 2 ? -1 : (index + 1) * 10;
            node.setTaskNodeIndex(id)
                    .setInEdgeIndexes(new int[] {previous})
                    .getOutEdgeIndexes(new int[] {next});
            info.getTaskMap().put(id, node);
        }
        return info;
    }
}

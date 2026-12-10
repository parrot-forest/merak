package merak.core.job;

import merak.algorithm.graph.Tricolor;
import merak.exception.CheckCircleException;
import merak.exception.CheckException;
import merak.core.task.TaskNode;
import merak.util.CheckUtil;
import io.vavr.control.Option;
import io.vavr.control.Try;
import lombok.Builder;
import lombok.Data;

import java.util.Map;

@Data
@Builder
public class JobInfo {
    private String jobName;
    @Builder.Default private Map<Integer, TaskNode<?>> taskMap = new java.util.LinkedHashMap<>();
    private JobContext jobContext;
    private JobManager jobManager;

    public Try<Void> addTaskNode(TaskNode<?> taskNode) {
        taskNode.checkAddTaskToJobInfo();
        int tid = taskNode.getTaskNodeIndex();
        if (taskMap.containsKey(tid)) {
            return Try.failure(new IllegalArgumentException("Duplicate TaskNodeId: " + tid));
        }
        taskMap.put(tid, taskNode);
        return Try.success(null);
    }

    public int taskNodeSize() {
        if (taskMap != null) {
            return taskMap.size();
        } else {
            return 0;
        }
    }

    public Option<TaskNode<?>> getTaskNodeById(int taskPipelineId) {
        return Option.of(taskMap.get(taskPipelineId));
    }

    public Iterable<TaskNode<?>> taskNodeIterable() {
        return taskMap.values();
    }

    /*
     * checklist:
     *      1. check job name
     *      2. check in and out index
     *      3. check in and out effectiveness and connectivity
     */
    public Try<?> checkJobInfo() {
        return Try.run(
                () -> {
                    if (taskMap != null && taskMap.isEmpty()) return;
                    if (jobName == null || jobName.isBlank())
                        throw new CheckException("jobinfo jobname is empty");
                    CheckUtil.checkName(jobName).get();
                    var topology =
                            merak.internal.GraphTopology.analyze(
                                    merak.internal.StrategyGraphValidation.edges(this, false));
                    if (!topology.cycleEdges().isEmpty()) {
                        throw new CheckCircleException(
                                topology.cycleEdges().stream()
                                        .map(edge -> new io.vavr.Tuple2<>(edge.from(), edge.to()))
                                        .toList());
                    }
                });
    }

    /*
     * use in test
     */
    public void resetMarkColorWhite() {
        taskMap.values().forEach(t -> t.setMarkColor(Tricolor.White));
    }
}

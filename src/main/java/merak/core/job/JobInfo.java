package merak.core.job;

import merak.algorithm.graph.JobTaskTricolorMarking;
import merak.algorithm.graph.Tricolor;
import merak.exception.CheckCircleException;
import merak.exception.CheckException;
import merak.core.task.TaskNode;
import merak.util.CheckUtil;
import io.vavr.control.Option;
import io.vavr.control.Try;
import lombok.Builder;
import lombok.Data;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.stream.Collectors;

@Data
@Builder
public class JobInfo {
    private String jobName;
    @Builder.Default
    private Map<Integer, TaskNode<?>> taskMap = new java.util.LinkedHashMap<>();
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
        if (taskNodeSize() == 0) {
            return Try.success(null);
        }
        if (jobName == null || jobName.isEmpty() || jobName.isBlank()) {
            return Try.failure(new CheckException("jobinfo jobname is empty"));
        }
        Try<?> checkName = CheckUtil.checkName(jobName);
        if (checkName.isFailure()) {
            return checkName;
        }

        int max = taskMap.values().stream()
                .max((o1, o2) -> o1.getTaskNodeIndex() > o2.getTaskNodeIndex() ? 1:-1).orElseThrow()
                .getTaskNodeIndex();

        // check in and out index
        BiFunction<String, Function<TaskNode<?>, int[]>, Try<Void>> checkLambda = (name, task) -> {
            if (taskMap.values().stream().anyMatch(t -> Arrays.stream(task.apply(t)).max().orElseThrow() > max)) {
                String ids = taskMap.values().stream()
                        .filter(t -> Arrays.stream(task.apply(t)).max().orElseThrow() > max)
                        .map(t -> "TaskNodeIndex: " + t.getTaskNodeIndex() + " ids: " + Arrays.stream(task.apply(t)).max().orElseThrow())
                        .collect(Collectors.joining("; "));
                return Try.failure(new IndexOutOfBoundsException(name + " Index out of max range " + max + ", " + ids));
            }
            return Try.success(null);
        };
        Try<?> inCheck = checkLambda.apply("InEdgeIndexes", TaskNode::getInEdgeIndexes);
        Try<?> outCheck = checkLambda.apply("OutEdgeIndexes", TaskNode::getOutEdgeIndexes);
        if (inCheck.isFailure()) {
            return inCheck;
        }
        if (outCheck.isFailure()) {
            return outCheck;
        }

        // check the circle, using the tricolor marking algorithm
        return JobTaskTricolorMarking.findCircle(this)
                .map(t -> Try.failure(new CheckCircleException(t)))
                .orElse(() -> Option.some(Try.success(null))).get();
    }

    /*
     * use in test
     */
    public void resetMarkColorWhite() {
        taskMap.values().forEach(t -> t.setMarkColor(Tricolor.White));
    }
}

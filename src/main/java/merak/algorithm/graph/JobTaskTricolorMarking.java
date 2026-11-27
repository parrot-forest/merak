package merak.algorithm.graph;

import merak.core.job.JobInfo;
import merak.core.task.TaskNode;
import io.vavr.Tuple2;
import io.vavr.control.Option;

import java.util.LinkedList;
import java.util.List;

public class JobTaskTricolorMarking {
    private final JobInfo jobInfo;
    private final List<Tuple2<Integer, Integer>> circle = new LinkedList<>();

    public static Option<List<Tuple2<Integer, Integer>>> findCircle(JobInfo jobInfo) {
        if (jobInfo.getTaskMap() != null && jobInfo.getTaskMap().size() > 0) {
            JobTaskTricolorMarking tricolorMarking = new JobTaskTricolorMarking(jobInfo);
            tricolorMarking.marking();
            if (tricolorMarking.circleCount() > 0) {
                return Option.some(tricolorMarking.getCircle());
            }
        }
        return Option.none();
    }

    public JobTaskTricolorMarking(JobInfo jobInfo) {
        this.jobInfo = jobInfo;
    }

    public int circleCount() {
        return circle.size();
    }

    public List<Tuple2<Integer, Integer>> getCircle() {
        return circle;
    }

    private RuntimeException noTaskPipelineException(int idx) {
        return new RuntimeException(String.format("get taskpipeline failed taskmap size: %s idx: %s",
                jobInfo.getTaskMap().size(), idx));
    }

    public void marking() {
        assert jobInfo.getTaskNodeById(TaskNode.END_TASK_ID).isDefined();
        jobInfo.resetMarkColorWhite();
        for (TaskNode<?> task : jobInfo.taskNodeIterable()) {
            if (task.getMarkColor() == Tricolor.White) {
                marking(task.getTaskNodeIndex(), task);
            }
        }
    }

    private boolean marking(int inId, TaskNode<?> task) {
        if (task.getMarkColor() == Tricolor.Black) {
            return false;
        }
        if (task.getMarkColor() == Tricolor.Gray) {
            circle.add(new Tuple2<>(inId, task.getTaskNodeIndex()));
            return true;
        }
        boolean circle = false;
        task.setMarkColor(Tricolor.Gray);
        for (int idx : task.getOutEdgeIndexes()) {
            if (idx == TaskNode.NULL_TASK_ID) {
                break;
            }
            circle = marking(task.getTaskNodeIndex(), jobInfo.getTaskNodeById(idx)
                    .getOrElseThrow(() -> noTaskPipelineException(idx))) || circle;
        }
        if (!circle) {
            task.setMarkColor(Tricolor.Black);
        }
        return circle;
    }
}

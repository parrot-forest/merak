package merak.algorithm.graph;

import merak.core.job.JobInfo;
import merak.core.task.TaskNode;
import io.vavr.Tuple2;
import io.vavr.control.Option;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;

public class JobTaskTricolorMarking {
    private final JobInfo jobInfo;
    private final List<Tuple2<Integer, Integer>> circle = new ArrayList<>();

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
        return List.copyOf(circle);
    }

    public void marking() {
        circle.clear();
        var edges = new LinkedHashMap<Integer, List<Integer>>();
        jobInfo.getTaskMap()
                .forEach(
                        (index, task) -> {
                            if (task.getOutEdgeIndexes() == null)
                                throw new IllegalArgumentException(
                                        "Missing output edges: " + index);
                            edges.put(
                                    index,
                                    Arrays.stream(task.getOutEdgeIndexes().clone())
                                            .filter(id -> id != TaskNode.NULL_TASK_ID)
                                            .boxed()
                                            .toList());
                        });
        merak.internal.GraphTopology.analyze(edges)
                .cycleEdges()
                .forEach(edge -> circle.add(new Tuple2<>(edge.from(), edge.to())));
    }
}

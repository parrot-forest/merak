package merak.internal;

import merak.core.job.JobInfo;
import merak.core.task.TaskNode;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** 把策略整数边翻译为纯邻接表，不执行Task验证或修改运行计数。 */
public final class StrategyGraphValidation {
    private StrategyGraphValidation() {}

    private record Node(int index, Set<Integer> inputs, Set<Integer> outputs) {}

    public static Map<Integer, List<Integer>> edges(JobInfo info, boolean requireTerminals) {
        if (info.getTaskMap() == null) throw new IllegalArgumentException("Task map is required");
        if (requireTerminals
                && (!info.getTaskMap().containsKey(0) || !info.getTaskMap().containsKey(-1))) {
            throw new IllegalArgumentException(
                    "Strategy graph requires one start and one end node");
        }
        Map<Integer, Node> nodes = new LinkedHashMap<>();
        info.getTaskMap()
                .forEach(
                        (key, task) -> {
                            if (key == null || task == null || key != task.getTaskNodeIndex())
                                throw new IllegalArgumentException("Task map index mismatch");
                            int index = task.getTaskNodeIndex();
                            if (index < -1)
                                throw new IllegalArgumentException("Reserved node index: " + index);
                            Set<Integer> inputs =
                                    indexes(
                                            task.getInEdgeIndexes(),
                                            index == TaskNode.START_TASK_ID);
                            Set<Integer> outputs =
                                    indexes(
                                            task.getOutEdgeIndexes(),
                                            index == TaskNode.END_TASK_ID);
                            nodes.put(index, new Node(index, inputs, outputs));
                        });
        Map<Integer, List<Integer>> result = new LinkedHashMap<>();
        for (Node node : nodes.values()) {
            for (int input : node.inputs()) {
                Node predecessor = nodes.get(input);
                if (predecessor == null)
                    throw new IllegalArgumentException("Unknown predecessor: " + input);
                if (!predecessor.outputs().contains(node.index()))
                    throw new IllegalArgumentException("Inconsistent input and output edges");
            }
            for (int output : node.outputs()) {
                Node successor = nodes.get(output);
                if (successor == null)
                    throw new IllegalArgumentException("Unknown successor: " + output);
                if (!successor.inputs().contains(node.index()))
                    throw new IllegalArgumentException("Inconsistent output and input edges");
            }
            result.put(node.index(), List.copyOf(node.outputs()));
        }
        return Collections.unmodifiableMap(result);
    }

    private static Set<Integer> indexes(int[] source, boolean allowSentinel) {
        if (source == null) throw new IllegalArgumentException("Missing dependency edges");
        Set<Integer> indexes = new LinkedHashSet<>();
        for (int index : source.clone()) {
            if (!indexes.add(index))
                throw new IllegalArgumentException("Duplicate dependency edge: " + index);
            if (index == TaskNode.NULL_TASK_ID && !allowSentinel)
                throw new IllegalArgumentException("Reserved dependency sentinel");
        }
        if (indexes.contains(TaskNode.NULL_TASK_ID) && indexes.size() != 1)
            throw new IllegalArgumentException("Sentinel cannot be mixed with dependency edges");
        indexes.remove(TaskNode.NULL_TASK_ID);
        return indexes;
    }
}

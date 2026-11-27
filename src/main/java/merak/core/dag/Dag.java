package merak.core.dag;

public class Dag {
    private final java.util.List<merak.core.task.TaskNode<?>> taskNodes = new java.util.ArrayList<>();
    public Dag addTaskNode(merak.core.task.TaskNode<?> node) {
        taskNodes.add(java.util.Objects.requireNonNull(node, "node"));
        return this;
    }
    public java.util.List<merak.core.task.TaskNode<?>> getTaskNodes() { return java.util.List.copyOf(taskNodes); }
}

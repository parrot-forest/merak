package merak.core.task;

public class TaskNodeEdge<T> {
    private final T edge;

    public TaskNodeEdge(T edge) {
        this.edge = edge;
    }

    public T getEdge() {
        return this.edge;
    }
}

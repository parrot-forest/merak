package merak.graph;

import java.util.Objects;

/** 纯校验后得到的不可变图及确切身份，准备发布不执行任务工厂。 */
public final class PublishedGraph {
    private final GraphReference reference;
    private final ActorAgentGraph graph;

    private PublishedGraph(GraphReference reference, ActorAgentGraph definition) {
        this.reference = reference;
        graph = definition.withReference(reference);
    }

    public static PublishedGraph prepare(
            String graphId, String graphVersion, String handlerVersion, ActorAgentGraph graph) {
        Objects.requireNonNull(graph, "graph");
        var reference =
                new GraphReference(
                        graphId,
                        graphVersion,
                        graph.schemaVersion(),
                        graph.plan().definitionHash(handlerVersion),
                        handlerVersion);
        return new PublishedGraph(reference, graph);
    }

    public GraphReference reference() {
        return reference;
    }

    public ActorAgentGraph graph() {
        return graph;
    }

    @Override
    public String toString() {
        return "PublishedGraph{reference=" + reference + '}';
    }
}

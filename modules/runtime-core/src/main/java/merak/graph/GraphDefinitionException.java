package merak.graph;

import merak.api.GraphEvolutionException;
import java.util.Objects;

/** 结构/配置编译的固定分类和有限位置，不携带图正文、配置值或宿主异常。 */
public final class GraphDefinitionException extends IllegalArgumentException {
    private static final long serialVersionUID = 1L;
    private final GraphEvolutionException.Reason reason;
    private final String pointer;

    GraphDefinitionException(
            GraphEvolutionException.Reason reason, String pointer, String message) {
        super(
                (pointer.isEmpty()
                                ? "/"
                                : pointer.length() > 512
                                        ? pointer.substring(0, 512) + "..."
                                        : pointer)
                        + ": "
                        + message);
        this.reason = Objects.requireNonNull(reason);
        this.pointer = pointer.length() > 512 ? pointer.substring(0, 512) : pointer;
    }

    public static GraphDefinitionException invalidDocument(String pointer, String message) {
        return new GraphDefinitionException(
                GraphEvolutionException.Reason.INVALID_DOCUMENT,
                pointer == null ? "" : pointer,
                message);
    }

    public static GraphDefinitionException limitExceeded(String pointer, String message) {
        return new GraphDefinitionException(
                GraphEvolutionException.Reason.LIMIT, pointer == null ? "" : pointer, message);
    }

    public GraphEvolutionException.Reason reason() {
        return reason;
    }

    public String pointer() {
        return pointer;
    }
}

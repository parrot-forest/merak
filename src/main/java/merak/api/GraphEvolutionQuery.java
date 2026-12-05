package merak.api;

import java.util.Objects;

/** 页的JSON总字节上限包含游标及外层包装；单条也超限时明确拒绝，不返回空页循环。 */
public record GraphEvolutionQuery(GraphEvolutionCursor cursor, int limit, int maxBytes) {
    public GraphEvolutionQuery {
        Objects.requireNonNull(cursor);
        if (limit < 1 || limit > 256 || maxBytes < 256 || maxBytes > 1_048_576)
            throw new IllegalArgumentException("Invalid graph evolution page bounds");
    }
}

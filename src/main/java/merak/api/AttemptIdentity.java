package merak.api;

import java.util.Objects;
import java.util.UUID;

/** 每尝试独立token；修订号固定为该尝试创建时的owner修订，不与并行节点最新修订混用。 */
public record AttemptIdentity(
        NodeIdentity node, long number, UUID id, long ownerEpoch, long createdRevision) {
    public AttemptIdentity {
        Objects.requireNonNull(node, "node");
        Objects.requireNonNull(id, "attemptId");
        if (number < 1 || ownerEpoch < 0 || createdRevision < 1)
            throw new IllegalArgumentException("Invalid attempt identity");
    }
}

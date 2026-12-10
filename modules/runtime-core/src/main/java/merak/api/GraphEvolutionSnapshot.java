package merak.api;

import java.util.*;

/** 一次操作的最新纯元数据；无计划正文、参数、执行结果或Throwable。 */
public record GraphEvolutionSnapshot(
        long sequence,
        String scope,
        String operationId,
        GraphEvolutionMode mode,
        AttemptIdentity sourceAttempt,
        String proposalHash,
        String contentHash,
        String policyHash,
        Phase phase,
        boolean accepted,
        long topologyRevision,
        Optional<GraphEvolutionException.Reason> reason,
        boolean resultAvailable) {
    public enum Phase {
        PROPOSED,
        VALIDATED,
        APPLIED,
        REJECTED,
        COMPLETED,
        FAILED,
        CANCELLED
    }

    public record ResultReference(
            UUID runId, String scope, String operationId, String contentHash) {}

    public GraphEvolutionSnapshot {
        Objects.requireNonNull(scope);
        Objects.requireNonNull(mode);
        Objects.requireNonNull(sourceAttempt);
        Objects.requireNonNull(phase);
        Objects.requireNonNull(reason);
        if (sequence < 1
                || topologyRevision < 0
                || !scope.equals(sourceAttempt.node().path())
                || operationId == null
                || !operationId.matches("[A-Za-z0-9_.-]{1,256}"))
            throw new IllegalArgumentException("Invalid graph evolution identity");
        for (String hash : List.of(proposalHash, contentHash, policyHash))
            if (!hash.matches("[a-f0-9]{64}"))
                throw new IllegalArgumentException("Invalid graph evolution digest");
        boolean failed =
                phase == Phase.REJECTED || phase == Phase.FAILED || phase == Phase.CANCELLED;
        if (failed != reason.isPresent()
                || (phase == Phase.APPLIED || phase == Phase.COMPLETED || phase == Phase.FAILED)
                        && !accepted
                || (phase == Phase.PROPOSED || phase == Phase.VALIDATED || phase == Phase.REJECTED)
                        && accepted
                || resultAvailable
                        && phase != Phase.COMPLETED
                        && phase != Phase.FAILED
                        && phase != Phase.REJECTED)
            throw new IllegalArgumentException("Invalid graph evolution status");
    }

    /** 宿主可用确切运行/scope/操作/内容身份关联原运行结果；此引用不含结果载荷。 */
    public Optional<ResultReference> resultReference() {
        return resultAvailable
                ? Optional.of(
                        new ResultReference(
                                sourceAttempt.node().runId(), scope, operationId, contentHash))
                : Optional.empty();
    }

    public Values toValues() {
        var attempt = sourceAttempt;
        var node = attempt.node();
        var data = new LinkedHashMap<String, Object>(eventMetadata().asMap());
        data.put("scope", scope);
        data.put(
                "sourceAttempt",
                Map.of(
                        "node",
                        Map.of(
                                "runId",
                                node.runId().toString(),
                                "path",
                                node.path(),
                                "nodeId",
                                node.nodeId(),
                                "iteration",
                                node.iteration(),
                                "generation",
                                node.generation()),
                        "id",
                        attempt.id().toString(),
                        "number",
                        attempt.number(),
                        "ownerEpoch",
                        attempt.ownerEpoch(),
                        "createdRevision",
                        attempt.createdRevision()));
        return merak.internal.JsonConfiguration.freeze(Values.copyOf(data));
    }

    /** RunEvent自身已携带sourceAttempt；元数据不再复制可能很长的scope路径。 */
    public Values eventMetadata() {
        var data = new LinkedHashMap<String, Object>();
        data.put("sequence", sequence);
        data.put("operationId", operationId);
        data.put("mode", mode.name());
        data.put("proposalHash", proposalHash);
        data.put("contentHash", contentHash);
        data.put("policyHash", policyHash);
        data.put("phase", phase.name());
        data.put("accepted", accepted);
        data.put("topologyRevision", topologyRevision);
        data.put("resultAvailable", resultAvailable);
        data.put("reason", reason.map(Enum::name).stream().toList());
        return Values.copyOf(data);
    }
}

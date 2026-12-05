package merak.api;

import merak.graph.GraphDocument;
import merak.graph.GraphPatch;
import merak.internal.ExpansionValues;
import java.util.Objects;

/** Explicit structural proposal. Owner/attempt identity is supplied by the runtime, not this data. */
public record GraphEvolutionRequest(
        String operationId,
        GraphEvolutionMode mode,
        long expectedTopologyRevision,
        GraphDocument document,
        Values parameters,
        GraphPatch patch,
        java.util.UUID holdId,
        FailurePolicy failurePolicy,
        java.time.Instant admissionDeadline) {
    /** RETURN_OUTCOME reports ordinary failures; budget, permission, deadline and cancellation failures still fail the source node. */
    public enum FailurePolicy {
        FAIL_NODE,
        RETURN_OUTCOME
    }

    public GraphEvolutionRequest(
            String operationId,
            GraphEvolutionMode mode,
            long expectedTopologyRevision,
            GraphDocument document,
            Values parameters,
            GraphPatch patch,
            java.util.UUID holdId,
            FailurePolicy failurePolicy) {
        this(
                operationId,
                mode,
                expectedTopologyRevision,
                document,
                parameters,
                patch,
                holdId,
                failurePolicy,
                null);
    }

    public GraphEvolutionRequest(
            String operationId,
            GraphEvolutionMode mode,
            long expectedTopologyRevision,
            GraphDocument document,
            Values parameters,
            GraphPatch patch,
            java.util.UUID holdId) {
        this(
                operationId,
                mode,
                expectedTopologyRevision,
                document,
                parameters,
                patch,
                holdId,
                FailurePolicy.FAIL_NODE);
    }

    public GraphEvolutionRequest(
            String operationId,
            GraphEvolutionMode mode,
            long expectedTopologyRevision,
            GraphDocument document,
            Values parameters,
            GraphPatch patch) {
        this(operationId, mode, expectedTopologyRevision, document, parameters, patch, null);
    }

    public GraphEvolutionRequest(
            String operationId,
            GraphEvolutionMode mode,
            long expectedTopologyRevision,
            GraphDocument document,
            Values parameters) {
        this(operationId, mode, expectedTopologyRevision, document, parameters, null);
    }

    public GraphEvolutionRequest {
        if (operationId == null
                || operationId.length() > 256
                || !operationId.matches("[A-Za-z0-9_.-]+"))
            throw new IllegalArgumentException("Invalid graph operation id");
        Objects.requireNonNull(mode, "mode");
        Objects.requireNonNull(failurePolicy, "failurePolicy");
        if (mode == GraphEvolutionMode.PATCH_SCOPE
                ? patch == null || document != null
                : document == null || patch != null)
            throw new IllegalArgumentException(
                    "Exactly one graph document or patch is required for its mode");
        if (expectedTopologyRevision < 0)
            throw new IllegalArgumentException("Negative topology revision");
        parameters = ExpansionValues.freeze(Objects.requireNonNull(parameters, "parameters"));
        if (mode == GraphEvolutionMode.PATCH_SCOPE
                && (parameters.size() != 0 || parameters.defaultValue() != null))
            throw new IllegalArgumentException("Patch cannot replace scope parameters");
        if (holdId != null && mode != GraphEvolutionMode.PATCH_SCOPE)
            throw new IllegalArgumentException("Only a scope patch can consume a hold");
    }

    public String contentHash() {
        return patch == null ? document.contentHash() : patch.contentHash();
    }

    /** Binds the complete proposal, including execution mode, revision and typed parameters. */
    public String proposalHash() {
        var data = new java.util.LinkedHashMap<String, Object>();
        data.put("formatVersion", 1);
        data.put("operationId", operationId);
        data.put("mode", mode.name());
        data.put("expectedTopologyRevision", expectedTopologyRevision);
        data.put("contentHash", contentHash());
        var values = new java.util.LinkedHashMap<String, Object>();
        values.put("named", parameters.asMap());
        values.put(
                "default",
                parameters.defaultValue() == null
                        ? java.util.List.of()
                        : java.util.List.of(parameters.defaultValue()));
        data.put("parameters", values);
        if (holdId != null) data.put("holdId", holdId.toString());
        if (failurePolicy != FailurePolicy.FAIL_NODE)
            data.put("failurePolicy", failurePolicy.name());
        if (admissionDeadline != null) data.put("admissionDeadline", admissionDeadline.toString());
        return merak.internal.JsonConfiguration.fingerprint(Values.copyOf(data));
    }

    public GraphEvolutionRequest withFailurePolicy(FailurePolicy policy) {
        return new GraphEvolutionRequest(
                operationId,
                mode,
                expectedTopologyRevision,
                document,
                parameters,
                patch,
                holdId,
                policy,
                admissionDeadline);
    }

    /** 宿主设定结构接纳的最晚时刻；已接纳图仍按原运行期限执行。 */
    public GraphEvolutionRequest withAdmissionDeadline(java.time.Instant deadline) {
        return new GraphEvolutionRequest(
                operationId,
                mode,
                expectedTopologyRevision,
                document,
                parameters,
                patch,
                holdId,
                failurePolicy,
                Objects.requireNonNull(deadline));
    }

    public int documentBytes() {
        return patch == null ? document.documentBytes() : patch.documentBytes();
    }

    public static GraphEvolutionRequest patch(
            String operationId, long expectedTopologyRevision, GraphPatch patch) {
        return new GraphEvolutionRequest(
                operationId,
                GraphEvolutionMode.PATCH_SCOPE,
                expectedTopologyRevision,
                null,
                Values.empty(),
                patch);
    }

    public static GraphEvolutionRequest patch(
            String operationId, PreparedEvolution prepared, GraphPatch patch) {
        Objects.requireNonNull(prepared);
        return new GraphEvolutionRequest(
                operationId,
                GraphEvolutionMode.PATCH_SCOPE,
                prepared.topologyRevision(),
                null,
                Values.empty(),
                patch,
                prepared.leaseId());
    }

    public static GraphEvolutionRequest subgraph(
            String operationId, GraphDocument document, Values parameters) {
        return new GraphEvolutionRequest(
                operationId, GraphEvolutionMode.EXECUTE_SUBGRAPH, 0, document, parameters);
    }

    public static GraphEvolutionRequest rewriteSelf(
            String operationId, GraphDocument document, Values parameters) {
        return new GraphEvolutionRequest(
                operationId, GraphEvolutionMode.REWRITE_SELF, 0, document, parameters);
    }

    public static GraphEvolutionRequest continueWith(
            String operationId, GraphDocument document, Values parameters) {
        return new GraphEvolutionRequest(
                operationId, GraphEvolutionMode.CONTINUE_WITH_GRAPH, 0, document, parameters);
    }
}

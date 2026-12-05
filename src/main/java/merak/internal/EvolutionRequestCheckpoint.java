package merak.internal;

import merak.api.*;
import merak.graph.*;
import java.util.*;
import static merak.internal.CheckpointValues.*;

/** 持久请求包含原参数默认槽、hold及绝对接纳期限，不借用模型动作格式。 */
final class EvolutionRequestCheckpoint {
    private EvolutionRequestCheckpoint() {}

    static Map<String, Object> encode(GraphEvolutionRequest request) {
        var data = new LinkedHashMap<String, Object>();
        data.put("formatVersion", 1);
        data.put("operationId", request.operationId());
        data.put("mode", request.mode().name());
        data.put("expectedTopologyRevision", request.expectedTopologyRevision());
        data.put("parameters", ExpansionValues.document(request.parameters()));
        data.put(
                request.patch() == null ? "document" : "patch",
                request.patch() == null
                        ? request.document().toValues().asMap()
                        : request.patch().toValues().asMap());
        data.put(
                "holdId",
                Optional.ofNullable(request.holdId()).map(UUID::toString).stream().toList());
        data.put("failurePolicy", request.failurePolicy().name());
        data.put(
                "admissionDeadline",
                Optional.ofNullable(request.admissionDeadline())
                        .map(java.time.Instant::toString)
                        .stream()
                        .toList());
        return data;
    }

    static GraphEvolutionRequest decode(Object raw) {
        var data = object(raw);
        var mode = GraphEvolutionMode.valueOf(text(data, "mode"));
        boolean patch = mode == GraphEvolutionMode.PATCH_SCOPE;
        fields(
                data,
                "formatVersion",
                "operationId",
                "mode",
                "expectedTopologyRevision",
                "parameters",
                patch ? "patch" : "document",
                "holdId",
                "failurePolicy",
                "admissionDeadline");
        if (number(data, "formatVersion") != 1)
            throw invalid(InvalidCheckpointException.Reason.DATA);
        var holds = list(data, "holdId");
        var deadlines = list(data, "admissionDeadline");
        if (holds.size() > 1 || deadlines.size() > 1)
            throw invalid(InvalidCheckpointException.Reason.DATA);
        return new GraphEvolutionRequest(
                text(data, "operationId"),
                mode,
                number(data, "expectedTopologyRevision"),
                patch ? null : GraphDocument.fromValues(object(get(data, "document"))),
                ExpansionValues.fromDocument(get(data, "parameters")),
                patch ? GraphPatch.of(object(get(data, "patch"))) : null,
                holds.isEmpty() ? null : UUID.fromString((String) holds.get(0)),
                GraphEvolutionRequest.FailurePolicy.valueOf(text(data, "failurePolicy")),
                deadlines.isEmpty() ? null : java.time.Instant.parse((String) deadlines.get(0)));
    }
}

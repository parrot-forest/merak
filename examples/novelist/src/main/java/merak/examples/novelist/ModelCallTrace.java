package merak.examples.novelist;

import com.fasterxml.jackson.databind.node.ObjectNode;
import merak.agent.ModelRequest;
import merak.agent.ModelResponse;

import java.time.Instant;
import java.util.UUID;

/** 有界请求计时，只记录元数据，不记录凭证、提示词、正文或隐藏推理。 */
final class ModelCallTrace {
    private final ProjectStore.Project project;
    private final ObjectNode row;
    private final long started = System.nanoTime();

    ModelCallTrace(
            ProjectStore.Project project, Role role, ModelRequest request, String operationKey) {
        this.project = project;
        synchronized (project) {
            var trace = project.data.withArray("modelTrace");
            row = trace.addObject();
            row.put("id", UUID.randomUUID().toString());
            row.put("role", role.name().toLowerCase(java.util.Locale.ROOT));
            row.put("operationKey", operationKey);
            row.put("startedAt", Instant.now().toString());
            row.put("status", "requested");
            row.put("turn", request.usage().modelCalls());
            row.put("contextMessages", request.context().size());
            row.put("reservedTokens", request.reservedTokens());
            for (var message : request.context()) {
                Object story = message.content().get("story").orElse(null);
                if (story instanceof java.util.Map<?, ?> fields
                        && fields.get("round") instanceof Number round) {
                    row.put("round", round.intValue());
                }
            }
            while (trace.size() > 256) {
                trace.remove(0);
            }
        }
    }

    void finish(ModelResponse response, Throwable error, boolean dispatched) {
        synchronized (project) {
            row.put("elapsedNanos", System.nanoTime() - started);
            row.put("finishedAt", Instant.now().toString());
            row.put(
                    "status",
                    error == null ? "completed" : dispatched ? "uncertain" : "notDispatched");
            if (response != null) {
                row.put("inputTokens", response.usage().inputTokens());
                row.put("outputTokens", response.usage().outputTokens());
                row.put("action", response.action().getClass().getSimpleName());
            }
            if (error != null) {
                row.put("errorType", error.getClass().getSimpleName());
            }
        }
    }
}

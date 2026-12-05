package merak.api;

import merak.internal.ExpansionValues;
import merak.internal.JsonConfiguration;
import java.util.*;

/** Explicit operation outcome; an error receipt never claims the generated graph succeeded. */
public record GraphEvolutionResult(
        String operationId,
        GraphEvolutionMode mode,
        String documentHash,
        Values outputs,
        Values result,
        Status status,
        Optional<GraphEvolutionException.Reason> failureReason) {
    public enum Status {
        COMPLETED,
        REJECTED,
        EXECUTION_FAILED
    }

    public GraphEvolutionResult(
            String operationId,
            GraphEvolutionMode mode,
            String documentHash,
            Values outputs,
            Values result) {
        this(operationId, mode, documentHash, outputs, result, Status.COMPLETED, Optional.empty());
    }

    public static final String OUTPUT_KEY = "graphEvolution";

    public GraphEvolutionResult {
        if (operationId == null
                || !operationId.matches("[A-Za-z0-9_.-]{1,256}")
                || documentHash == null
                || !documentHash.matches("[a-f0-9]{64}"))
            throw new IllegalArgumentException("Invalid graph evolution result identity");
        Objects.requireNonNull(mode);
        outputs = JsonConfiguration.freeze(outputs);
        result = ExpansionValues.freeze(result);
        Objects.requireNonNull(status);
        Objects.requireNonNull(failureReason);
        if ((status == Status.COMPLETED) != failureReason.isEmpty()
                || status != Status.COMPLETED
                        && (outputs.size() != 0
                                || result.size() != 0
                                || result.defaultValue() != null))
            throw new IllegalArgumentException("Invalid graph error outcome");
    }

    public boolean succeeded() {
        return status == Status.COMPLETED;
    }

    public static GraphEvolutionResult failed(
            GraphEvolutionRequest request,
            boolean accepted,
            GraphEvolutionException.Reason reason) {
        return new GraphEvolutionResult(
                request.operationId(),
                request.mode(),
                request.contentHash(),
                Values.empty(),
                Values.empty(),
                accepted ? Status.EXECUTION_FAILED : Status.REJECTED,
                Optional.of(reason));
    }

    public Values toValues() {
        var row = new LinkedHashMap<String, Object>();
        row.put("formatVersion", succeeded() ? 1 : 2);
        row.put("operationId", operationId);
        row.put("mode", mode.name());
        row.put("documentHash", documentHash);
        row.put("outputs", outputs.asMap());
        row.put("result", ExpansionValues.document(result));
        if (!succeeded()) {
            row.put("status", status.name());
            row.put("failureReason", failureReason.orElseThrow().name());
        }
        return Values.of(OUTPUT_KEY, JsonConfiguration.freeze(Values.copyOf(row)).asMap());
    }

    public static GraphEvolutionResult from(Values output) {
        var raw =
                output.get(OUTPUT_KEY)
                        .orElseThrow(
                                () ->
                                        new IllegalArgumentException(
                                                "Missing graph evolution result"));
        if (!(raw instanceof Map<?, ?> row))
            throw new IllegalArgumentException("Invalid graph evolution result");
        boolean error = Integer.valueOf(2).equals(row.get("formatVersion"));
        if ((!error && !Integer.valueOf(1).equals(row.get("formatVersion")))
                || !row.keySet()
                        .equals(
                                error
                                        ? Set.of(
                                                "formatVersion",
                                                "operationId",
                                                "mode",
                                                "documentHash",
                                                "outputs",
                                                "result",
                                                "status",
                                                "failureReason")
                                        : Set.of(
                                                "formatVersion",
                                                "operationId",
                                                "mode",
                                                "documentHash",
                                                "outputs",
                                                "result"))
                || !(row.get("outputs") instanceof Map<?, ?>))
            throw new IllegalArgumentException("Invalid graph evolution result");
        @SuppressWarnings("unchecked")
        var outputs = (Map<String, Object>) row.get("outputs");
        var status = error ? Status.valueOf(text(row, "status")) : Status.COMPLETED;
        if (error && status == Status.COMPLETED)
            throw new IllegalArgumentException("Noncanonical graph outcome");
        return new GraphEvolutionResult(
                text(row, "operationId"),
                GraphEvolutionMode.valueOf(text(row, "mode")),
                text(row, "documentHash"),
                Values.copyOf(outputs),
                ExpansionValues.fromDocument(row.get("result")),
                status,
                error
                        ? Optional.of(
                                GraphEvolutionException.Reason.valueOf(text(row, "failureReason")))
                        : Optional.empty());
    }

    private static String text(Map<?, ?> data, String name) {
        if (!(data.get(name) instanceof String value))
            throw new IllegalArgumentException("Invalid graph result field");
        return value;
    }
}

package merak.agent;

import merak.api.Values;
import merak.internal.JsonConfiguration;
import java.math.BigInteger;
import java.util.*;

final class AgentDocuments {
    private AgentDocuments() {}

    static Values object(Object raw) {
        if (!(raw instanceof Map<?, ?> map))
            throw new IllegalArgumentException("Expected Agent object document");
        var values = new LinkedHashMap<String, Object>();
        for (var entry : map.entrySet()) {
            if (!(entry.getKey() instanceof String key) || entry.getValue() == null)
                throw new IllegalArgumentException("Invalid Agent object field");
            values.put(key, entry.getValue());
        }
        return JsonConfiguration.freeze(Values.copyOf(values));
    }

    static BigInteger integer(Object raw) {
        if (raw instanceof BigInteger number) return number;
        if (raw instanceof Byte
                || raw instanceof Short
                || raw instanceof Integer
                || raw instanceof Long) return BigInteger.valueOf(((Number) raw).longValue());
        throw new IllegalArgumentException("Expected bounded Agent integer");
    }

    static void fields(Values values, String... fields) {
        if (!values.asMap().keySet().equals(Set.of(fields)))
            throw new IllegalArgumentException("Invalid Agent document fields");
    }

    static Map<String, Object> usage(AgentUsage usage) {
        return Map.of(
                "modelCalls",
                usage.modelCalls(),
                "toolCalls",
                usage.toolCalls(),
                "inFlightRequests",
                usage.inFlightRequests(),
                "uncertainRequests",
                usage.uncertainRequests(),
                "spentTokens",
                usage.spentTokens(),
                "spentEstimatedCostMicros",
                usage.spentEstimatedCostMicros(),
                "reservedTokens",
                usage.reservedTokens(),
                "reservedEstimatedCostMicros",
                usage.reservedEstimatedCostMicros(),
                "sealed",
                usage.sealed());
    }

    static AgentUsage usage(Object raw) {
        var values = object(raw);
        fields(
                values,
                "modelCalls",
                "toolCalls",
                "inFlightRequests",
                "uncertainRequests",
                "spentTokens",
                "spentEstimatedCostMicros",
                "reservedTokens",
                "reservedEstimatedCostMicros",
                "sealed");
        return new AgentUsage(
                integer(values.get("modelCalls").orElseThrow()).intValueExact(),
                integer(values.get("toolCalls").orElseThrow()).intValueExact(),
                integer(values.get("inFlightRequests").orElseThrow()).intValueExact(),
                integer(values.get("uncertainRequests").orElseThrow()).intValueExact(),
                integer(values.get("spentTokens").orElseThrow()),
                integer(values.get("spentEstimatedCostMicros").orElseThrow()),
                integer(values.get("reservedTokens").orElseThrow()),
                integer(values.get("reservedEstimatedCostMicros").orElseThrow()),
                values.require("sealed", Boolean.class));
    }
}

package merak.graph;

import merak.api.Values;
import java.util.*;

/** Frozen contracts needed to compare a generated graph with the host during recovery. */
public record GraphBindingManifest(
        String documentHash,
        String definitionHash,
        String handlerVersion,
        String policyHash,
        List<TaskContract> tasks,
        List<GraphReference> graphs) {
    public record TaskContract(
            TaskReference reference,
            String configurationSchemaHash,
            TaskDescriptor.Effect effect,
            TaskDescriptor.Recovery recovery,
            TaskDescriptor.StopContract stopContract,
            String compositionHash) {
        public TaskContract(
                TaskReference reference,
                String configurationSchemaHash,
                TaskDescriptor.Effect effect,
                TaskDescriptor.Recovery recovery,
                TaskDescriptor.StopContract stopContract) {
            this(reference, configurationSchemaHash, effect, recovery, stopContract, "");
        }

        public TaskContract(
                TaskReference reference,
                String configurationSchemaHash,
                TaskDescriptor.Effect effect,
                TaskDescriptor.Recovery recovery) {
            this(
                    reference,
                    configurationSchemaHash,
                    effect,
                    recovery,
                    TaskDescriptor.StopContract.NONE);
        }

        public TaskContract {
            Objects.requireNonNull(reference);
            hash(configurationSchemaHash);
            Objects.requireNonNull(effect);
            Objects.requireNonNull(recovery);
            Objects.requireNonNull(stopContract);
            Objects.requireNonNull(compositionHash);
            if (!compositionHash.isEmpty()) hash(compositionHash);
            if (stopContract != TaskDescriptor.StopContract.NONE
                    && effect != TaskDescriptor.Effect.WRITE)
                throw new IllegalArgumentException("Invalid write stop contract");
        }
    }

    public GraphBindingManifest {
        hash(documentHash);
        hash(definitionHash);
        TaskReference.requireName(handlerVersion, "handlerVersion");
        hash(policyHash);
        tasks = List.copyOf(tasks);
        graphs = List.copyOf(graphs);
        if (new HashSet<>(tasks.stream().map(TaskContract::reference).toList()).size()
                        != tasks.size()
                || new HashSet<>(graphs).size() != graphs.size())
            throw new IllegalArgumentException("Duplicate graph manifest binding");
    }

    private static void hash(String value) {
        if (value == null || !value.matches("[a-f0-9]{64}"))
            throw new IllegalArgumentException("Invalid manifest digest");
    }

    public Values toValues() {
        var data = new LinkedHashMap<String, Object>();
        int format =
                tasks.stream().anyMatch(task -> !task.compositionHash().isEmpty())
                        ? 3
                        : tasks.stream()
                                        .anyMatch(
                                                task ->
                                                        task.stopContract()
                                                                != TaskDescriptor.StopContract.NONE)
                                ? 2
                                : 1;
        data.put("formatVersion", format);
        data.put("documentHash", documentHash);
        data.put("definitionHash", definitionHash);
        data.put("handlerVersion", handlerVersion);
        data.put("policyHash", policyHash);
        data.put(
                "tasks",
                tasks.stream()
                        .map(
                                task -> {
                                    var row = new LinkedHashMap<String, Object>();
                                    row.put("type", task.reference().type());
                                    row.put("version", task.reference().version());
                                    row.put(
                                            "configurationSchemaHash",
                                            task.configurationSchemaHash());
                                    row.put("effect", task.effect().name());
                                    row.put("recovery", task.recovery().name());
                                    if (format >= 2)
                                        row.put("stopContract", task.stopContract().name());
                                    if (format == 3)
                                        row.put("compositionHash", task.compositionHash());
                                    return row;
                                })
                        .toList());
        data.put(
                "graphs",
                graphs.stream()
                        .map(
                                graph -> {
                                    var row = new LinkedHashMap<String, Object>();
                                    row.put("graphId", graph.graphId());
                                    row.put("graphVersion", graph.graphVersion());
                                    row.put("schemaVersion", graph.schemaVersion());
                                    row.put("definitionHash", graph.definitionHash());
                                    row.put("handlerVersion", graph.handlerVersion());
                                    return row;
                                })
                        .toList());
        return merak.internal.JsonConfiguration.freeze(Values.copyOf(data));
    }

    public static GraphBindingManifest fromValues(Values raw) {
        var values = merak.internal.JsonConfiguration.freeze(raw);
        var format = values.get("formatVersion").orElse(null);
        if (!values.asMap()
                        .keySet()
                        .equals(
                                Set.of(
                                        "formatVersion",
                                        "documentHash",
                                        "definitionHash",
                                        "handlerVersion",
                                        "policyHash",
                                        "tasks",
                                        "graphs"))
                || !Integer.valueOf(1).equals(format)
                        && !Integer.valueOf(2).equals(format)
                        && !Integer.valueOf(3).equals(format))
            throw new IllegalArgumentException("Invalid graph manifest");
        var tasks = new ArrayList<TaskContract>();
        for (var item : values.require("tasks", List.class)) {
            var row =
                    object(
                            item,
                            Integer.valueOf(3).equals(format)
                                    ? Set.of(
                                            "type",
                                            "version",
                                            "configurationSchemaHash",
                                            "effect",
                                            "recovery",
                                            "stopContract",
                                            "compositionHash")
                                    : Integer.valueOf(2).equals(format)
                                            ? Set.of(
                                                    "type",
                                                    "version",
                                                    "configurationSchemaHash",
                                                    "effect",
                                                    "recovery",
                                                    "stopContract")
                                            : Set.of(
                                                    "type",
                                                    "version",
                                                    "configurationSchemaHash",
                                                    "effect",
                                                    "recovery"));
            tasks.add(
                    new TaskContract(
                            new TaskReference(text(row, "type"), text(row, "version")),
                            text(row, "configurationSchemaHash"),
                            TaskDescriptor.Effect.valueOf(text(row, "effect")),
                            TaskDescriptor.Recovery.valueOf(text(row, "recovery")),
                            !Integer.valueOf(1).equals(format)
                                    ? TaskDescriptor.StopContract.valueOf(text(row, "stopContract"))
                                    : TaskDescriptor.StopContract.NONE,
                            Integer.valueOf(3).equals(format) ? text(row, "compositionHash") : ""));
        }
        var graphs = new ArrayList<GraphReference>();
        for (var item : values.require("graphs", List.class)) {
            var row =
                    object(
                            item,
                            Set.of(
                                    "graphId",
                                    "graphVersion",
                                    "schemaVersion",
                                    "definitionHash",
                                    "handlerVersion"));
            if (!(row.get("schemaVersion") instanceof Integer version))
                throw new IllegalArgumentException("Invalid graph schema version");
            graphs.add(
                    new GraphReference(
                            text(row, "graphId"),
                            text(row, "graphVersion"),
                            version,
                            text(row, "definitionHash"),
                            text(row, "handlerVersion")));
        }
        return new GraphBindingManifest(
                values.require("documentHash", String.class),
                values.require("definitionHash", String.class),
                values.require("handlerVersion", String.class),
                values.require("policyHash", String.class),
                tasks,
                graphs);
    }

    private static Map<?, ?> object(Object value, Set<String> fields) {
        if (!(value instanceof Map<?, ?> map) || !map.keySet().equals(fields))
            throw new IllegalArgumentException("Invalid graph manifest row");
        return map;
    }

    private static String text(Map<?, ?> row, String name) {
        if (!(row.get(name) instanceof String text))
            throw new IllegalArgumentException("Invalid graph manifest field");
        return text;
    }
}

package merak.store;

import merak.api.*;
import merak.graph.*;
import java.time.Instant;
import java.security.*;
import java.util.*;

/** JDBC与归档共用的封闭运行数据合同；不解析任务工厂或任意Java类型。 */
final class RunDocuments {
    private RunDocuments() {}

    static Values document(StoredRun run) {
        var graph = run.graph();
        return Values.copyOf(
                Map.of(
                        "formatVersion",
                        1,
                        "graph",
                        Map.of(
                                "id",
                                graph.graphId(),
                                "version",
                                graph.graphVersion(),
                                "schema",
                                graph.schemaVersion(),
                                "hash",
                                graph.definitionHash(),
                                "handler",
                                graph.handlerVersion()),
                        "codec",
                        Map.of("type", run.codec().type(), "version", run.codec().version()),
                        "createdAt",
                        run.createdAt().toString(),
                        "deadline",
                        run.deadline().map(Instant::toString).stream().toList(),
                        "state",
                        run.state().name(),
                        "suspended",
                        run.suspended(),
                        "checkpoint",
                        run.checkpoint().asMap()));
    }

    static StoredRun parse(UUID id, long revision, long epoch, Values data) {
        try {
            if (!data.asMap()
                            .keySet()
                            .equals(
                                    Set.of(
                                            "formatVersion",
                                            "graph",
                                            "codec",
                                            "createdAt",
                                            "deadline",
                                            "state",
                                            "suspended",
                                            "checkpoint"))
                    || data.require("formatVersion", Integer.class) != 1) throw corrupt();
            var graph = object(data.get("graph").orElseThrow());
            var codec = object(data.get("codec").orElseThrow());
            var deadline = data.require("deadline", List.class);
            if (!graph.asMap().keySet().equals(Set.of("id", "version", "schema", "hash", "handler"))
                    || !codec.asMap().keySet().equals(Set.of("type", "version"))
                    || deadline.size() > 1) throw corrupt();
            return new StoredRun(
                    id,
                    revision,
                    epoch,
                    new GraphReference(
                            graph.require("id", String.class),
                            graph.require("version", String.class),
                            graph.require("schema", Integer.class),
                            graph.require("hash", String.class),
                            graph.require("handler", String.class)),
                    new TaskReference(
                            codec.require("type", String.class),
                            codec.require("version", String.class)),
                    Instant.parse(data.require("createdAt", String.class)),
                    deadline.isEmpty()
                            ? Optional.empty()
                            : Optional.of(Instant.parse((String) deadline.get(0))),
                    RunState.valueOf(data.require("state", String.class)),
                    data.require("suspended", Boolean.class),
                    object(data.get("checkpoint").orElseThrow()));
        } catch (IllegalArgumentException
                | ClassCastException
                | NoSuchElementException
                | java.time.DateTimeException failure) {
            throw corrupt();
        }
    }

    static Values object(Object raw) {
        if (!(raw instanceof Map<?, ?> map)) throw corrupt();
        var data = new LinkedHashMap<String, Object>();
        map.forEach(
                (key, value) -> {
                    if (!(key instanceof String)) throw corrupt();
                    data.put((String) key, value);
                });
        return Values.copyOf(data);
    }

    static String hash(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    static RunStoreException corrupt() {
        return new RunStoreException(RunStoreException.Code.CORRUPT_DATA);
    }
}

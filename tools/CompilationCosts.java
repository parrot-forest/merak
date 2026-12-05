package merak.internal;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.management.ThreadMXBean;
import merak.api.*;
import merak.graph.*;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

/** 单线程纯定义/协调状态测量，不包含Actor、业务执行、网络或持久存储。 */
public final class CompilationCosts {
    private static final ThreadMXBean THREADS = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    private static final AtomicInteger FACTORIES = new AtomicInteger();
    private static volatile long sink;
    private static final int REPEATS = 3;
    private static final int HASH_CALLS = 10;
    private static final TaskRegistry TASKS =
            new TaskRegistry()
                    .registerVersion(
                            TaskDescriptor.inMemory("never", "1"),
                            config -> {
                                FACTORIES.incrementAndGet();
                                throw new AssertionError("Benchmark called a business factory");
                            });
    private static final TaskBinding TASK =
            TASKS.bind(new TaskReference("never", "1"), Values.of("config", 1));

    private static ActorAgentGraph graph(String shape, int requested) {
        int count = shape.equals("diamond") ? 1 + 3 * ((requested - 1) / 3) : requested;
        var builder = ActorAgentGraph.builder();
        if (shape.equals("reverse-wide")) {
            for (int i = 1; i < count; i++) builder.node("n" + i, List.of("n0"), TASK);
            return builder.node("n0", List.of(), TASK).build();
        }
        for (int i = 0; i < count; i++) {
            List<String> inputs;
            if (i == 0) inputs = List.of();
            else if (shape.equals("wide")) inputs = List.of("n0");
            else if (shape.equals("diamond") && i % 3 == 2) inputs = List.of("n" + (i - 2));
            else if (shape.equals("diamond") && i % 3 == 0)
                inputs = List.of("n" + (i - 2), "n" + (i - 1));
            else inputs = List.of("n" + (i - 1));
            builder.node("n" + i, inputs, TASK);
        }
        return builder.build();
    }

    private static long expectedMemberships(String shape, int count) {
        if (shape.equals("wide") || shape.equals("reverse-wide")) return count - 1;
        if (shape.equals("chain")) return (long) count * (count - 1) / 2;
        long layers = (count - 1) / 3;
        return 9 * layers * (layers + 1) / 2 - 4 * layers;
    }

    private static long queryAll(ActorAgentGraph graph, String shape) {
        long count = 0;
        for (String id : graph.nodes().keySet()) count += graph.ancestors(id).size();
        if (count != expectedMemberships(shape, graph.nodes().size()))
            throw new AssertionError("Wrong ancestor membership count");
        return count;
    }

    private static int lastAncestor(String shape, String node, int size) {
        int index = Integer.parseInt(node.substring(1));
        if (index == 0) return -1;
        if (shape.equals("wide")) return 0;
        if (shape.equals("reverse-wide")) return size - 1;
        if (shape.equals("diamond") && index % 3 == 2) return index - 2;
        return index - 1;
    }

    private static long coordinate(
            ActorAgentGraph graph, String shape, String mode, Values[] results) {
        var coordinator = new ExecutionCoordinator(graph);
        long count = 0;
        while (!coordinator.isFinished()) {
            var ready = coordinator.takeReady(1, 1);
            if (ready.size() != 1) throw new AssertionError("Coordinator stalled");
            var activation = ready.get(0);
            String id = activation.node().id();
            int ancestor = lastAncestor(shape, id, graph.nodes().size());
            var inherited = activation.inherited();
            if (ancestor < 0 || mode.equals("empty")) {
                if (inherited.size() != 0 || inherited.defaultValue() != null)
                    throw new AssertionError("Unexpected inherited result");
            } else {
                int expected = mode.equals("root-only") ? 100 : ancestor;
                if (inherited.require("shared", Integer.class) != expected || inherited.size() != 1)
                    throw new AssertionError("Wrong inherited merge");
            }
            var transition =
                    coordinator.complete(
                            UUID.randomUUID(),
                            activation.attempt(),
                            Values.empty(),
                            results[graph.plan().nodes().get(id).declarationIndex()],
                            null);
            if (!transition.accepted()) throw new AssertionError("Completion was rejected");
            if (transition.terminal().isPresent()) {
                var terminal = transition.terminal().orElseThrow();
                if (terminal.status() != MerakJobResult.Status.SUCCEEDED
                        || terminal.outputs().size() != graph.nodes().size())
                    throw new AssertionError("Wrong terminal state");
                if (mode.equals("empty")) {
                    if (terminal.result().size() != 0)
                        throw new AssertionError("Unexpected terminal result");
                } else if (terminal.result().require("shared", Integer.class)
                        != (mode.equals("root-only") ? 100 : graph.nodes().size() - 1))
                    throw new AssertionError("Wrong terminal merge");
            }
            count++;
        }
        if (count != graph.nodes().size()) throw new AssertionError("Wrong completed node count");
        return count;
    }

    private static long hashes(GraphPlan plan, String[] versions) {
        long count = 0;
        for (String version : versions) {
            String hash = plan.definitionHash(version);
            if (hash.length() != 64) throw new AssertionError("Wrong definition hash");
            count += hash.hashCode();
        }
        return count;
    }

    private interface Operation {
        long run();
    }

    private static Map<String, Object> measure(
            String operation, String shape, int nodes, int calls, Operation action) {
        action.run();
        action.run();
        var samples = new ArrayList<Map<String, Object>>();
        for (int repeat = 0; repeat < REPEATS; repeat++) {
            long allocated = THREADS.getCurrentThreadAllocatedBytes();
            long cpu = THREADS.getCurrentThreadCpuTime();
            long start = System.nanoTime();
            long checksum = action.run();
            long elapsed = System.nanoTime() - start;
            long cpuNanos = THREADS.getCurrentThreadCpuTime() - cpu,
                    bytes = THREADS.getCurrentThreadAllocatedBytes() - allocated;
            sink = checksum;
            samples.add(
                    Map.of(
                            "repeat",
                            repeat,
                            "elapsed_ns",
                            elapsed,
                            "cpu_ns",
                            cpuNanos,
                            "allocated_bytes",
                            bytes,
                            "checksum",
                            checksum,
                            "nanos_per_call",
                            elapsed / (double) calls,
                            "bytes_per_call",
                            bytes / (double) calls));
        }
        return Map.of(
                "operation",
                operation,
                "shape",
                shape,
                "nodes",
                nodes,
                "calls_per_sample",
                calls,
                "samples",
                samples);
    }

    public static void main(String[] arguments) throws Exception {
        var output = Path.of(arguments[0]);
        Files.createDirectory(output);
        THREADS.setThreadAllocatedMemoryEnabled(true);
        THREADS.setThreadCpuTimeEnabled(true);
        var rows = new ArrayList<Map<String, Object>>();
        var retained = new ArrayList<Map<String, Object>>();
        var report = new LinkedHashMap<String, Object>();
        report.put("success", false);
        report.put("measurements", rows);
        report.put("retained_heap", retained);
        report.put("jdk", System.getProperty("java.version"));
        report.put("os", System.getProperty("os.name"));
        report.put("architecture", System.getProperty("os.arch"));
        report.put("processors", Runtime.getRuntime().availableProcessors());
        report.put("max_heap_bytes", Runtime.getRuntime().maxMemory());
        report.put("repeats", REPEATS);
        report.put(
                "limits",
                List.of(
                        "纯查询、声明摘要与协调状态，不是端到端或生产吞吐",
                        "分配和CPU只计当前执行线程",
                        "循环内不强制GC；GC后堆是整个JVM近似，不是对象dominator大小",
                        "保留全部样本，三个repeat不视为三个独立JVM"));
        try {
            String[] shapes =
                    arguments.length > 1
                            ? arguments[1].split(",")
                            : new String[] {"chain", "wide", "reverse-wide", "diamond"};
            for (String shape : shapes) {
                for (int size : new int[] {128, 1024, 4096}) {
                    var graph = graph(shape, size);
                    int count = graph.nodes().size();
                    rows.add(
                            measure(
                                    "ancestors",
                                    shape,
                                    count,
                                    count,
                                    () -> queryAll(graph, shape)));
                    if (size == 1024)
                        for (String mode : new String[] {"empty", "root-only", "collision"}) {
                            var results = new Values[count];
                            graph.plan()
                                    .nodes()
                                    .values()
                                    .forEach(
                                            node ->
                                                    results[node.declarationIndex()] =
                                                            mode.equals("empty")
                                                                            || mode.equals(
                                                                                            "root-only")
                                                                                    && !node.id()
                                                                                            .equals(
                                                                                                    "n0")
                                                                    ? Values.empty()
                                                                    : Values.of(
                                                                            "shared",
                                                                            mode.equals("root-only")
                                                                                    ? 100
                                                                                    : node
                                                                                            .declarationIndex()));
                            rows.add(
                                    measure(
                                            "coordinator-" + mode,
                                            shape,
                                            count,
                                            count,
                                            () -> coordinate(graph, shape, mode, results)));
                        }
                    if (shape.equals("chain")) {
                        String[] same = new String[HASH_CALLS], churn = new String[HASH_CALLS];
                        java.util.Arrays.fill(same, "stable");
                        for (int i = 0; i < churn.length; i++) churn[i] = "handler-" + i;
                        rows.add(
                                measure(
                                        "hash-repeated",
                                        shape,
                                        count,
                                        HASH_CALLS,
                                        () -> hashes(graph.plan(), same)));
                        rows.add(
                                measure(
                                        "hash-churn",
                                        shape,
                                        count,
                                        HASH_CALLS,
                                        () -> hashes(graph.plan(), churn)));
                    }
                    System.gc();
                    long before = usedHeap();
                    var all = new ArrayList<List<String>>();
                    for (String id : graph.nodes().keySet()) all.add(graph.ancestors(id));
                    System.gc();
                    long after = usedHeap();
                    sink = all.size();
                    retained.add(
                            Map.of(
                                    "shape",
                                    shape,
                                    "nodes",
                                    count,
                                    "memberships",
                                    expectedMemberships(shape, count),
                                    "heap_before_query_results",
                                    before,
                                    "heap_with_all_query_results",
                                    after,
                                    "heap_delta",
                                    after - before));
                }
            }
            if (FACTORIES.get() != 0)
                throw new AssertionError("Business factory calls are not allowed");
            report.put("business_factory_calls", FACTORIES.get());
            report.put("success", true);
        } finally {
            new ObjectMapper()
                    .writerWithDefaultPrettyPrinter()
                    .writeValue(output.resolve("report.json").toFile(), report);
        }
    }

    private static long usedHeap() {
        return Runtime.getRuntime().totalMemory() - Runtime.getRuntime().freeMemory();
    }
}

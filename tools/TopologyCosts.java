package merak.internal;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.management.ThreadMXBean;
import merak.api.*;
import merak.graph.*;
import java.lang.management.ManagementFactory;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;

/** 协调初始化及首次拓扑查询成本；不执行任务，不包含Actor、存储和业务网络。 */
public final class TopologyCosts {
    private static final ThreadMXBean THREADS = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    private static final AtomicInteger FACTORIES = new AtomicInteger();
    private static volatile Object retained;
    private static final TaskReference REFERENCE = new TaskReference("topology.never", "1");
    private static final TaskRegistry TASKS =
            new TaskRegistry()
                    .registerVersion(
                            TaskDescriptor.inMemory(REFERENCE.type(), REFERENCE.version()),
                            configuration -> {
                                FACTORIES.incrementAndGet();
                                throw new AssertionError(
                                        "Probe must not invoke business factories");
                            });

    private static ActorAgentGraph graph(int size, boolean capable) {
        var builder = ActorAgentGraph.builder();
        var binding = TASKS.bind(REFERENCE, Values.empty());
        var policy = GraphEvolutionPolicy.builder(TASKS, "handlers.1").allowTask(REFERENCE).build();
        for (int i = 0; i < size; i++) {
            var dependencies = i == 0 ? List.<String>of() : List.of("n0");
            if (capable) builder.evolvingNode("n" + i, dependencies, policy, binding);
            else builder.node("n" + i, dependencies, binding);
        }
        return builder.build();
    }

    private static long initialize(ActorAgentGraph graph, boolean query, int calls) {
        long checksum = 0;
        for (int i = 0; i < calls; i++) {
            var state = new ExecutionCoordinator(graph);
            if (query) {
                var snapshot = state.index().topologySnapshot();
                if (snapshot.revision() != 0
                        || snapshot.active().size() != graph.nodes().size()
                        || !snapshot.retired().isEmpty())
                    throw new AssertionError("Invalid topology");
                checksum += snapshot.active().size();
                retained = snapshot;
            } else {
                checksum += state.graph().nodes().size();
                retained = state;
            }
        }
        return checksum;
    }

    public static void main(String[] args) throws Exception {
        var output = Path.of(args[0]);
        Files.createDirectory(output);
        THREADS.setThreadAllocatedMemoryEnabled(true);
        THREADS.setThreadCpuTimeEnabled(true);
        var rows = new ArrayList<Object>();
        var report = new LinkedHashMap<String, Object>();
        int warmupRounds = Integer.getInteger("merak.topology.warmupRounds", 5);
        int sampleRounds = Integer.getInteger("merak.topology.sampleRounds", 5);
        if (warmupRounds < 1 || warmupRounds > 1000)
            throw new IllegalArgumentException("Invalid warmup rounds");
        if (sampleRounds < 1 || sampleRounds > 1000)
            throw new IllegalArgumentException("Invalid sample rounds");
        report.put("warmup_rounds", warmupRounds);
        report.put("sample_rounds", sampleRounds);
        report.put("pid", ProcessHandle.current().pid());
        report.put(
                "jvm_started_at",
                ProcessHandle.current().info().startInstant().orElseThrow().toString());
        report.put(
                "loaded_jar",
                Path.of(
                                ExecutionCoordinator.class
                                        .getProtectionDomain()
                                        .getCodeSource()
                                        .getLocation()
                                        .toURI())
                        .toString());
        report.put("success", false);
        report.put("measurements", rows);
        report.put("jdk", System.getProperty("java.version"));
        report.put("os", System.getProperty("os.name"));
        report.put("architecture", System.getProperty("os.arch"));
        report.put("processors", Runtime.getRuntime().availableProcessors());
        report.put("max_heap_bytes", Runtime.getRuntime().maxMemory());
        report.put(
                "limits",
                List.of(
                        "纯协调初始化及首次query，不是端到端吞吐或生产容量",
                        "CPU/分配仅计当前线程，保留所有样本",
                        "同一进程的多个样本不是独立JVM；图预先构建，不计图编译"));
        try {
            for (int size : new int[] {1, 128, 1024})
                for (boolean capable : new boolean[] {false, true}) {
                    var graph = graph(size, capable);
                    int calls = size == 1 ? 1000 : 100;
                    for (boolean query : new boolean[] {false, true}) {
                        for (int warmup = 0; warmup < warmupRounds; warmup++)
                            initialize(graph, query, calls);
                        var samples = new ArrayList<Object>();
                        for (int repeat = 0; repeat < sampleRounds; repeat++) {
                            long uptime = ManagementFactory.getRuntimeMXBean().getUptime();
                            long bytes = THREADS.getCurrentThreadAllocatedBytes(),
                                    cpu = THREADS.getCurrentThreadCpuTime(),
                                    start = System.nanoTime();
                            long checksum = initialize(graph, query, calls);
                            long elapsed = System.nanoTime() - start;
                            long nanos = THREADS.getCurrentThreadCpuTime() - cpu,
                                    allocated = THREADS.getCurrentThreadAllocatedBytes() - bytes;
                            if (checksum != (long) size * calls)
                                throw new AssertionError("Wrong sample count");
                            samples.add(
                                    Map.of(
                                            "repeat",
                                            repeat,
                                            "jvm_uptime_ms",
                                            uptime,
                                            "elapsed_ns",
                                            elapsed,
                                            "cpu_ns",
                                            nanos,
                                            "allocated_bytes",
                                            allocated,
                                            "checksum",
                                            checksum,
                                            "cpu_ns_per_call",
                                            nanos / (double) calls,
                                            "bytes_per_call",
                                            allocated / (double) calls));
                        }
                        rows.add(
                                Map.of(
                                        "nodes",
                                        size,
                                        "capable",
                                        capable,
                                        "operation",
                                        query ? "initialize-first-query" : "initialize",
                                        "calls_per_sample",
                                        calls,
                                        "samples",
                                        samples));
                    }
                }
            if (FACTORIES.get() != 0) throw new AssertionError("Unexpected factory invocation");
            report.put("business_factory_calls", FACTORIES.get());
            report.put("success", true);
        } finally {
            new ObjectMapper()
                    .writerWithDefaultPrettyPrinter()
                    .writeValue(output.resolve("report.json").toFile(), report);
        }
    }
}

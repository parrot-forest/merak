import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.management.ThreadMXBean;
import merak.MerakConfigurator;
import merak.MerakEngine;
import merak.api.MerakJob;
import merak.api.MerakStrategyTask;
import merak.api.MerakTaskContext;
import merak.graph.ActorAgentGraph;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** 优化前后复用的端到端测量；原始样本保留，不把微基准等同生产容量。 */
public final class PerformanceBaseline {
    private static final ThreadMXBean THREADS = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    private static final java.lang.management.RuntimeMXBean VM =
            ManagementFactory.getRuntimeMXBean();
    private static final int WARMUP = Integer.getInteger("merak.performance.warmupRuns", 200);
    private static final int RUNS = 300;
    private static final int REPEATS = 5;

    public static final class Strategy extends MerakStrategyTask {
        @Override
        public boolean preMerakStrategyExecute(MerakTaskContext context) {
            return true;
        }

        @Override
        public void postMerakStrategyExecute(MerakTaskContext context) {}

        @Override
        public void merakStrategyExecute(MerakTaskContext context) {
            context.setOutput("value", 1);
            context.setResult("value", 1);
        }
    }

    private static ActorAgentGraph graph(String fixture) {
        ActorAgentGraph.Builder builder = ActorAgentGraph.builder();
        for (int index = 0; index < 8; index++) {
            List<String> inputs =
                    fixture.equals("wide") || index == 0 ? List.of() : List.of("n" + (index - 1));
            if (fixture.equals("strategy-chain")) builder.node("n" + index, inputs, Strategy::new);
            else
                builder.node(
                        "n" + index,
                        inputs,
                        () ->
                                context -> {
                                    context.setOutput("value", 1);
                                    context.setResult("value", 1);
                                });
        }
        return builder.build();
    }

    private static Map<Long, Long> allocations() {
        Map<Long, Long> values = new LinkedHashMap<>();
        for (long id : THREADS.getAllThreadIds()) {
            long bytes = THREADS.getThreadAllocatedBytes(id);
            if (bytes >= 0) values.put(id, bytes);
        }
        return values;
    }

    private static Map<Long, Long> cpuTimes() {
        Map<Long, Long> values = new LinkedHashMap<>();
        for (long id : THREADS.getAllThreadIds()) {
            long nanos = THREADS.getThreadCpuTime(id);
            if (nanos >= 0) values.put(id, nanos);
        }
        return values;
    }

    private static long delta(Map<Long, Long> before, Map<Long, Long> after) {
        return after.entrySet().stream()
                .mapToLong(
                        entry ->
                                Math.max(
                                        0,
                                        entry.getValue() - before.getOrDefault(entry.getKey(), 0L)))
                .sum();
    }

    private record Gc(long collections, long millis) {}

    private static Gc gc() {
        return new Gc(
                ManagementFactory.getGarbageCollectorMXBeans().stream()
                        .mapToLong(bean -> Math.max(0, bean.getCollectionCount()))
                        .sum(),
                ManagementFactory.getGarbageCollectorMXBeans().stream()
                        .mapToLong(bean -> Math.max(0, bean.getCollectionTime()))
                        .sum());
    }

    private static MerakJob job(String fixture, ActorAgentGraph graph) {
        if (!fixture.equals("strategy-dag"))
            return MerakJob.of("baseline", graph).withTimeout(Duration.ofSeconds(10));
        var dag = new merak.core.dag.Dag();
        for (int index = 0; index < 8; index++) {
            var node = merak.core.task.tasknode.SerialPipelineTaskNode.create("stage" + index);
            merak.core.task.Task task;
            if (index == 0) task = new merak.core.task.systemtask.StartTask();
            else if (index == 7) task = new merak.core.task.systemtask.EndTask();
            else task = new Strategy();
            task.setJobName("baseline").initBaseTask();
            if (task instanceof Strategy strategy) strategy.setStrategyName("stage" + index);
            node.addTask(task).get();
            node.setTaskNodeIndex(index == 7 ? -1 : index);
            node.setInEdgeIndexes(new int[] {index == 0 ? -2 : index - 1});
            node.getOutEdgeIndexes(new int[] {index == 7 ? -2 : index == 6 ? -1 : index + 1});
            dag.addTaskNode(node);
        }
        MerakJob job = new MerakJob();
        job.setJobName("baseline");
        job.setJobDSL(new merak.api.MerakJobDSL(dag));
        return job;
    }

    public static void main(String[] arguments) throws Exception {
        if (WARMUP < 1 || WARMUP > 100000)
            throw new IllegalArgumentException("Warmup runs must be between 1 and 100000");
        Path output = Path.of(arguments[0]);
        if (Files.exists(output))
            throw new IllegalArgumentException("Measurement output already exists");
        Files.createDirectories(output);
        THREADS.setThreadAllocatedMemoryEnabled(true);
        if (!THREADS.isThreadCpuTimeSupported())
            throw new IllegalStateException("Thread CPU observation is required for this matrix");
        THREADS.setThreadCpuTimeEnabled(true);
        List<Map<String, Object>> measurements = new ArrayList<>();
        List<Map<String, Object>> retained = new ArrayList<>();
        List<Map<String, Object>> phases = new ArrayList<>();
        Map<String, Object> report = new LinkedHashMap<>();
        report.put("success", false);
        report.put("pid", ProcessHandle.current().pid());
        report.put(
                "jvm_started_at",
                ProcessHandle.current().info().startInstant().orElseThrow().toString());
        report.put(
                "loaded_jar",
                Path.of(
                                MerakEngine.class
                                        .getProtectionDomain()
                                        .getCodeSource()
                                        .getLocation()
                                        .toURI())
                        .toString());
        report.put("jdk", System.getProperty("java.version"));
        report.put("os", System.getProperty("os.name"));
        report.put("architecture", System.getProperty("os.arch"));
        report.put("processors", Runtime.getRuntime().availableProcessors());
        report.put("max_heap_bytes", Runtime.getRuntime().maxMemory());
        report.put("warmup_runs", WARMUP);
        report.put("runs_per_repeat", RUNS);
        report.put("repeats", REPEATS);
        report.put("workers", 4);
        report.put("queue_capacity", 4096);
        report.put("max_active_jobs", 128);
        report.put("measurements", measurements);
        report.put("fixture_phases", phases);
        report.put("retained_heap", retained);
        report.put("cpu_time_supported", true);
        report.put(
                "limits",
                List.of(
                        "单进程本机端到端比较，不是生产容量保证",
                        "CPU/分配量只统计测量边界仍存活的线程；单列消失线程数",
                        "计时循环内不强制GC；fixture结束后请求GC并记录实际collection计数",
                        "GC后堆为整个JVM活堆近似，包含报告/定义/引擎，非Merak独占dominator大小",
                        "串行延迟与32路并发吞吐分开测量"));
        try {
            List<String> fixtures =
                    arguments.length > 1
                            ? List.of(arguments[1].split(","))
                            : List.of("chain", "wide", "strategy-chain", "strategy-dag");
            if (fixtures.size() != 4
                    || !new java.util.HashSet<>(fixtures)
                            .equals(
                                    java.util.Set.of(
                                            "chain", "wide", "strategy-chain", "strategy-dag"))) {
                throw new IllegalArgumentException(
                        "Fixture order must contain each of the four fixtures once");
            }
            report.put("fixture_order", fixtures);
            for (String fixture : fixtures) {
                ActorAgentGraph graph = graph(fixture);
                try (MerakEngine engine =
                        MerakEngine.createAndStart(new MerakConfigurator(4, 4096, 128))) {
                    MerakJob job = job(fixture, graph);
                    long warmupStarted = VM.getUptime();
                    for (int index = 0; index < WARMUP; index++) check(engine.runJob(job));
                    phases.add(
                            Map.of(
                                    "fixture",
                                    fixture,
                                    "warmup_start_uptime_ms",
                                    warmupStarted,
                                    "warmup_end_uptime_ms",
                                    VM.getUptime()));
                    for (int repeat = 0; repeat < REPEATS; repeat++) {
                        long[] samples = new long[RUNS];
                        Map<Long, Long> before = allocations();
                        Map<Long, Long> cpuBefore = cpuTimes();
                        Gc gcBefore = gc();
                        long heapBefore = usedHeap();
                        long serialStarted = VM.getUptime();
                        long start = System.nanoTime();
                        for (int index = 0; index < RUNS; index++) {
                            long runStart = System.nanoTime();
                            check(engine.runJob(job));
                            samples[index] = System.nanoTime() - runStart;
                        }
                        long elapsed = System.nanoTime() - start;
                        long serialEnded = VM.getUptime();
                        Map<Long, Long> after = allocations();
                        Map<Long, Long> cpuAfter = cpuTimes();
                        Gc gcAfter = gc();
                        long bytes = 0;
                        for (var entry : after.entrySet())
                            bytes +=
                                    Math.max(
                                            0,
                                            entry.getValue()
                                                    - before.getOrDefault(entry.getKey(), 0L));
                        long[] sorted = samples.clone();
                        Arrays.sort(sorted);
                        Map<String, Object> measurement = new LinkedHashMap<>();
                        measurement.put("fixture", fixture);
                        measurement.put("repeat", repeat);
                        measurement.put("serial_start_uptime_ms", serialStarted);
                        measurement.put("serial_end_uptime_ms", serialEnded);
                        measurement.put("latency_ns", samples);
                        measurement.put("p50_ns", sorted[RUNS / 2]);
                        measurement.put("p95_ns", sorted[(int) (RUNS * .95)]);
                        measurement.put("p99_ns", sorted[(int) (RUNS * .99)]);
                        measurement.put("serial_runs_per_second", RUNS * 1_000_000_000.0 / elapsed);
                        measurement.put("allocated_bytes_per_run", bytes / (double) RUNS);
                        measurement.put(
                                "cpu_nanos_per_run", delta(cpuBefore, cpuAfter) / (double) RUNS);
                        measurement.put(
                                "cpu_disappeared_threads",
                                cpuBefore.keySet().stream()
                                        .filter(id -> !cpuAfter.containsKey(id))
                                        .count());
                        measurement.put(
                                "gc_collections", gcAfter.collections() - gcBefore.collections());
                        measurement.put("gc_millis", gcAfter.millis() - gcBefore.millis());
                        measurement.put(
                                "disappeared_threads",
                                before.keySet().stream()
                                        .filter(id -> !after.containsKey(id))
                                        .count());
                        measurement.put("heap_delta_bytes", usedHeap() - heapBefore);
                        measurement.put("live_threads", THREADS.getThreadCount());
                        measurement.put("active_after", engine.activeJobCount());
                        measurement.put("queued_after", engine.queuedTaskCount());
                        Map<Long, Long> parallelCpuBefore = cpuTimes();
                        Gc parallelGcBefore = gc();
                        long parallelStarted = VM.getUptime();
                        long parallelStart = System.nanoTime();
                        for (int batch = 0; batch < 10; batch++) {
                            var handles = new ArrayList<merak.api.JobHandle>();
                            for (int index = 0; index < 32; index++)
                                handles.add(engine.submit(job(fixture, graph)));
                            for (var handle : handles) check(handle.await());
                        }
                        measurement.put(
                                "parallel_runs_per_second",
                                320 * 1_000_000_000.0 / (System.nanoTime() - parallelStart));
                        measurement.put("parallel_start_uptime_ms", parallelStarted);
                        measurement.put("parallel_end_uptime_ms", VM.getUptime());
                        Map<Long, Long> parallelCpuAfter = cpuTimes();
                        Gc parallelGcAfter = gc();
                        measurement.put(
                                "parallel_cpu_nanos_per_run",
                                delta(parallelCpuBefore, parallelCpuAfter) / 320.0);
                        measurement.put(
                                "parallel_cpu_disappeared_threads",
                                parallelCpuBefore.keySet().stream()
                                        .filter(id -> !parallelCpuAfter.containsKey(id))
                                        .count());
                        measurement.put(
                                "parallel_gc_collections",
                                parallelGcAfter.collections() - parallelGcBefore.collections());
                        measurement.put(
                                "parallel_gc_millis",
                                parallelGcAfter.millis() - parallelGcBefore.millis());
                        measurements.add(measurement);
                    }
                    long heapBeforeGc = usedHeap();
                    Gc gcBefore = gc();
                    System.gc();
                    Gc gcAfter = gc();
                    retained.add(
                            Map.of(
                                    "fixture",
                                    fixture,
                                    "heap_before_requested_gc",
                                    heapBeforeGc,
                                    "heap_after_requested_gc",
                                    usedHeap(),
                                    "collection_observed",
                                    gcAfter.collections() > gcBefore.collections(),
                                    "collection_count",
                                    gcAfter.collections() - gcBefore.collections(),
                                    "collection_millis",
                                    gcAfter.millis() - gcBefore.millis(),
                                    "active_jobs",
                                    engine.activeJobCount(),
                                    "queued_tasks",
                                    engine.queuedTaskCount()));
                }
            }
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

    private static void check(merak.api.MerakJobResult result) {
        if (!result.isSucceed()
                || result.outputs().size() != 8
                || result.result().require("value", Integer.class) != 1) {
            throw new IllegalStateException("Invalid benchmark result", result.cause());
        }
    }
}

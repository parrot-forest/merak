package merak.internal;

import com.fasterxml.jackson.databind.ObjectMapper;
import merak.*;
import merak.api.*;
import merak.graph.*;
import java.lang.management.ManagementFactory;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/** 仅用公开API对照128节点静态/启用演进但未改图的提交到完成成本。 */
public final class TopologyRuntimeCosts {
    private static final AtomicLong CALLS = new AtomicLong();
    private static final TaskReference UNIT =
            new TaskReference("qualification.topology.runtime", "1");

    private static ActorAgentGraph graph(boolean capable) {
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        UNIT,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE),
                                ignored ->
                                        context -> {
                                            CALLS.incrementAndGet();
                                            context.setResult("answer", 42);
                                        });
        var binding = tasks.bind(UNIT, Values.empty());
        var policy =
                GraphEvolutionPolicy.builder(tasks, "qualification.topology.runtime")
                        .allowTask(UNIT)
                        .build();
        var builder = ActorAgentGraph.builder();
        for (int index = 0; index < 128; index++) {
            String id = "n" + index;
            var dependencies = index == 0 ? List.<String>of() : List.of("n0");
            if (capable) builder.evolvingNode(id, dependencies, policy, binding);
            else builder.node(id, dependencies, binding);
        }
        return builder.build();
    }

    private static void quiet(MerakEngine engine) throws Exception {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (engine.activeJobCount() != 0
                || engine.resourceStatistics().admittedNodes() != 0
                || engine.resourceStatistics().retainedAttemptRecords() != 0
                || engine.resourceStatistics().reservedNodeActors() != 0
                || engine.resourceStatistics().reservedJobActors() != 0) {
            if (System.nanoTime() >= until)
                throw new IllegalStateException("Runtime resources did not settle");
            Thread.sleep(1);
        }
    }

    public static void main(String[] args) throws Exception {
        var output = Path.of(args[0]);
        Files.createDirectory(output);
        if (!MerakEngine.class.getResource("MerakEngine.class").toString().startsWith("jar:"))
            throw new IllegalStateException("Actual public JAR required");
        int warmup = Integer.getInteger("merak.topology.warmupRounds", 10),
                count = Integer.getInteger("merak.topology.sampleRounds", 30);
        if (warmup < 1 || count < 1 || warmup > 1000 || count > 1000)
            throw new IllegalArgumentException("Invalid sampling settings");
        var report = new LinkedHashMap<String, Object>();
        var rows = new ArrayList<Object>();
        report.put("success", false);
        report.put("measurements", rows);
        report.put("warmup_rounds", warmup);
        report.put("sample_rounds", count);
        report.put("pid", ProcessHandle.current().pid());
        report.put("jdk", System.getProperty("java.version"));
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
                        .toRealPath()
                        .toString());
        report.put(
                "limits",
                List.of(
                        "Same 128-node graph and results, capability enabled without issuing evolution",
                        "Latency is submission to completion; cleanup is awaited outside each sample",
                        "CPU covers the entire JVM; graph compilation at definition time is excluded",
                        "All samples retained; local measurements are not production capacity promises"));
        var process =
                (com.sun.management.OperatingSystemMXBean)
                        ManagementFactory.getOperatingSystemMXBean();
        try {
            for (int workers : new int[] {1, 4})
                for (boolean capable : new boolean[] {false, true}) {
                    var graph = graph(capable);
                    int actors = workers == 1 ? 1 : 16;
                    try (var engine =
                            MerakEngine.createAndStart(
                                    MerakConfigurator.builder()
                                            .workerThreads(workers)
                                            .maxMaterializedNodes(actors)
                                            .queueCapacity(128)
                                            .build())) {
                        var samples = new ArrayList<Object>();
                        long beforeCalls = CALLS.get();
                        for (int index = -warmup; index < count; index++) {
                            quiet(engine);
                            long uptime = ManagementFactory.getRuntimeMXBean().getUptime();
                            long cpu = process.getProcessCpuTime(), began = System.nanoTime();
                            var handle = engine.submit(MerakJob.of("topology.runtime", graph));
                            var result =
                                    handle.completion()
                                            .toCompletableFuture()
                                            .get(10, TimeUnit.SECONDS);
                            long elapsed = System.nanoTime() - began,
                                    usedCpu = process.getProcessCpuTime() - cpu;
                            if (!result.isSucceed()
                                    || result.getInteger("answer").get() != 42
                                    || handle.graphEvolutionUsage().isPresent())
                                throw new IllegalStateException("Static/capable result changed");
                            if (index >= 0)
                                samples.add(
                                        Map.of(
                                                "repeat",
                                                index,
                                                "jvm_uptime_ms",
                                                uptime,
                                                "elapsed_ns",
                                                elapsed,
                                                "process_cpu_ns",
                                                usedCpu));
                        }
                        quiet(engine);
                        if (CALLS.get() - beforeCalls != (long) (warmup + count) * 128)
                            throw new IllegalStateException("Wrong business execution count");
                        rows.add(
                                Map.of(
                                        "nodes",
                                        128,
                                        "capable",
                                        capable,
                                        "workers",
                                        workers,
                                        "max_materialized_nodes",
                                        actors,
                                        "samples",
                                        samples,
                                        "business_calls",
                                        CALLS.get() - beforeCalls,
                                        "admitted_nodes_after",
                                        engine.resourceStatistics().admittedNodes(),
                                        "attempt_records_after",
                                        engine.resourceStatistics().retainedAttemptRecords(),
                                        "reserved_job_actors_after",
                                        engine.resourceStatistics().reservedJobActors()));
                    }
                }
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (Thread.getAllStackTraces().keySet().stream()
                    .anyMatch(
                            thread -> thread.isAlive() && thread.getName().startsWith("merak-"))) {
                if (System.nanoTime() >= until)
                    throw new IllegalStateException(
                            "Merak threads remained after closing all engines");
                Thread.sleep(2);
            }
            report.put("closed_merak_threads", 0);
            report.put("success", true);
        } finally {
            new ObjectMapper()
                    .writerWithDefaultPrettyPrinter()
                    .writeValue(output.resolve("report.json").toFile(), report);
        }
    }
}

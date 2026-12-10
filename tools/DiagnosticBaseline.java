import com.fasterxml.jackson.databind.ObjectMapper;
import merak.MerakConfigurator;
import merak.MerakEngine;
import merak.api.MerakJob;
import merak.graph.ActorAgentGraph;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;

/** 在相同已构建候选上比较实际日志关闭/开启的端到端成本，原始延迟保留。 */
public class DiagnosticBaseline {
    public static void main(String[] args) throws Exception {
        Path output = Path.of(args[0]);
        Files.createDirectory(output);
        var report = new LinkedHashMap<String, Object>();
        var measurements = new ArrayList<>();
        report.put("success", false);
        report.put("jdk", System.getProperty("java.version"));
        report.put(
                "logger_debug",
                org.slf4j.LoggerFactory.getLogger("merak.execution").isDebugEnabled());
        report.put("warmup", 50);
        report.put("runs_per_repeat", 200);
        report.put("repeats", 3);
        report.put("measurements", measurements);
        var graph =
                ActorAgentGraph.builder()
                        .node("first", List.of(), () -> ctx -> ctx.setOutput("n", 1))
                        .node(
                                "second",
                                List.of("first"),
                                () ->
                                        ctx ->
                                                ctx.setResult(
                                                        "n",
                                                        ctx.input("first")
                                                                .require("n", Integer.class)))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        MerakConfigurator.builder()
                                .workerThreads(2)
                                .queueCapacity(64)
                                .maxActiveJobs(8)
                                .build())) {
            var job = MerakJob.of("diagnostic-baseline", graph);
            for (int i = 0; i < 50; i++) check(engine.submit(job).await());
            for (int repeat = 0; repeat < 3; repeat++) {
                long[] samples = new long[200];
                for (int i = 0; i < samples.length; i++) {
                    long started = System.nanoTime();
                    check(engine.submit(job).await());
                    samples[i] = System.nanoTime() - started;
                }
                long[] sorted = samples.clone();
                Arrays.sort(sorted);
                measurements.add(
                        java.util.Map.of(
                                "repeat",
                                repeat,
                                "latency_ns",
                                samples,
                                "p50_ns",
                                sorted[100],
                                "p95_ns",
                                sorted[190],
                                "p99_ns",
                                sorted[198]));
            }
            report.put("metrics", engine.metrics());
            if (engine.metrics().submissions() != 650
                    || engine.metrics().nodesStarted() != 1300
                    || engine.metrics().nodesFailed() != 0)
                throw new AssertionError("Unexpected metrics");
            report.put("success", true);
        } finally {
            new ObjectMapper()
                    .writerWithDefaultPrettyPrinter()
                    .writeValue(output.resolve("report.json").toFile(), report);
        }
    }

    private static void check(merak.api.MerakJobResult result) {
        if (!result.isSucceed() || result.result().require("n", Integer.class) != 1)
            throw new AssertionError("Invalid result");
    }
}

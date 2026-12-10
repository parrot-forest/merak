import com.fasterxml.jackson.databind.ObjectMapper;
import merak.MerakConfigurator;
import merak.MerakEngine;
import merak.api.MerakJob;
import merak.graph.ActorAgentGraph;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;

/** 使用真实SLF4J后端，检验并行节点共享的日志预算及payload隔离。 */
public class LoggingBudgetProbe {
    public static void main(String[] args) throws Exception {
        Path output = Path.of(args[0]);
        Files.createDirectory(output);
        var report = new LinkedHashMap<String, Object>();
        report.put("success", false);
        var payload =
                new Object() {
                    @Override
                    public String toString() {
                        throw new AssertionError("private payload rendered");
                    }
                };
        var builder = ActorAgentGraph.builder();
        for (int i = 0; i < 40; i++)
            builder.node(
                    "node" + i,
                    List.of(),
                    () ->
                            ctx -> {
                                ctx.setResult("n", 1);
                                ctx.setResult("private", payload);
                            });
        try (var engine =
                MerakEngine.createAndStart(
                        MerakConfigurator.builder()
                                .workerThreads(4)
                                .queueCapacity(64)
                                .maxActiveJobs(4)
                                .build())) {
            boolean debug = org.slf4j.LoggerFactory.getLogger("merak.execution").isDebugEnabled();
            if (!debug) throw new AssertionError("Probe requires actual debug logging");
            var result = engine.submit(MerakJob.of("log-budget", builder.build())).await();
            if (!result.isSucceed()
                    || result.outputs().size() != 40
                    || result.result().require("n", Integer.class) != 1)
                throw new AssertionError("Invalid graph result");
            if (engine.metrics().diagnosticDrops() != 49)
                throw new AssertionError("Expected 81 events minus 32 emitted");
            report.put("logger_debug", debug);
            report.put("expected_emitted", 32);
            report.put("metrics", engine.metrics());
            report.put("success", true);
        } finally {
            new ObjectMapper()
                    .writerWithDefaultPrettyPrinter()
                    .writeValue(output.resolve("report.json").toFile(), report);
        }
    }
}

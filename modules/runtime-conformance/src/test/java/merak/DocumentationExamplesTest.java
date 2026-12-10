package merak;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import javax.tools.DiagnosticCollector;
import javax.tools.JavaFileObject;
import javax.tools.ToolProvider;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;

/** 从README提取真实示例，而非维护另一份可能漂移的复制品。 */
class DocumentationExamplesTest {
    @Test
    @Timeout(30)
    void everyReadmeJavaExampleCompilesAndRuns(@TempDir Path directory) throws Exception {
        String markdown = Files.readString(Path.of("README.md"));
        List<String> examples = blocks(markdown, "java");
        assertEquals(6, examples.size(), "新增示例必须加入真实运行夹具");
        String json = blocks(markdown, "json").get(0);
        String strategy = examples.get(1).substring(0, examples.get(1).indexOf("var graph"));
        for (int index = 0; index < examples.size(); index++) {
            String name = "DocumentationSnippet" + index;
            var imports =
                    new StringBuilder(
                            "import merak.MerakEngine; import merak.api.*; import merak.graph.*; import merak.agent.*; import java.util.List; import java.util.Set; import java.util.Map; import java.util.UUID; import java.util.concurrent.CompletableFuture;\n");
            var body = new StringBuilder();
            for (String line : examples.get(index).lines().toList()) {
                if (line.stripLeading().startsWith("import ")) imports.append(line).append('\n');
                else body.append(line).append('\n');
            }
            String code =
                    switch (index) {
                        case 0 -> body.toString();
                        case 1 ->
                                body
                                        + "try(var engine = MerakEngine.createAndStart()) { var r = engine.submit(MerakJob.of(\"doc\",graph)).await(); if(!r.isSucceed() || r.outputs().get(\"double\").require(\"value\",Integer.class)!=42) throw new AssertionError(); }";
                        case 2 ->
                                strategy
                                        + "String json = "
                                        + new com.fasterxml.jackson.databind.ObjectMapper()
                                                .writeValueAsString(json)
                                        + ";\n"
                                        + body
                                        + "try(var engine = MerakEngine.createAndStart()) { var r = engine.submit(job).await(); if(!r.isSucceed() || r.outputs().get(\"double\").require(\"value\",Integer.class)!=42) throw new AssertionError(); }";
                        case 3 ->
                                "var graph = ActorAgentGraph.builder().node(\"wait\",List.of(),()->ctx->new java.util.concurrent.CountDownLatch(1).await()).build(); var job=MerakJob.of(\"doc\",graph); try(var engine=MerakEngine.createAndStart()) {\n"
                                        + body
                                        + "if(handle.await().status()!=MerakJobResult.Status.CANCELLED) throw new AssertionError(); }";
                        case 4 ->
                                """
                        var calls = new java.util.concurrent.atomic.AtomicInteger();
                        var factories = new java.util.concurrent.atomic.AtomicInteger();
                        var reference = new TaskReference("doc.unit", "1");
                        var tasks = new TaskRegistry().registerVersion(new TaskDescriptor(reference, ConfigurationSchema.anyObject(), TaskDescriptor.Effect.PURE, TaskDescriptor.Recovery.REPLAY_SAFE, TaskDescriptor.StopContract.NONE), ignored -> {
                            factories.incrementAndGet(); return context -> context.setResult("answer", 42);
                        });
                        var policy = GraphEvolutionPolicy.builder(tasks, "doc.1").allowTask(reference).modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH)).build();
                        var document = GraphDocument.of(Values.copyOf(Map.of("schemaVersion", 1, "nodes", List.of(Map.of("id", "work", "tasks", List.of(Map.of("type", reference.type(), "version", reference.version())))))));
                        var definition = new AgentDefinition(new TaskReference("doc.model", "1"), (request, context) -> {
                            AgentAction action = calls.incrementAndGet() == 1 ? new AgentAction.EvolveGraph(GraphEvolutionRequest.subgraph("doc.plan", document, Values.empty())) : new AgentAction.Finish(Values.of("answer", 42));
                            return CompletableFuture.completedFuture(new ModelResponse(action, new ModelResponse.Usage(2, 3, 0)));
                        }, Values.empty(), "rules", new ToolRegistry(), Set.of(), Set.of("plan.execute"), ConfigurationSchema.anyObject(), AgentLimits.defaults(), ToolAuthorizationPolicy.declaredScopes(), java.util.Optional.empty());
                        """
                                        + body
                                        + """
                        try (var engine = MerakEngine.createAndStart()) {
                            var handle = engine.submit(AgentJobs.job("doc.plan", enabled, AgentInput.goal("plan"))); WaitSnapshot waiting = null;
                            long until = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(5);
                            while (waiting == null) {
                                waiting = handle.waitSnapshots().values().stream().filter(value -> value.phase() == WaitSnapshot.Phase.WAITING).findFirst().orElse(null);
                                if (System.nanoTime() > until) throw new AssertionError("Approval missing"); if (waiting == null) Thread.sleep(1);
                            }
                            if (factories.get() != 0) throw new AssertionError("Executed before approval");
                            handle.signal(waiting.event(UUID.randomUUID(), Values.copyOf(Map.of("approved", true, "contentHash", waiting.request().metadata().require("contentHash", String.class))))).toCompletableFuture().get();
                            var result = handle.await(); if (!result.isSucceed() || factories.get() != 1 || calls.get() != 2 || AgentResult.from(result.result()).output().require("answer", Integer.class) != 42) throw new AssertionError();
                        }
                        """;
                        default -> body.toString();
                    };
            compileAndRun(directory, name, imports.toString(), code);
        }
    }

    @Test
    @Timeout(30)
    void everyRuntimeGuideJavaExampleCompilesAndRuns(@TempDir Path directory) throws Exception {
        var examples = blocks(Files.readString(Path.of("docs/PLUGGABLE-RUNTIME-GUIDE.md")), "java");
        assertEquals(2, examples.size(), "新增运行时指南代码须补充实际执行断言");
        String imports =
                "import merak.*; import merak.api.*; import merak.graph.*; import merak.runtime.*; import java.util.*; import java.time.Duration;\n";
        String configuration =
                "var calls = new java.util.concurrent.atomic.AtomicInteger(); "
                        + "var job = MerakJob.of(\"guide\", ActorAgentGraph.builder().node(\"work\", List.of(), () -> context -> { calls.incrementAndGet(); context.setResult(\"answer\", 42); }).build());\n"
                        + examples.get(0)
                        + "if (calls.get() != 1) throw new AssertionError(\"Guide business did not execute exactly once\");";
        compileAndRun(directory, "RuntimeGuideConfiguration", imports, configuration);
        String policy =
                examples.get(1)
                        + "if (!nodePolicy.executionProfile().equals(\"io-native\") || !nodePolicy.attemptTimeout().equals(Duration.ofSeconds(10))) throw new AssertionError(\"Guide node policy changed\");";
        compileAndRun(directory, "RuntimeGuideNodePolicy", imports, policy);
    }

    private static void compileAndRun(Path directory, String name, String imports, String code)
            throws Exception {
        var compiler = ToolProvider.getSystemJavaCompiler();
        assertNotNull(compiler);
        Path source = directory.resolve(name + ".java");
        Files.writeString(
                source,
                imports
                        + "public class "
                        + name
                        + " { public static void main(String[] args) throws Exception {\n"
                        + code
                        + "\n} }");
        var diagnostics = new DiagnosticCollector<JavaFileObject>();
        try (var files =
                compiler.getStandardFileManager(
                        diagnostics, null, java.nio.charset.StandardCharsets.UTF_8)) {
            String classpath =
                    System.getProperty(
                            "surefire.test.class.path", System.getProperty("java.class.path"));
            assertTrue(
                    compiler.getTask(
                                    null,
                                    files,
                                    diagnostics,
                                    List.of(
                                            "--release",
                                            "17",
                                            "-proc:none",
                                            "-classpath",
                                            classpath,
                                            "-d",
                                            directory.toString()),
                                    null,
                                    files.getJavaFileObjects(source.toFile()))
                            .call(),
                    () -> diagnostics.getDiagnostics().toString());
        }
        try (var loader =
                new URLClassLoader(
                        new URL[] {directory.toUri().toURL()},
                        DocumentationExamplesTest.class.getClassLoader())) {
            loader.loadClass(name)
                    .getMethod("main", String[].class)
                    .invoke(null, (Object) new String[0]);
        }
    }

    private static List<String> blocks(String markdown, String language) {
        var blocks = new ArrayList<String>();
        StringBuilder current = null;
        for (String line : markdown.lines().toList()) {
            if (current == null && line.equals("```" + language)) current = new StringBuilder();
            else if (current != null && line.equals("```")) {
                blocks.add(current.toString());
                current = null;
            } else if (current != null) current.append(line).append('\n');
        }
        assertNull(current, "代码围栏必须闭合");
        return blocks;
    }
}

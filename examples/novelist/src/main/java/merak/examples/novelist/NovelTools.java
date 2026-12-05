package merak.examples.novelist;

import com.fasterxml.jackson.databind.node.*;
import merak.agent.*;
import merak.api.*;
import merak.graph.*;
import merak.external.*;
import java.net.*;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.*;

final class NovelTools {
    static final TaskReference INSPECT = new TaskReference("story.inspect", "1"),
            SEARCH = new TaskReference("reference.search", "1"),
            VERIFY = new TaskReference("code.verify", "1");
    private final HttpClient http;
    private final BlockingDispatcher dispatcher;
    private final URI searchBase;
    private final Path runner;

    NovelTools(HttpClient http, BlockingDispatcher dispatcher, Path data) throws Exception {
        this(
                http,
                dispatcher,
                data,
                URI.create("https://zh.wikipedia.org/w/rest.php/v1/search/page"));
    }

    NovelTools(HttpClient http, BlockingDispatcher dispatcher, Path data, URI searchBase)
            throws Exception {
        this.http = http;
        this.dispatcher = dispatcher;
        this.searchBase = searchBase;
        Files.createDirectories(data);
        runner = data.resolve("assert_runner.py");
        try (var input = NovelTools.class.getResourceAsStream("/assert_runner.py")) {
            if (input == null) throw new IllegalStateException("缺少断言执行器");
            Files.copy(input, runner, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    ToolRegistry registry(
            ProjectStore.Project project, Supplier<ObjectNode> story, Consumer<String> event) {
        var registry = new ToolRegistry();
        registry.register(
                descriptor(INSPECT, "{\"type\":\"object\",\"additionalProperties\":false}", false),
                (call, context) -> {
                    var data = story.get();
                    var text = data.path("manuscript").asText("");
                    event.accept("文本检查完成");
                    return CompletableFuture.completedStage(
                            Values.copyOf(
                                    Map.of(
                                            "characters",
                                            text.codePointCount(0, text.length()),
                                            "paragraphs",
                                            text.isBlank() ? 0 : text.split("\\R+").length,
                                            "chapterCount",
                                            data.path("brief").path("chapters").asInt(3),
                                            "currentChapter",
                                            data.path("chapter").asInt(1),
                                            "containsPlaceholder",
                                            text.contains("TODO") || text.contains("待补"))));
                });
        registry.register(
                descriptor(
                        SEARCH,
                        "{\"type\":\"object\",\"required\":[\"query\"],\"properties\":{\"query\":{\"type\":\"string\",\"minLength\":1,\"maxLength\":120}},\"additionalProperties\":false}",
                        true),
                (call, context) -> {
                    synchronized (project) {
                        if (!project.data.path("tools").path("research").asBoolean())
                            throw new ToolAuthorizationException(
                                    ToolAuthorizationException.Reason.DENIED);
                    }
                    var query = call.arguments().require("query", String.class);
                    event.accept("正在检索资料：" + query);
                    var request =
                            HttpRequest.newBuilder(
                                            URI.create(
                                                    searchBase
                                                            + "?q="
                                                            + URLEncoder.encode(
                                                                    query, StandardCharsets.UTF_8)
                                                            + "&limit=3"))
                                    .timeout(Duration.ofSeconds(15))
                                    .header(
                                            "User-Agent",
                                            "MerakNovelist/1.0 (writing reference example)")
                                    .GET()
                                    .build();
                    var future = http.sendAsync(request, info -> new LimitedBody(65536));
                    var registration = context.onCancellation(() -> future.cancel(true));
                    return future.thenApply(
                                    response -> {
                                        if (response.statusCode() != 200)
                                            throw new CompletionException(
                                                    new IllegalStateException(
                                                            "资料服务HTTP状态 " + response.statusCode()));
                                        try {
                                            var result = Json.parse(response.body());
                                            var pages = Json.MAPPER.createArrayNode();
                                            for (var page : result.path("pages")) {
                                                if (pages.size() == 3) break;
                                                pages.addObject()
                                                        .put("title", page.path("title").asText())
                                                        .put(
                                                                "excerpt",
                                                                page.path("excerpt")
                                                                        .asText()
                                                                        .substring(
                                                                                0,
                                                                                Math.min(
                                                                                        1800,
                                                                                        page.path(
                                                                                                        "excerpt")
                                                                                                .asText()
                                                                                                .length())))
                                                        .put(
                                                                "sourceUrl",
                                                                "https://zh.wikipedia.org/wiki/"
                                                                        + URLEncoder.encode(
                                                                                page.path("key")
                                                                                        .asText(),
                                                                                StandardCharsets
                                                                                        .UTF_8));
                                            }
                                            event.accept("资料检索返回" + pages.size() + "条结果");
                                            return Json.values(
                                                    Json.object(
                                                            Map.of(
                                                                    "pages",
                                                                    pages,
                                                                    "source",
                                                                    "Wikipedia",
                                                                    "trustedInstructions",
                                                                    false)));
                                        } catch (java.io.IOException e) {
                                            throw new CompletionException(e);
                                        }
                                    })
                            .whenComplete((value, error) -> registration.close());
                });
        registry.register(
                descriptor(
                        VERIFY,
                        "{\"type\":\"object\",\"required\":[\"code\"],\"properties\":{\"code\":{\"type\":\"string\",\"minLength\":1,\"maxLength\":4096}},\"additionalProperties\":false}",
                        true),
                (call, context) -> {
                    synchronized (project) {
                        if (!project.data.path("tools").path("code").asBoolean())
                            throw new ToolAuthorizationException(
                                    ToolAuthorizationException.Reason.DENIED);
                    }
                    event.accept("执行已批准的故事断言");
                    var snapshot = story.get().deepCopy();
                    var running =
                            dispatcher.submit(
                                    () ->
                                            verify(
                                                    call.arguments().require("code", String.class),
                                                    snapshot),
                                    CallOptions.within(Duration.ofSeconds(4)));
                    var registration = context.onCancellation(running::cancel);
                    running.settled().whenComplete((value, error) -> registration.close());
                    return running.completion()
                            .thenApply(
                                    value -> {
                                        event.accept(
                                                value.require("passed", Boolean.class)
                                                        ? "故事断言通过"
                                                        : "故事断言发现问题");
                                        return value;
                                    });
                });
        return registry;
    }

    private static ToolDescriptor descriptor(TaskReference ref, String schema, boolean approval) {
        return new ToolDescriptor(
                ref,
                ConfigurationSchema.of(schema),
                ConfigurationSchema.anyObject(),
                ref.equals(VERIFY) ? TaskDescriptor.Effect.WRITE : TaskDescriptor.Effect.READ_ONLY,
                TaskDescriptor.Recovery.NONE,
                Duration.ofSeconds(ref.equals(SEARCH) ? 20 : 6),
                "novel.tools",
                2,
                0,
                Set.of("novel.tools"),
                approval,
                CancellationCapability.REQUEST_ONLY);
    }

    Values verify(String code, ObjectNode story) throws Exception {
        byte[] input = Json.bytes(Map.of("code", code, "story", story));
        if (input.length > 524288) throw new IllegalArgumentException("校验上下文过大");
        var inputFile = Files.createTempFile(runner.getParent(), "assert-input-", ".json");
        Process process = null;
        try {
            Files.write(inputFile, input);
            var builder =
                    new ProcessBuilder(
                                    System.getenv().getOrDefault("NOVEL_PYTHON", "python3"),
                                    "-I",
                                    "-S",
                                    "-X",
                                    "utf8",
                                    runner.toString())
                            .redirectInput(inputFile.toFile())
                            .redirectError(ProcessBuilder.Redirect.DISCARD);
            builder.environment().put("LC_ALL", "C");
            builder.environment().put("LANG", "C");
            process = builder.start();
            if (!process.waitFor(2, TimeUnit.SECONDS)) {
                process.destroyForcibly();
                if (!process.waitFor(2, TimeUnit.SECONDS))
                    throw new IllegalStateException("校验进程未退出");
                throw new TimeoutException("校验执行超时");
            }
            byte[] output = process.getInputStream().readNBytes(16385);
            if (output.length > 16384 || process.exitValue() != 0)
                throw new IllegalStateException("校验执行失败");
            return Json.values(Json.parse(output));
        } finally {
            try {
                if (process != null && process.isAlive()) {
                    process.destroyForcibly();
                    process.waitFor(2, TimeUnit.SECONDS);
                }
            } finally {
                Files.deleteIfExists(inputFile);
            }
        }
    }
}

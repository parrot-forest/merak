package merak.examples.novelist;

import com.sun.net.httpserver.HttpServer;
import merak.*;
import merak.agent.*;
import merak.api.*;
import merak.external.executor.BoundedBlockingDispatcher;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import java.net.*;
import java.net.http.*;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class WorkflowTest {
    @TempDir Path temporary;

    static final class Fixture implements AutoCloseable {
        final HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        final Set<String> roles = ConcurrentHashMap.newKeySet();
        final AtomicBoolean passedFeedback = new AtomicBoolean();

        Fixture() throws Exception {
            this(false);
        }

        Fixture(boolean codeApproval) throws Exception {
            this(codeApproval, true);
        }

        Fixture(boolean codeApproval, boolean mandatoryPlanning) throws Exception {
            server.createContext(
                    "/v1/chat/completions",
                    exchange -> {
                        try {
                            var transport = Json.parse(exchange.getRequestBody().readAllBytes());
                            var transportMessages = transport.path("messages");
                            var request =
                                    Json.parse(
                                            transportMessages
                                                    .get(transportMessages.size() - 1)
                                                    .path("content")
                                                    .asText()
                                                    .getBytes(
                                                            java.nio.charset.StandardCharsets
                                                                    .UTF_8));
                            String role = request.path("configuration").path("role").asText();
                            roles.add(role);
                            var story = Json.MAPPER.createObjectNode();
                            for (var message : request.path("messages")) {
                                if (message.path("source").asText().equals("ARTIFACT")) {
                                    story =
                                            (com.fasterxml.jackson.databind.node.ObjectNode)
                                                    message.path("content").path("story");
                                }
                            }
                            boolean planned = false;
                            for (var message : request.path("messages"))
                                if (message.path("source").asText().equals("ASSISTANT")
                                        && message.path("content").has("plan")) planned = true;
                            AgentAction action;
                            if (mandatoryPlanning && !planned)
                                action =
                                        new AgentAction.Continue(
                                                Values.of("plan", "先核对实际设定，再完成本角色工作"));
                            else
                                action =
                                        switch (role) {
                                            case "editor" ->
                                                    new AgentAction.Finish(
                                                            Values.copyOf(
                                                                    Map.of(
                                                                            "plan",
                                                                            "确认用户选择",
                                                                            "reply",
                                                                            "收到，我们继续完善这个故事。",
                                                                            "suggestions",
                                                                            List.of(
                                                                                    "三个紧凑章节",
                                                                                    "六章逐步展开"),
                                                                            "chapterCount",
                                                                            3)));
                                            case "planner" ->
                                                    new AgentAction.Finish(
                                                            Values.copyOf(
                                                                    Map.of(
                                                                            "plan",
                                                                            "制定三章结构",
                                                                            "outline",
                                                                            List.of(
                                                                                    Map.of(
                                                                                            "number",
                                                                                            1,
                                                                                            "title",
                                                                                            "来信",
                                                                                            "summary",
                                                                                            "第一封信引出冲突"),
                                                                                    Map.of(
                                                                                            "number",
                                                                                            2,
                                                                                            "title",
                                                                                            "回声",
                                                                                            "summary",
                                                                                            "人物发现代价"),
                                                                                    Map.of(
                                                                                            "number",
                                                                                            3,
                                                                                            "title",
                                                                                            "落款",
                                                                                            "summary",
                                                                                            "人物作出选择")))));
                                            case "characters" ->
                                                    new AgentAction.Finish(
                                                            Values.copyOf(
                                                                    Map.of(
                                                                            "plan",
                                                                            "设计人物关系",
                                                                            "cast",
                                                                            List.of(
                                                                                    Map.of(
                                                                                            "name",
                                                                                            "林舟",
                                                                                            "personality",
                                                                                            "克制",
                                                                                            "desire",
                                                                                            "寻找真相",
                                                                                            "flaw",
                                                                                            "害怕告别")))));
                                            case "writer" -> {
                                                int round = story.path("round").asInt(1);
                                                if (round > 1)
                                                    passedFeedback.set(
                                                            story.path("feedback")
                                                                            .asText()
                                                                            .contains("加强行动")
                                                                    && !story.path("manuscript")
                                                                            .asText()
                                                                            .isBlank());
                                                yield new AgentAction.Finish(
                                                        Values.copyOf(
                                                                Map.of(
                                                                        "plan",
                                                                        "把冲突写成行动",
                                                                        "title",
                                                                        "第一章 来信",
                                                                        "manuscript",
                                                                        round == 1
                                                                                ? "林舟收到一封信。他站在书店门口，犹豫了很久。"
                                                                                : "林舟拆开信，划掉熟悉的署名。他推门走进雨里，决定在天亮之前找到寄信人。")));
                                            }
                                            case "reviewer" -> {
                                                boolean inspected = false, verified = false;
                                                for (var message : request.path("messages"))
                                                    if (message.path("source")
                                                            .asText()
                                                            .equals("TOOL")) {
                                                        inspected = true;
                                                        if (message.path("content")
                                                                .path("tool")
                                                                .path("type")
                                                                .asText()
                                                                .equals("code.verify"))
                                                            verified = true;
                                                    }
                                                if (!inspected)
                                                    yield new AgentAction.CallTools(
                                                            List.of(
                                                                    new ToolCall(
                                                                            "inspect",
                                                                            NovelTools.INSPECT,
                                                                            Values.empty())));
                                                if (codeApproval && !verified)
                                                    yield new AgentAction.CallTools(
                                                            List.of(
                                                                    new ToolCall(
                                                                            "code",
                                                                            NovelTools.VERIFY,
                                                                            Values.of(
                                                                                    "code",
                                                                                    "assert story['chapter'] == 1"))));
                                                int round = story.path("round").asInt(1);
                                                yield new AgentAction.Finish(
                                                        Values.copyOf(
                                                                Map.of(
                                                                        "plan",
                                                                        "审查因果与行动",
                                                                        "score",
                                                                        round == 1 ? 65 : 95,
                                                                        "issues",
                                                                        round == 1
                                                                                ? List.of("行动不足")
                                                                                : List.of(),
                                                                        "revisionBrief",
                                                                        round == 1
                                                                                ? "加强行动，明确决定"
                                                                                : "没有阻塞问题")));
                                            }
                                            default ->
                                                    throw new IllegalArgumentException(
                                                            "Unexpected role");
                                        };
                            var body = Json.object();
                            body.putArray("choices")
                                    .addObject()
                                    .putObject("message")
                                    .put("content", AgentActionCodec.toJson(action));
                            body.putObject("usage")
                                    .put("prompt_tokens", 3)
                                    .put("completion_tokens", 2);
                            byte[] bytes = Json.bytes(body);
                            exchange.sendResponseHeaders(200, bytes.length);
                            try (var out = exchange.getResponseBody()) {
                                out.write(bytes);
                            }
                        } catch (Exception e) {
                            exchange.sendResponseHeaders(500, -1);
                            exchange.close();
                        }
                    });
            server.start();
        }

        ModelSettings settings() {
            return new ModelSettings(
                    URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/v1"),
                    "contract-model",
                    "");
        }

        public void close() {
            server.stop(0);
        }
    }

    @Test
    void independentJarMultiRoleGraphUsesRealUpstreamResultsAndRepairsInsideOneRun()
            throws Exception {
        runMultiRoleStory(
                MerakConfigurator.builder().workerThreads(1).maxMaterializedNodes(1).build());
    }

    static java.util.stream.Stream<org.junit.jupiter.params.provider.Arguments>
            runtimeCombinations() {
        return java.util.Arrays.stream(merak.runtime.BackendId.values())
                .flatMap(
                        backend ->
                                java.util.Arrays.stream(merak.runtime.ExecutionMode.values())
                                        .filter(
                                                mode ->
                                                        mode != merak.runtime.ExecutionMode.VIRTUAL
                                                                || Runtime.version().feature()
                                                                        >= 21)
                                        .map(
                                                mode ->
                                                        org.junit.jupiter.params.provider.Arguments
                                                                .of(backend, mode)));
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.MethodSource("runtimeCombinations")
    void sameMultiRoleStoryUsesTheHostRuntimeConfiguration(
            merak.runtime.BackendId backend, merak.runtime.ExecutionMode mode) throws Exception {
        runMultiRoleStory(
                NovelRuntime.configuration(
                        Map.of("NOVEL_BACKEND", backend.name(), "NOVEL_EXECUTION", mode.name())));
    }

    private void runMultiRoleStory(MerakConfigurator configuration) throws Exception {
        assertTrue(
                MerakEngine.class.getResource("MerakEngine.class").toString().startsWith("jar:"));
        try (var fixture = new Fixture();
                var dispatcher = BoundedBlockingDispatcher.platform(2, 8);
                var engine = MerakEngine.createAndStart(configuration)) {
            var store = new ProjectStore(temporary);
            var project = store.create("来信");
            var http = HttpClient.newHttpClient();
            var workflow =
                    new TeamWorkflow(
                            engine,
                            new ChatGateway(http, fixture::settings, event -> {}),
                            new NovelTools(http, dispatcher, temporary.resolve("runtime")));
            var story =
                    Json.object(
                            Map.of(
                                    "brief",
                                    Map.of(
                                            "theme",
                                            "悬疑",
                                            "chapters",
                                            3,
                                            "characters",
                                            "林舟",
                                            "personality",
                                            "克制"),
                                    "chapter",
                                    1,
                                    "manuscript",
                                    "",
                                    "request",
                                    "写第一章"));
            var handle = workflow.write(project, story);
            assertEquals(
                    configuration.runtime().defaultBackend(),
                    handle.executionDescriptor().backend());
            assertEquals(
                    configuration.defaultExecutionProfile(),
                    handle.executionDescriptor().defaultExecutionProfile());
            var result = handle.completion().toCompletableFuture().get(20, TimeUnit.SECONDS);
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(2, result.result().require("rounds", Integer.class));
            assertTrue(fixture.passedFeedback.get());
            assertEquals(Set.of("planner", "characters", "writer", "reviewer"), fixture.roles);
            assertTrue(
                    Json.object(result.result().require("story", Map.class))
                            .path("manuscript")
                            .asText()
                            .contains("雨里"));
            assertTrue(
                    handle.events().events().stream()
                            .allMatch(event -> event.runId().equals(handle.id())));
        }
    }
}

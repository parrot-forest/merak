package merak.examples.novelist;

import com.sun.net.httpserver.HttpServer;
import merak.*;
import merak.agent.*;
import merak.external.executor.BoundedBlockingDispatcher;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.net.*;
import java.net.http.*;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class ServiceContractTest {
    @TempDir Path temporary;

    static void idle(NovelService service, String id) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (Set.of("running", "waiting").contains(service.view(id).path("status").asText())) {
            if (System.nanoTime() > deadline) fail("Workflow did not settle");
            Thread.sleep(5);
        }
    }

    @Test
    void failedReviewRetainsTheActualCompletedDraftAndItsUpstreamArtifacts() throws Exception {
        try (var fixture = new WorkflowTest.Fixture();
                var dispatcher = BoundedBlockingDispatcher.platform(2, 8);
                var engine = MerakEngine.createAndStart()) {
            var store = new ProjectStore(temporary);
            var project = store.create("保留工作稿");
            String id = project.data.path("id").asText();
            var http = HttpClient.newHttpClient();
            var transport = new ChatGateway(http, fixture::settings, event -> {});
            merak.model.ModelGateway gateway =
                    (request, options) ->
                            request.configuration().get("role").equals(Optional.of("reviewer"))
                                    ? immediate(
                                            new ModelResponse(
                                                    new AgentAction.Fail("REVIEW_INTERRUPTED"),
                                                    new ModelResponse.Usage(1, 1, 0)))
                                    : transport.execute(request, options);
            try (var service =
                    new NovelService(
                            store,
                            engine,
                            gateway,
                            new NovelTools(http, dispatcher, temporary.resolve("runtime")),
                            fixture::settings)) {
                service.preferences(
                        id,
                        Json.object(
                                Map.of(
                                        "theme",
                                        "来信",
                                        "chapters",
                                        3,
                                        "characters",
                                        "林舟",
                                        "personality",
                                        "克制")));
                service.action(id, Json.object(Map.of("kind", "write", "chapter", 1)));
                idle(service, id);
                var result = service.view(id);
                assertEquals("failed", result.path("status").asText());
                assertEquals(
                        "team.partial", result.path("chapters").path("1").path("source").asText());
                assertTrue(
                        result.path("chapters")
                                .path("1")
                                .path("manuscript")
                                .asText()
                                .contains("书店"));
                assertEquals(3, result.path("outline").size());
                assertFalse(result.has("workingDraft"));
            }
        }
    }

    @Test
    void interviewsAdvanceOnlyConfirmedFieldsAndEditsUseRevisionChecks() throws Exception {
        try (var fixture = new WorkflowTest.Fixture();
                var dispatcher = BoundedBlockingDispatcher.platform(2, 8);
                var engine = MerakEngine.createAndStart()) {
            var store = new ProjectStore(temporary);
            var project = store.create("对话");
            String id = project.data.path("id").asText();
            var http = HttpClient.newHttpClient();
            try (var service =
                    new NovelService(
                            store,
                            engine,
                            new ChatGateway(http, fixture::settings, event -> {}),
                            new NovelTools(http, dispatcher, temporary.resolve("runtime")),
                            fixture::settings)) {
                service.action(id, Json.object(Map.of("kind", "discuss", "text", "先比较悬疑与现实题材")));
                idle(service, id);
                assertEquals(0, service.view(id).path("stage").asInt());
                for (String text : List.of("悬疑来信", "三章", "林舟", "克制但害怕告别")) {
                    service.action(id, Json.object(Map.of("kind", "answer", "text", text)));
                    idle(service, id);
                    assertEquals("idle", service.view(id).path("status").asText());
                }
                var confirmed = service.view(id);
                assertEquals(4, confirmed.path("stage").asInt());
                assertEquals("悬疑来信", confirmed.path("brief").path("theme").asText());
                service.action(id, Json.object(Map.of("kind", "write", "chapter", 1)));
                idle(service, id);
                var written = service.view(id);
                assertEquals(
                        "idle",
                        written.path("status").asText(),
                        () -> written.path("error").asText());
                assertEquals(2, written.path("rounds").asInt());
                long revision = written.path("revision").asLong();
                var edited =
                        service.edit(
                                id,
                                Json.object(
                                        Map.of(
                                                "chapter",
                                                1,
                                                "revision",
                                                revision,
                                                "title",
                                                "手动标题",
                                                "manuscript",
                                                "手动修改的正文")));
                assertEquals(revision + 1, edited.path("revision").asLong());
                assertThrows(
                        IllegalStateException.class,
                        () ->
                                service.edit(
                                        id,
                                        Json.object(
                                                Map.of(
                                                        "chapter",
                                                        1,
                                                        "revision",
                                                        revision,
                                                        "title",
                                                        "过期",
                                                        "manuscript",
                                                        "不应覆盖"))));
                var restored =
                        service.restore(
                                id,
                                Json.object(Map.of("revision", revision + 1, "target", revision)));
                assertEquals(revision + 2, restored.path("revision").asLong());
                assertNotEquals(
                        "手动修改的正文", restored.path("chapters").path("1").path("manuscript").asText());
                service.preferences(id, Json.object(Map.of("personality", "果断但不信任自己")));
                assertEquals(
                        "果断但不信任自己", service.view(id).path("brief").path("personality").asText());
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void actualCodeToolCannotStartUntilExactApprovalAndDenialDoesNotExecute(boolean approve)
            throws Exception {
        var store = new ProjectStore(temporary);
        var project = store.create("审批");
        String id = project.data.path("id").asText();
        var started = new AtomicInteger();
        merak.model.ModelGateway gateway =
                (request, options) -> {
                    boolean inspected =
                            request.context().stream()
                                    .anyMatch(
                                            message ->
                                                    message.source() == AgentMessage.Source.TOOL);
                    AgentAction action =
                            inspected
                                    ? new AgentAction.Finish(
                                            merak.api.Values.copyOf(
                                                    Map.of(
                                                            "plan",
                                                            "核对结果",
                                                            "reply",
                                                            "断言已完成",
                                                            "suggestions",
                                                            List.of())))
                                    : new AgentAction.CallTools(
                                            List.of(
                                                    new ToolCall(
                                                            "verify",
                                                            NovelTools.VERIFY,
                                                            merak.api.Values.of(
                                                                    "code",
                                                                    "assert story['chapter'] == 1"))));
                    return immediate(new ModelResponse(action, new ModelResponse.Usage(2, 2, 0)));
                };
        try (var dispatcher = BoundedBlockingDispatcher.platform(1, 2);
                var engine = MerakEngine.createAndStart()) {
            var tools =
                    new NovelTools(
                            HttpClient.newHttpClient(), dispatcher, temporary.resolve("runtime"));
            var allowed = Json.object(Map.of("kind", "discuss", "text", "校验章节"));
            try (var service =
                    new NovelService(
                            store,
                            engine,
                            gateway,
                            tools,
                            () ->
                                    new ModelSettings(
                                            URI.create("http://localhost/v1"), "contract", ""))) {
                // Editor has no code capability: malicious model requests are rejected by Merak
                // before approval or execution.
                service.action(id, allowed);
                idle(service, id);
                assertEquals("failed", service.view(id).path("status").asText());
                assertTrue(service.view(id).path("approvals").isEmpty());
            }
            var toolRegistry =
                    tools.registry(
                            project,
                            () -> Json.object(Map.of("chapter", 1)),
                            event -> started.incrementAndGet());
            var definition =
                    new AgentDefinition(
                            new merak.graph.TaskReference("model", "1"),
                            (request, context) ->
                                    CompletableFuture.completedStage(
                                            request.context().stream()
                                                            .anyMatch(
                                                                    m ->
                                                                            m.source()
                                                                                    == AgentMessage
                                                                                            .Source
                                                                                            .TOOL)
                                                    ? new ModelResponse(
                                                            new AgentAction.Finish(
                                                                    merak.api.Values.of(
                                                                            "ok", true)),
                                                            new ModelResponse.Usage(1, 1, 0))
                                                    : new ModelResponse(
                                                            new AgentAction.CallTools(
                                                                    List.of(
                                                                            new ToolCall(
                                                                                    "code",
                                                                                    NovelTools
                                                                                            .VERIFY,
                                                                                    merak.api.Values
                                                                                            .of(
                                                                                                    "code",
                                                                                                    "assert story['chapter'] == 1")))),
                                                            new ModelResponse.Usage(1, 1, 0))),
                            merak.api.Values.empty(),
                            "rules",
                            toolRegistry,
                            Set.of(NovelTools.VERIFY),
                            Set.of("novel.tools"),
                            merak.graph.ConfigurationSchema.anyObject(),
                            AgentLimits.defaults(),
                            merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                            java.util.Optional.empty());
            var handle =
                    engine.submit(AgentJobs.job("approval", definition, AgentInput.goal("check")));
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (handle.waitSnapshots().values().stream()
                    .noneMatch(wait -> wait.phase() == merak.api.WaitSnapshot.Phase.WAITING)) {
                if (System.nanoTime() > until) fail("No approval");
                Thread.sleep(2);
            }
            assertEquals(0, started.get());
            var wait =
                    handle.waitSnapshots().values().stream()
                            .filter(row -> row.phase() == merak.api.WaitSnapshot.Phase.WAITING)
                            .findFirst()
                            .orElseThrow();
            var hash = wait.request().metadata().require("contentHash", String.class);
            handle.signal(
                            wait.event(
                                    UUID.randomUUID(),
                                    merak.api.Values.copyOf(
                                            Map.of("approved", approve, "contentHash", hash))))
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            var result = handle.await();
            assertEquals(approve, result.isSucceed());
            assertEquals(approve ? 2 : 0, started.get());
        }
    }

    static <T> merak.external.ExternalCall<T> immediate(T value) {
        return new merak.external.ExternalCall<>() {
            public CompletionStage<T> result() {
                return CompletableFuture.completedStage(value);
            }

            public CompletionStage<T> completion() {
                return result();
            }

            public CompletionStage<Void> settled() {
                return CompletableFuture.completedStage(null);
            }

            public boolean cancel() {
                return false;
            }
        };
    }

    @Test
    void loopbackHttpApiRequiresSessionTokenAndNeverReturnsOrForwardsStoredKeyToANewHost()
            throws Exception {
        var settings =
                new ModelSettings(
                        URI.create("https://provider.example/v1"),
                        "deepseek-v4-flash-v2",
                        "test-private-key");
        try (var server =
                new NovelServer(0, temporary, settings, NovelRuntime.configuration(Map.of()))) {
            server.start();
            var client = HttpClient.newHttpClient();
            String base = "http://127.0.0.1:" + server.port();
            var bootstrap =
                    client.send(
                            HttpRequest.newBuilder(URI.create(base + "/api/bootstrap"))
                                    .GET()
                                    .build(),
                            HttpResponse.BodyHandlers.ofString());
            assertFalse(bootstrap.body().contains("test-private-key"));
            var token = Json.parse(bootstrap.body().getBytes()).path("token").asText();
            var noToken =
                    client.send(
                            HttpRequest.newBuilder(URI.create(base + "/api/projects"))
                                    .header("Content-Type", "application/json")
                                    .POST(HttpRequest.BodyPublishers.ofString("{}"))
                                    .build(),
                            HttpResponse.BodyHandlers.ofString());
            assertEquals(403, noToken.statusCode());
            var change =
                    client.send(
                            HttpRequest.newBuilder(URI.create(base + "/api/config"))
                                    .header("Content-Type", "application/json")
                                    .header("X-Novelist-Token", token)
                                    .POST(
                                            HttpRequest.BodyPublishers.ofByteArray(
                                                    Json.bytes(
                                                            Map.of(
                                                                    "baseUrl",
                                                                    "https://different.example/v1",
                                                                    "model",
                                                                    "deepseek-v4-flash-v2"))))
                                    .build(),
                            HttpResponse.BodyHandlers.ofString());
            assertEquals(200, change.statusCode());
            assertFalse(Json.parse(change.body().getBytes()).path("hasKey").asBoolean());
        }
    }
}

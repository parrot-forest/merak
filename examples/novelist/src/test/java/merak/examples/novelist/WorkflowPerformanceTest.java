package merak.examples.novelist;

import com.fasterxml.jackson.databind.node.ObjectNode;
import merak.MerakConfigurator;
import merak.MerakEngine;
import merak.external.executor.BoundedBlockingDispatcher;
import merak.model.ModelGateway;
import merak.agent.AgentAction;
import merak.agent.ModelResponse;
import merak.api.Values;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.net.http.HttpClient;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class WorkflowPerformanceTest {
    @TempDir Path temporary;

    private static ObjectNode story() {
        return Json.object(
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
    }

    @Test
    void revisionReusesDesignAndSettingChangeInvalidatesIt() throws Exception {
        try (var fixture = new WorkflowTest.Fixture(false, false);
                var dispatcher = BoundedBlockingDispatcher.platform(2, 8);
                var engine =
                        MerakEngine.createAndStart(
                                MerakConfigurator.builder()
                                        .workerThreads(1)
                                        .maxMaterializedNodes(1)
                                        .build())) {
            var store = new ProjectStore(temporary);
            var project = store.create("复用验证");
            var http = HttpClient.newHttpClient();
            var actual = new ChatGateway(http, fixture::settings, event -> {});
            var planningCalls = new AtomicInteger();
            var allCalls = new AtomicInteger();
            ModelGateway gateway =
                    (request, options) -> {
                        allCalls.incrementAndGet();
                        if (List.of("planner", "characters")
                                .contains(request.configuration().require("role", String.class))) {
                            planningCalls.incrementAndGet();
                        }
                        return actual.execute(request, options);
                    };
            var workflow =
                    new TeamWorkflow(
                            engine,
                            gateway,
                            new NovelTools(http, dispatcher, temporary.resolve("runtime")));
            var first =
                    workflow.write(project, story())
                            .completion()
                            .toCompletableFuture()
                            .get(10, TimeUnit.SECONDS);
            assertTrue(first.isSucceed(), () -> String.valueOf(first.cause()));
            assertEquals(8, allCalls.get());
            assertEquals(2, planningCalls.get());
            var state = Json.object(first.result().require("story", Map.class));
            assertTrue(StoryDesign.reusable(state));
            var second =
                    workflow.write(project, state)
                            .completion()
                            .toCompletableFuture()
                            .get(10, TimeUnit.SECONDS);
            assertTrue(second.isSucceed(), () -> String.valueOf(second.cause()));
            assertEquals(14, allCalls.get());
            assertEquals(2, planningCalls.get(), "修订应复用既有人物和大纲");
            ((ObjectNode) state.path("brief")).put("personality", "果断");
            assertFalse(StoryDesign.reusable(state));
            var third =
                    workflow.write(project, state)
                            .completion()
                            .toCompletableFuture()
                            .get(10, TimeUnit.SECONDS);
            assertTrue(third.isSucceed(), () -> String.valueOf(third.cause()));
            assertEquals(4, planningCalls.get(), "设定变化必须重新准备");
            assertEquals(allCalls.get(), project.data.path("modelTrace").size());
            for (var trace : project.data.path("modelTrace")) {
                assertEquals("completed", trace.path("status").asText());
                assertTrue(trace.path("elapsedNanos").asLong() > 0);
                assertTrue(trace.has("inputTokens"));
                assertFalse(trace.has("prompt"));
            }
        }
    }

    @Test
    void reuseRequiresCompleteMatchingArtifactsAndCanBeExplicitlyDisabled() {
        var state = story();
        state.set("designBasis", state.path("brief").deepCopy());
        state.set(
                "outline",
                Json.MAPPER.valueToTree(
                        List.of(
                                Map.of("number", 1, "title", "一", "summary", "开端"),
                                Map.of("number", 2, "title", "二", "summary", "冲突"),
                                Map.of("number", 3, "title", "三", "summary", "收束"))));
        state.set(
                "cast",
                Json.MAPPER.valueToTree(
                        List.of(
                                Map.of(
                                        "name",
                                        "林舟",
                                        "personality",
                                        "克制",
                                        "desire",
                                        "真相",
                                        "flaw",
                                        "犹豫"))));
        assertTrue(StoryDesign.reusable(state));
        state.put("refreshDesign", true);
        assertFalse(StoryDesign.reusable(state));
        state.put("refreshDesign", false);
        ((ObjectNode) state.path("outline").get(1)).put("number", 1);
        assertFalse(StoryDesign.reusable(state));
    }

    @Test
    void repeatedPlansStopAfterTwoRealResponsesAndKeepTheirUsage() throws Exception {
        var calls = new AtomicInteger();
        try (var fixture = new WorkflowTest.Fixture(false, false);
                var dispatcher = BoundedBlockingDispatcher.platform(2, 8);
                var engine = MerakEngine.createAndStart()) {
            var store = new ProjectStore(temporary);
            var project = store.create("计划收敛");
            var http = HttpClient.newHttpClient();
            var actual = new ChatGateway(http, fixture::settings, event -> {});
            ModelGateway gateway =
                    (request, options) -> {
                        if (request.configuration()
                                .require("role", String.class)
                                .equals("characters")) {
                            calls.incrementAndGet();
                            return ServiceContractTest.immediate(
                                    new ModelResponse(
                                            new AgentAction.Continue(
                                                    Values.of("plan", "尚未执行，再次计划")),
                                            new ModelResponse.Usage(7, 3, 0)));
                        }
                        return actual.execute(request, options);
                    };
            var workflow =
                    new TeamWorkflow(
                            engine,
                            gateway,
                            new NovelTools(http, dispatcher, temporary.resolve("runtime")));
            var result =
                    workflow.write(project, story())
                            .completion()
                            .toCompletableFuture()
                            .get(10, TimeUnit.SECONDS);
            assertFalse(result.isSucceed());
            assertEquals(2, calls.get());
            long characterTokens = 0;
            for (var trace : project.copy().path("modelTrace")) {
                if (trace.path("role").asText().equals("characters")) {
                    characterTokens +=
                            trace.path("inputTokens").asLong()
                                    + trace.path("outputTokens").asLong();
                }
            }
            assertEquals(20, characterTokens, "提前终止不能抹去实际模型用量");
        }
    }

    @Test
    void explicitStartIntentDoesNotAddAnotherEditorConversationAfterSetup() {
        assertEquals("write", NovelService.resolveAction("discuss", "开始写吧", 4));
        assertEquals("discuss", NovelService.resolveAction("discuss", "开始写吧", 3));
        assertEquals("discuss", NovelService.resolveAction("discuss", "讨论如何开始写", 4));
        assertEquals("revise", NovelService.resolveAction("revise", "开始写吧", 4));
    }
}

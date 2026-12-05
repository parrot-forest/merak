package merak.examples.novelist;

import merak.*;
import merak.api.*;
import merak.external.executor.BoundedBlockingDispatcher;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.io.TempDir;
import java.net.http.HttpClient;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import static org.junit.jupiter.api.Assertions.*;

@EnabledIfSystemProperty(named = "novelist.live", matches = "true")
@Timeout(600)
class LiveModelTest {
    @TempDir Path data;

    @Test
    void actualDeepSeekInterviewsAndWritesAChapterWithExplicitToolApproval() throws Exception {
        var selected = ModelSettings.environment();
        assertTrue(selected.configured());
        assertEquals("deepseek-v4-flash-v2", selected.model());
        var report = Json.object();
        report.put("success", false);
        report.put("model", selected.model());
        var approvals = new ArrayList<String>();
        var store = new ProjectStore(data);
        var project = store.create("站台上的最后一封信");
        var http = HttpClient.newHttpClient();
        try (var dispatcher = BoundedBlockingDispatcher.platform(2, 8);
                var engine = MerakEngine.createAndStart();
                var service =
                        new NovelService(
                                store,
                                engine,
                                new ChatGateway(http, () -> selected, event -> {}),
                                new NovelTools(http, dispatcher, data.resolve("runtime")),
                                () -> selected)) {
            for (String choice :
                    List.of(
                            "现实悬疑：一位退休列车员在旧站台发现寄给自己的信",
                            "三章",
                            "退休列车员林舟和年轻的失物招领员小满",
                            "林舟严谨克制，却害怕承认自己曾经犯错")) {
                service.action(
                        project.data.path("id").asText(),
                        Json.object(Map.of("kind", "answer", "text", choice)));
                waitIdle(service, project, approvals);
                assertEquals(
                        "idle",
                        project.copy().path("status").asText(),
                        () -> project.copy().path("error").asText());
                System.out.println(
                        "Live interview stage " + project.copy().path("stage").asInt() + " passed");
            }
            assertEquals(4, project.copy().path("stage").asInt());
            service.action(
                    project.data.path("id").asText(),
                    Json.object(
                            Map.of(
                                    "kind",
                                    "write",
                                    "chapter",
                                    1,
                                    "text",
                                    "写一个有具体行动和对话的开场。审校先检查实际正文，并申请运行Python断言验证正文非空以及人物姓名。")));
            waitIdle(service, project, approvals);
            var snapshot = project.copy();
            assertEquals(
                    "idle",
                    snapshot.path("status").asText(),
                    () -> snapshot.path("error").asText());
            assertTrue(
                    snapshot.path("chapters").path("1").path("manuscript").asText().length() > 300);
            assertEquals(3, snapshot.path("outline").size());
            assertFalse(snapshot.path("cast").isEmpty());
            assertTrue(approvals.contains("code.verify"), "Expected a real code approval");
            report.put("success", true);
            report.put(
                    "chapterCharacters",
                    snapshot.path("chapters").path("1").path("manuscript").asText().length());
            report.put("rounds", snapshot.path("rounds").asInt());
            report.set("usage", snapshot.path("usage"));
            report.set("approvedTools", Json.MAPPER.valueToTree(approvals));
            report.set("activity", snapshot.path("activity"));
        } finally {
            var snapshot = project.copy();
            report.set("usage", snapshot.path("usage"));
            report.set("activity", snapshot.path("activity"));
            report.put("status", snapshot.path("status").asText());
            report.put("error", snapshot.path("error").asText());
            report.set("approvedTools", Json.MAPPER.valueToTree(approvals));
            var output = Path.of("target/live-model-report.json");
            Files.createDirectories(output.getParent());
            Files.write(output, Json.bytes(report));
        }
    }

    private static void waitIdle(
            NovelService service, ProjectStore.Project project, List<String> approvals)
            throws Exception {
        long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(8);
        var seen = new HashSet<String>();
        while (true) {
            var state = service.view(project.data.path("id").asText());
            if (!Set.of("running", "waiting").contains(state.path("status").asText())) return;
            for (var approval : state.path("approvals"))
                if (seen.add(approval.path("id").asText())) {
                    for (var call : approval.path("action").path("calls")) {
                        String type = call.path("tool").path("type").asText();
                        assertTrue(Set.of("reference.search", "code.verify").contains(type));
                        approvals.add(type);
                        System.out.println("Explicitly approving live tool " + type);
                    }
                    service.approve(
                            project.data.path("id").asText(),
                            Json.object(
                                    Map.of(
                                            "waitId",
                                            approval.path("id").asText(),
                                            "contentHash",
                                            approval.path("contentHash").asText(),
                                            "approved",
                                            true)));
                }
            if (System.nanoTime() > deadline) {
                service.cancel(project.data.path("id").asText());
                fail("Live workflow timeout");
            }
            Thread.sleep(100);
        }
    }
}

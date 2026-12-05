package merak.examples.novelist;

import merak.external.executor.BoundedBlockingDispatcher;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import java.net.http.HttpClient;
import java.nio.file.*;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class ToolAndStoreTest {
    @TempDir Path temporary;

    @Test
    void actualPythonAssertionsAreBoundToHostStoryAndCannotImportExecuteOrReadFiles()
            throws Exception {
        try (var dispatcher = BoundedBlockingDispatcher.platform(1, 2)) {
            var tools = new NovelTools(HttpClient.newHttpClient(), dispatcher, temporary);
            var story = Json.object(Map.of("manuscript", "真实的稿件", "chapter", 1));
            assertTrue(
                    tools.verify(
                                    "assert len(story['manuscript']) == 5\nassert story['chapter'] == 1",
                                    story)
                            .require("passed", Boolean.class));
            for (String code :
                    List.of(
                            "import os",
                            "assert __import__('os')",
                            "assert story.__class__",
                            "while True: pass",
                            "assert [x for x in story]",
                            "assert open('/tmp/file')",
                            "assert 2 ** 999999999",
                            "assert len(story['manuscript']) == 999"))
                assertFalse(tools.verify(code, story).require("passed", Boolean.class), code);
            try (var files = Files.list(temporary)) {
                assertFalse(
                        files.anyMatch(
                                path -> path.getFileName().toString().startsWith("assert-input-")));
            }
        }
    }

    @Test
    void projectRestartRetainsChapterAndMarksActiveWorkInterruptedWithoutReplaying()
            throws Exception {
        var store = new ProjectStore(temporary);
        var project = store.create("重启测试");
        synchronized (project) {
            ProjectStore.installChapter(project, 1, "第一章", "实际保存的正文", "user");
            project.data.put("status", "running");
            store.save(project);
        }
        var restarted = new ProjectStore(temporary);
        var loaded = restarted.get(project.data.path("id").asText()).copy();
        assertEquals("interrupted", loaded.path("status").asText());
        assertEquals("实际保存的正文", loaded.path("chapters").path("1").path("manuscript").asText());
        assertEquals(1, loaded.path("versions").size());
        assertEquals(0, loaded.path("usage").path("modelCalls").asInt());
        assertThrows(IllegalArgumentException.class, () -> restarted.get("../../elsewhere"));
    }

    @Test
    void modelSettingsNeverExposeCredentialsAndRequireExplicitHttpOptIn() {
        var settings =
                new ModelSettings(
                        java.net.URI.create("https://example.com/v1"),
                        "deepseek-v4-flash-v2",
                        "private-test-value");
        assertFalse(settings.status().toString().contains("private-test-value"));
        assertFalse(settings.toString().contains("private-test-value"));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new ModelSettings(
                                java.net.URI.create("http://example.com/v1"), "model", "secret"));
    }

    @Test
    void dedicatedConfigurationDoesNotReuseUnrelatedOrDifferentEndpointCredentials()
            throws Exception {
        var file = temporary.resolve("connection.json");
        var empty = ModelSettings.load(Map.of("OPENAI_API_KEY", "unrelated-key"), file);
        assertFalse(empty.configured());
        assertEquals("", empty.apiKey());
        assertEquals("deepseek-v4-flash-v2", empty.model());
        Files.write(
                file,
                Json.bytes(
                        Map.of(
                                "baseUrl",
                                "https://first.example/v1",
                                "apiKey",
                                "saved-private-key")));
        assertEquals("saved-private-key", ModelSettings.load(Map.of(), file).apiKey());
        var changed =
                ModelSettings.load(Map.of("NOVEL_BASE_URL", "https://second.example/v1"), file);
        assertFalse(changed.configured());
        assertEquals("", changed.apiKey());
        var explicit =
                ModelSettings.load(
                        Map.of(
                                "NOVEL_BASE_URL",
                                "https://second.example/v1",
                                "NOVEL_API_KEY",
                                "explicit-key"),
                        file);
        assertTrue(explicit.configured());
        assertEquals("explicit-key", explicit.apiKey());
    }
}

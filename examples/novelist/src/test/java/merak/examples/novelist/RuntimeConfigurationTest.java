package merak.examples.novelist;

import merak.runtime.BackendId;
import merak.runtime.ExecutionMode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class RuntimeConfigurationTest {
    @TempDir Path temporary;

    @Test
    void hostSettingsAreSeparateFromModelSettingsAndRejectUnknownImplementations() {
        var configuration =
                NovelRuntime.configuration(
                        Map.of("NOVEL_BACKEND", "EXECUTOR", "NOVEL_EXECUTION", "NATIVE_ASYNC"));
        assertEquals(BackendId.EXECUTOR, configuration.runtime().defaultBackend());
        assertEquals(Set.of(BackendId.EXECUTOR), configuration.runtime().allowedBackends());
        assertEquals(
                ExecutionMode.NATIVE_ASYNC,
                configuration
                        .executionProfileCatalog()
                        .get(configuration.defaultExecutionProfile())
                        .mode());
        assertThrows(
                IllegalArgumentException.class,
                () -> NovelRuntime.configuration(Map.of("NOVEL_BACKEND", "unknown")));
        assertThrows(
                IllegalArgumentException.class,
                () -> NovelRuntime.configuration(Map.of("NOVEL_EXECUTION", "unbounded")));
    }

    @Test
    void projectDirectoryFailureClosesTheAlreadyStartedRuntime() throws Exception {
        var regularFile = temporary.resolve("not-a-directory");
        Files.writeString(regularFile, "test fixture");
        var before =
                Thread.getAllStackTraces().keySet().stream()
                        .filter(thread -> thread.getName().startsWith("merak-"))
                        .collect(Collectors.toSet());
        var configuration = NovelRuntime.configuration(Map.of("NOVEL_BACKEND", "EXECUTOR"));
        assertThrows(
                java.io.IOException.class,
                () ->
                        new NovelServer(
                                0,
                                regularFile,
                                new ModelSettings(
                                        URI.create("http://127.0.0.1:1/v1"), "local-fixture", ""),
                                configuration));
        assertTimeoutPreemptively(
                Duration.ofSeconds(5),
                () -> {
                    while (Thread.getAllStackTraces().keySet().stream()
                            .anyMatch(
                                    thread ->
                                            thread.isAlive()
                                                    && thread.getName().startsWith("merak-")
                                                    && !before.contains(thread))) {
                        Thread.sleep(1);
                    }
                });
    }
}

package example;

import merak.MerakEngine;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class ConsumerTest {
    @Test void publishedJarContainsOnlyTheUnifiedEntryAndApi() throws Exception {
        var path = java.nio.file.Path.of(MerakEngine.class.getProtectionDomain().getCodeSource().getLocation().toURI());
        try (var jar = new java.util.jar.JarFile(path.toFile())) {
            assertEquals(java.util.List.of("merak/MerakEngine.class"), jar.stream()
                    .map(java.util.jar.JarEntry::getName).filter(name -> name.endsWith("Engine.class")).toList());
            for (String absent : java.util.List.of("merak/graph/api/", "merak/core/executor/",
                    "merak/core/job/Job.class", "merak/core/job/JobStatus.class", "merak/api/TaskContext.class")) {
                assertTrue(jar.stream().noneMatch(entry -> entry.getName().startsWith(absent)), absent);
            }
        }
    }
    @Test void strategyDagUsesTheSamePublishedEngine() throws Exception {
        assertEquals(42, StrategyDagExample.run());
        assertTrue(merak.MerakEngine.class.getProtectionDomain().getCodeSource().getLocation().getPath().endsWith(".jar"));
    }
    @Test void usesPublishedJarWithOnlyPublicTransitiveDependencies() throws Exception {
        assertEquals(42, Main.run());
        assertTrue(MerakEngine.class.getProtectionDomain().getCodeSource().getLocation().getPath().endsWith(".jar"));
    }
}

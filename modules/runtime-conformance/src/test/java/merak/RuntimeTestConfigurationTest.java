package merak;

import merak.api.MerakJob;
import merak.graph.ActorAgentGraph;
import merak.RuntimeTestConfiguration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/** 证明中立用例的实际配置来自测试矩阵，业务代码仍由统一worker执行。 */
@Timeout(15)
class RuntimeTestConfigurationTest {
    @Test
    void declaredNeutralSourcesCannotBypassTheSelectedRuntimeWithDefaultFactories()
            throws Exception {
        var contract =
                new com.fasterxml.jackson.databind.ObjectMapper()
                        .readTree(
                                java.nio.file.Path.of("docs/RUNTIME-NEUTRAL-TEST-MIGRATION.json")
                                        .toFile());
        var names = new java.util.HashSet<String>();
        for (String group : List.of("migrated_sources", "platform_mechanism_sources")) {
            assertTrue(contract.required(group).size() > 0);
            for (var entry : contract.required(group)) {
                String name = entry.asText();
                assertTrue(names.add(name), "Duplicate conformance source: " + name);
                var path =
                        java.nio.file.Path.of("modules/runtime-conformance/src/test/java/merak")
                                .resolve(name);
                String source = java.nio.file.Files.readString(path);
                assertFalse(source.contains("MerakEngine.createAndStart()"), name);
                assertFalse(source.contains("MerakConfigurator.defaultConf()"), name);
                assertTrue(source.contains("RuntimeTestConfiguration."), name);
            }
        }
    }

    @Test
    void selectedBackendUsesTheSharedKernelAndKeepsBusinessOffCoordinationThreads()
            throws Exception {
        var executedOn = new CompletableFuture<String>();
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "business",
                                List.of(),
                                () ->
                                        context ->
                                                executedOn.complete(
                                                        Thread.currentThread().getName()))
                        .build();
        try (var engine = MerakEngine.createAndStart(RuntimeTestConfiguration.builder().build())) {
            assertEquals(
                    RuntimeTestConfiguration.backend(),
                    engine.configuration().runtime().defaultBackend());
            var handle = engine.submit(MerakJob.of("selected-runtime", graph));
            assertTrue(handle.await().isSucceed());
            assertEquals(
                    RuntimeTestConfiguration.backend(), handle.executionDescriptor().backend());
            var selectedProfile =
                    handle.executionDescriptor()
                            .executionProfiles()
                            .get(handle.executionDescriptor().defaultExecutionProfile());
            assertEquals(RuntimeTestConfiguration.executionMode(), selectedProfile.mode());
            assertTrue(
                    executedOn
                            .get(5, TimeUnit.SECONDS)
                            .startsWith(RuntimeTestConfiguration.workerPrefix()));
        }
        assertEquals(
                merak.runtime.BackendId.AKKA,
                MerakConfigurator.defaultConf().runtime().defaultBackend());
    }
}

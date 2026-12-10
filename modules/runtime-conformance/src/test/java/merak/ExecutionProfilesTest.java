package merak;

import merak.api.MerakJob;
import merak.api.RunOptions;
import merak.graph.ActorAgentGraph;
import merak.graph.NodeExecutionPolicy;
import merak.graph.RetryPolicy;
import merak.runtime.ExecutionMode;
import merak.runtime.ExecutionProfile;
import merak.RuntimeTestConfiguration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class ExecutionProfilesTest {
    private static ExecutionProfile profile(String id, ExecutionMode mode) {
        return new ExecutionProfile(id, 1, mode, 1, 4);
    }

    @Test
    void hostCatalogIsImmutableAndRejectsDuplicateOrUnregisteredDefaultProfiles() {
        var source = new ArrayList<>(List.of(profile("sdk", ExecutionMode.NATIVE_ASYNC)));
        var configuration = MerakConfigurator.builder().executionProfiles(source).build();
        source.clear();
        assertEquals(2, configuration.executionProfileCatalog().size());
        assertThrows(
                UnsupportedOperationException.class,
                () -> configuration.executionProfileCatalog().clear());
        assertThrows(
                UnsupportedOperationException.class,
                () -> configuration.executionProfiles().clear());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        MerakConfigurator.builder()
                                .executionProfiles(
                                        List.of(profile("platform", ExecutionMode.PLATFORM)))
                                .build()
                                .validate());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        MerakConfigurator.builder()
                                .executionProfiles(
                                        List.of(
                                                profile("sdk", ExecutionMode.PLATFORM),
                                                profile("sdk", ExecutionMode.NATIVE_ASYNC)))
                                .build()
                                .validate());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        MerakConfigurator.builder()
                                .defaultExecutionProfile("unknown")
                                .build()
                                .validate());
    }

    @Test
    void explicitRunDefaultAndNodeProfilesRouteThroughTheSameBusinessPipeline() throws Exception {
        var firstThread = new CompletableFuture<String>();
        var secondThread = new CompletableFuture<String>();
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "first",
                                List.of(),
                                () ->
                                        context ->
                                                firstThread.complete(
                                                        Thread.currentThread().getName()))
                        .policyNode(
                                "second",
                                List.of("first"),
                                new NodeExecutionPolicy(
                                        Duration.ZERO, Duration.ZERO, RetryPolicy.none(), "native"),
                                () ->
                                        context ->
                                                secondThread.complete(
                                                        Thread.currentThread().getName()))
                        .build();
        var configuration =
                RuntimeTestConfiguration.builder()
                        .executionProfiles(
                                List.of(
                                        profile("sdk", ExecutionMode.PLATFORM),
                                        profile("native", ExecutionMode.NATIVE_ASYNC)))
                        .build();
        try (var engine = MerakEngine.createAndStart(configuration)) {
            var handle =
                    engine.submit(
                            MerakJob.of("profiles", graph),
                            RunOptions.builder().executionProfile("sdk").build());
            assertTrue(handle.await().isSucceed());
            assertTrue(firstThread.get(5, TimeUnit.SECONDS).contains("-sdk-"));
            assertTrue(secondThread.get(5, TimeUnit.SECONDS).contains("-native-"));
            assertEquals(
                    "native",
                    handle.plan()
                            .orElseThrow()
                            .nodes()
                            .get("second")
                            .executionPolicy()
                            .executionProfile());
        }
    }

    @Test
    void unknownRunAndNodeProfilesFailBeforeAnyTaskFactoryOrBusinessEffect() {
        var factories = new AtomicInteger();
        var policy =
                new NodeExecutionPolicy(
                        Duration.ZERO, Duration.ZERO, RetryPolicy.none(), "unknown");
        var graph =
                ActorAgentGraph.builder()
                        .policyNode(
                                "blocked",
                                List.of(),
                                policy,
                                () -> {
                                    factories.incrementAndGet();
                                    return context -> fail("Unknown profile executed business");
                                })
                        .build();
        try (var engine = MerakEngine.createAndStart(RuntimeTestConfiguration.builder().build())) {
            assertThrows(
                    IllegalArgumentException.class,
                    () -> engine.submit(MerakJob.of("unknown-node-profile", graph)));
            var ordinary =
                    MerakJob.of(
                            "unknown-run-profile",
                            ActorAgentGraph.builder()
                                    .node(
                                            "task",
                                            List.of(),
                                            () -> {
                                                factories.incrementAndGet();
                                                return context -> {};
                                            })
                                    .build());
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            engine.submit(
                                    ordinary,
                                    RunOptions.builder().executionProfile("unknown").build()));
            assertEquals(0, engine.activeJobCount());
            assertEquals(0, engine.materializedNodeCount());
        }
        assertEquals(0, factories.get());
    }

    @Test
    void missingVirtualModuleOrUnsupportedJdkDoesNotSilentlyUsePlatformThreads() {
        var configuration =
                RuntimeTestConfiguration.builder()
                        .executionProfiles(List.of(profile("virtual", ExecutionMode.VIRTUAL)))
                        .defaultExecutionProfile("virtual")
                        .build();
        boolean installed =
                java.util.ServiceLoader.load(merak.runtime.spi.TaskDispatcherProvider.class)
                        .stream()
                        .map(java.util.ServiceLoader.Provider::get)
                        .anyMatch(
                                provider -> provider.descriptor().mode() == ExecutionMode.VIRTUAL);
        if (Runtime.version().feature() < 21 || !installed) {
            assertThrows(
                    IllegalStateException.class, () -> MerakEngine.createAndStart(configuration));
        } else {
            try (var engine = MerakEngine.createAndStart(configuration)) {
                assertEquals("virtual", engine.configuration().defaultExecutionProfile());
            }
        }
    }
}

package merak;

import com.fasterxml.jackson.databind.ObjectMapper;
import merak.api.BackendStatistics;
import merak.api.MerakJob;
import merak.api.ResourceStatistics;
import merak.api.RuntimeStatistics;
import merak.graph.ActorAgentGraph;
import merak.runtime.BackendId;
import merak.runtime.RuntimeConfiguration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class RuntimeStatisticsTest {
    @ParameterizedTest
    @EnumSource(BackendId.class)
    void logicalNodeAdmissionIsSeparatedFromNativeActorsAndActualThreads(BackendId backend)
            throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var configuration = new RuntimeConfiguration(backend, Set.of(backend), 2, 64, 64, 8);
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "work",
                                List.of(),
                                () ->
                                        context -> {
                                            entered.countDown();
                                            assertTrue(release.await(5, TimeUnit.SECONDS));
                                        })
                        .build();
        var engine =
                MerakEngine.createAndStart(
                        MerakConfigurator.builder()
                                .runtime(configuration)
                                .workerThreads(1)
                                .build());
        try {
            var handle = engine.submit(MerakJob.of("resource-observation", graph));
            try {
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                var resources = engine.resourceStatistics();
                assertEquals(1, resources.admittedNodes());
                assertEquals(1, resources.reservedNodeCells());
                assertEquals(1, resources.materializedNodeCells());
                assertEquals(1, resources.reservedRunCells());
                var runtime = engine.runtimeStatistics();
                assertEquals(Set.of(backend), runtime.backends().keySet());
                var observed = runtime.backends().get(backend);
                assertEquals(backend, observed.backend());
                assertEquals(2, observed.configuredCoordinationThreads());
                assertTrue(observed.liveCoordinationThreads() > 0);
                assertTrue(observed.materializedControlCells() >= 3);
                if (backend == BackendId.AKKA) {
                    assertTrue(
                            observed.registeredApplicationActors()
                                    >= observed.materializedControlCells());
                } else {
                    assertEquals(0, observed.registeredApplicationActors());
                }
                assertFalse(observed.terminated());
            } finally {
                release.countDown();
            }
            assertTrue(handle.await().isSucceed());
        } finally {
            release.countDown();
            engine.close();
        }
        var closed = engine.runtimeStatistics();
        assertEquals(0, closed.reservedControlCells());
        assertTrue(closed.controlAdmissionClosed());
        assertEquals(0, closed.backends().get(backend).registeredApplicationActors());
        assertTrue(closed.backends().get(backend).terminated());
    }

    @Test
    void resourceJsonAndConstructionExposeOneNeutralContract() throws Exception {
        assertEquals(1, ResourceStatistics.class.getConstructors().length);
        var components =
                java.util.Arrays.stream(ResourceStatistics.class.getRecordComponents())
                        .map(java.lang.reflect.RecordComponent::getName)
                        .collect(java.util.stream.Collectors.toSet());
        assertTrue(
                components.containsAll(
                        Set.of(
                                "reservedNodeCells",
                                "materializedNodeCells",
                                "reservedRunCells",
                                "maxNodeCells",
                                "maxRunCells")));
        assertTrue(components.stream().noneMatch(name -> name.contains("Actor")));
        try (var engine = MerakEngine.createAndStart()) {
            var mapper = new ObjectMapper();
            var json = mapper.readTree(mapper.writeValueAsBytes(engine.resourceStatistics()));
            assertTrue(json.has("reservedNodeCells"));
            assertFalse(json.has("reservedNodeActors"));
            assertThrows(
                    com.fasterxml.jackson.databind.exc.UnrecognizedPropertyException.class,
                    () -> mapper.readValue("{\"reservedNodeActors\":0}", ResourceStatistics.class));
        }
    }

    @Test
    void backendStatisticsMapIsFrozenAndRequiresMatchingIdentity() {
        var traffic = new merak.api.ControlTrafficStatistics(0, 0, 0, 0, 0, 0, 0);
        var observed =
                new BackendStatistics(BackendId.EXECUTOR, 2, 0, 0, 0, 0, traffic, 0, 0, true);
        var source = new EnumMap<BackendId, BackendStatistics>(BackendId.class);
        source.put(BackendId.EXECUTOR, observed);
        var statistics = new RuntimeStatistics(8, 0, true, source, Map.of());
        source.clear();
        assertEquals(Set.of(BackendId.EXECUTOR), statistics.backends().keySet());
        assertThrows(UnsupportedOperationException.class, statistics.backends()::clear);
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new RuntimeStatistics(
                                8, 0, true, Map.of(BackendId.AKKA, observed), Map.of()));
    }
}

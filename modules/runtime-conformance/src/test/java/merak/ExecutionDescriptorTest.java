package merak;

import merak.api.MerakJob;
import merak.api.RunOptions;
import merak.api.Values;
import merak.graph.ActorAgentGraph;
import merak.runtime.BackendId;
import merak.runtime.ExecutionDescriptor;
import merak.runtime.ExecutionMode;
import merak.runtime.ExecutionProfile;
import merak.runtime.RuntimeConfiguration;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class ExecutionDescriptorTest {
    private static ExecutionDescriptor descriptor(BackendId backend, int profileVersion) {
        return ExecutionDescriptor.selected(
                backend,
                "sdk",
                Map.of(
                        "sdk",
                        new ExecutionProfile(
                                "sdk", profileVersion, ExecutionMode.NATIVE_ASYNC, 1, 2)),
                ExecutionDescriptor.SelectionReason.EXPLICIT_SUBMISSION);
    }

    @Test
    void descriptorIsImmutableAndRoundTripsTheSingleStrictFormat() {
        var execution = descriptor(BackendId.AKKA, 1);
        assertEquals(execution, ExecutionDescriptor.fromValues(execution.toValues()));
        assertThrows(
                UnsupportedOperationException.class, () -> execution.executionProfiles().clear());
        assertThrows(
                UnsupportedOperationException.class,
                () -> execution.requiredCapabilities().clear());
        assertFalse(execution.toValues().asMap().toString().contains("ThreadPoolExecutor"));
        var raw = new LinkedHashMap<>(execution.toValues().asMap());
        raw.remove("semanticsVersion");
        assertThrows(
                IllegalArgumentException.class,
                () -> ExecutionDescriptor.fromValues(Values.copyOf(raw)));
        raw.put("semanticsVersion", 2);
        assertThrows(
                IllegalArgumentException.class,
                () -> ExecutionDescriptor.fromValues(Values.copyOf(raw)));
    }

    @Test
    void takeoverCanChangeBackendButCannotChangeRequiredProfileVersionsOrDefaultProfile() {
        var source = descriptor(BackendId.AKKA, 1);
        assertDoesNotThrow(
                () -> source.requireCompatibleResources(descriptor(BackendId.EXECUTOR, 1)));
        assertThrows(
                IllegalArgumentException.class,
                () -> source.requireCompatibleResources(descriptor(BackendId.EXECUTOR, 2)));
        var incompatible =
                ExecutionDescriptor.selected(
                        BackendId.EXECUTOR,
                        "cpu",
                        Map.of("cpu", new ExecutionProfile("cpu", 1, ExecutionMode.PLATFORM, 1, 1)),
                        ExecutionDescriptor.SelectionReason.RECOVERY_DEFAULT);
        assertThrows(
                IllegalArgumentException.class,
                () -> source.requireCompatibleResources(incompatible));
    }

    @Test
    void handleKeepsTheActualFixedDecisionAfterTheRuntimeHasClosed() throws Exception {
        var configuration =
                MerakConfigurator.builder()
                        .runtime(
                                new RuntimeConfiguration(
                                        BackendId.AKKA,
                                        Set.of(BackendId.AKKA, BackendId.EXECUTOR),
                                        2,
                                        64,
                                        64,
                                        8))
                        .executionProfiles(
                                List.of(
                                        new ExecutionProfile(
                                                "sdk", 3, ExecutionMode.NATIVE_ASYNC, 1, 2)))
                        .build();
        merak.api.JobHandle handle;
        try (var engine = MerakEngine.createAndStart(configuration)) {
            var graph =
                    ActorAgentGraph.builder().node("task", List.of(), () -> context -> {}).build();
            handle =
                    engine.submit(
                            MerakJob.of("metadata", graph),
                            RunOptions.builder()
                                    .backend(
                                            merak.runtime.BackendSelection.fixed(
                                                    BackendId.EXECUTOR))
                                    .executionProfile("sdk")
                                    .build());
            assertTrue(handle.await().isSucceed());
            var execution = handle.executionDescriptor();
            assertEquals(BackendId.EXECUTOR, execution.backend());
            assertEquals("sdk", execution.defaultExecutionProfile());
            assertEquals(3, execution.executionProfiles().get("sdk").version());
            assertEquals(
                    ExecutionDescriptor.SelectionReason.EXPLICIT_SUBMISSION,
                    execution.selectionReason());
        }
        assertEquals(BackendId.EXECUTOR, handle.executionDescriptor().backend());
    }
}

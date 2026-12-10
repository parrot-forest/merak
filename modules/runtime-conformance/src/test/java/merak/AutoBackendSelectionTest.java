package merak;

import merak.api.MerakJob;
import merak.api.RunOptions;
import merak.api.Values;
import merak.graph.ActorAgentGraph;
import merak.runtime.BackendId;
import merak.runtime.BackendSelection;
import merak.runtime.ExecutionDescriptor;
import merak.runtime.RuntimeConfiguration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class AutoBackendSelectionTest {
    @ParameterizedTest
    @EnumSource(BackendId.class)
    void unpromotedAutomaticPolicyDeterministicallyKeepsTheConfiguredDefault(BackendId configured)
            throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "work",
                                List.of(),
                                () ->
                                        context -> {
                                            entered.countDown();
                                            assertTrue(release.await(8, TimeUnit.SECONDS));
                                        })
                        .build();
        var configuration =
                MerakConfigurator.builder()
                        .runtime(
                                new RuntimeConfiguration(
                                        configured,
                                        Set.of(BackendId.AKKA, BackendId.EXECUTOR),
                                        2,
                                        64,
                                        64,
                                        8))
                        .build();
        try (var engine = MerakEngine.createAndStart(configuration)) {
            try {
                var handle =
                        engine.submit(
                                MerakJob.of("automatic", graph),
                                RunOptions.builder().backend(BackendSelection.automatic()).build());
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                var decision = handle.executionDescriptor();
                assertEquals(configured, decision.backend());
                assertEquals(
                        ExecutionDescriptor.SelectionReason.AUTOMATIC_DEFAULT,
                        decision.selectionReason());
                assertEquals("conservative-auto-1", decision.selectionPolicyVersion());
                assertTrue(
                        engine.runtimeStatistics()
                                        .backends()
                                        .get(configured)
                                        .materializedControlCells()
                                >= 3);
                assertEquals(decision, ExecutionDescriptor.fromValues(decision.toValues()));
                release.countDown();
                assertTrue(handle.await().isSucceed());
                assertEquals(decision, handle.executionDescriptor());
            } finally {
                release.countDown();
            }
        }
    }

    @Test
    void onlyTheTypedSelectionEntryExistsAndUnknownPersistedPolicyIsRejected() throws Exception {
        assertThrows(
                NoSuchMethodException.class,
                () -> RunOptions.Builder.class.getMethod("backend", BackendId.class));
        assertNotNull(RunOptions.Builder.class.getMethod("backend", BackendSelection.class));
        assertThrows(NullPointerException.class, () -> BackendSelection.fixed(null));
        var execution =
                ExecutionDescriptor.selected(
                        BackendId.AKKA,
                        "platform",
                        MerakConfigurator.defaultConf().executionProfileCatalog(),
                        ExecutionDescriptor.SelectionReason.AUTOMATIC_DEFAULT);
        var malformed = new LinkedHashMap<>(execution.toValues().asMap());
        malformed.put("selectionPolicyVersion", "unapproved-2");
        assertThrows(
                IllegalArgumentException.class,
                () -> ExecutionDescriptor.fromValues(Values.copyOf(malformed)));
        malformed.remove("selectionPolicyVersion");
        assertThrows(
                IllegalArgumentException.class,
                () -> ExecutionDescriptor.fromValues(Values.copyOf(malformed)));
    }
}

package merak.agent;

import merak.MerakEngine;
import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class ToolCancellationCapabilityTest {
    @ParameterizedTest
    @EnumSource(CancellationCapability.class)
    void declarationControlsExplicitAcknowledgementButNeverTurnsFutureCancelIntoRemoteStop(
            CancellationCapability capability) throws Exception {
        var future = new CompletableFuture<Values>();
        var entered = new CountDownLatch(1);
        var context = new AtomicReference<AgentCallContext>();
        var tool =
                new ToolDescriptor(
                        new TaskReference("tool", "1"),
                        ConfigurationSchema.anyObject(),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.READ_ONLY,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        Duration.ofSeconds(5),
                        "read",
                        1,
                        1,
                        Set.of(),
                        false,
                        capability);
        var registry =
                new ToolRegistry()
                        .register(
                                tool,
                                (call, control) -> {
                                    context.set(control);
                                    entered.countDown();
                                    return future;
                                });
        var definition =
                new AgentDefinition(
                        new TaskReference("model", "1"),
                        (request, control) ->
                                CompletableFuture.completedFuture(
                                        new ModelResponse(
                                                new AgentAction.CallTools(
                                                        List.of(
                                                                new ToolCall(
                                                                        "c",
                                                                        tool.reference(),
                                                                        Values.empty()))),
                                                new ModelResponse.Usage(0, 0, 0))),
                        Values.empty(),
                        "rules",
                        registry,
                        Set.of(tool.reference()),
                        Set.of(),
                        ConfigurationSchema.anyObject(),
                        AgentLimits.defaults(),
                        merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                        java.util.Optional.empty());
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle =
                    engine.submit(
                            AgentJobs.job(
                                    "cancel_capability", definition, AgentInput.goal("query")));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            assertEquals(capability, context.get().cancellationCapability());
            assertFalse(context.get().acknowledgeCancellation());
            assertTrue(handle.cancel());
            handle.await();
            assertEquals(1, engine.asyncOperationStatistics().inFlight());
            boolean allowed = capability == CancellationCapability.CONFIRMABLE;
            assertEquals(allowed, context.get().acknowledgeCancellation());
            assertFalse(context.get().acknowledgeCancellation());
            if (!allowed) {
                assertEquals(1, engine.asyncOperationStatistics().inFlight());
                future.complete(Values.empty());
            }
            assertTimeoutPreemptively(
                    Duration.ofSeconds(3),
                    () -> {
                        while (engine.asyncOperationStatistics().inFlight() != 0) Thread.sleep(1);
                    });
            var nodes = handle.nodeSnapshots();
            future.complete(Values.of("late", true));
            assertEquals(nodes, handle.nodeSnapshots());
        }
    }
}

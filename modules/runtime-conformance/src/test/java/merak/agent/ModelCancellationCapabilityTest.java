package merak.agent;

import merak.MerakEngine;
import merak.api.MerakTaskContext;
import merak.api.Values;
import merak.graph.ConfigurationSchema;
import merak.graph.TaskReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.time.Duration;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class ModelCancellationCapabilityTest {
    private static AgentDefinition definition(ModelClient client) {
        return new AgentDefinition(
                new TaskReference("model", "1"),
                client,
                Values.empty(),
                "host rules",
                new ToolRegistry(),
                Set.of(),
                Set.of(),
                ConfigurationSchema.anyObject(),
                AgentLimits.defaults(),
                merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                java.util.Optional.empty());
    }

    @ParameterizedTest
    @EnumSource(CancellationCapability.class)
    void modelAcknowledgementRequiresTheDeclaredProofAndActualCancellation(
            CancellationCapability capability) throws Exception {
        var response = new CompletableFuture<ModelResponse>();
        var entered = new CountDownLatch(1);
        var control = new AtomicReference<AgentCallContext>();
        ModelClient client =
                new ModelClient() {
                    @Override
                    public CancellationCapability cancellationCapability() {
                        return capability;
                    }

                    @Override
                    public CompletionStage<ModelResponse> complete(
                            ModelRequest request, AgentCallContext context) {
                        control.set(context);
                        entered.countDown();
                        return response;
                    }
                };
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle =
                    engine.submit(
                            AgentJobs.job(
                                    "model-proof", definition(client), AgentInput.goal("query")));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            assertEquals(capability, control.get().cancellationCapability());
            assertFalse(control.get().acknowledgeCancellation());
            assertTrue(handle.cancel());
            handle.await();
            assertEquals(1, engine.asyncOperationStatistics().inFlight());
            boolean confirmed = capability == CancellationCapability.CONFIRMABLE;
            assertEquals(confirmed, control.get().acknowledgeCancellation());
            assertFalse(control.get().acknowledgeCancellation());
            if (!confirmed) assertEquals(1, engine.asyncOperationStatistics().inFlight());
            response.complete(
                    new ModelResponse(
                            new AgentAction.Finish(Values.empty()),
                            new ModelResponse.Usage(0, 0, 0)));
            assertTimeoutPreemptively(
                    Duration.ofSeconds(5),
                    () -> {
                        while (engine.asyncOperationStatistics().inFlight() != 0) Thread.sleep(1);
                    });
        }
    }

    @Test
    void conservativeClientAndCompleteConstructorsExposeNoUndeclaredProofMode() {
        ModelClient ordinary =
                (request, context) ->
                        CompletableFuture.failedStage(
                                new AssertionError(
                                        "Contract inspection must not invoke the model"));
        assertEquals(CancellationCapability.REQUEST_ONLY, ordinary.cancellationCapability());
        assertThrows(
                IllegalArgumentException.class,
                () -> CancellationCapability.valueOf("UNSPECIFIED"));
        assertEquals(1, ToolDescriptor.class.getConstructors().length);
        assertEquals(1, AgentCallContext.class.getDeclaredConstructors().length);
        var withoutProof = new AgentController(definition(ordinary)).graph().plan();
        ModelClient proven =
                new ModelClient() {
                    @Override
                    public CancellationCapability cancellationCapability() {
                        return CancellationCapability.CONFIRMABLE;
                    }

                    @Override
                    public CompletionStage<ModelResponse> complete(
                            ModelRequest request, AgentCallContext context) {
                        throw new AssertionError("Contract inspection must not invoke the model");
                    }
                };
        var withProof = new AgentController(definition(proven)).graph().plan();
        assertNotEquals(withoutProof.definitionHash("host.1"), withProof.definitionHash("host.1"));
    }
}

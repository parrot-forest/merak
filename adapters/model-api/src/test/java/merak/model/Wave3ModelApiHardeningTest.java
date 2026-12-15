package merak.model;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import merak.*;
import merak.agent.*;
import merak.api.*;
import merak.external.*;
import merak.external.executor.BoundedBlockingDispatcher;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Wave 3 verification for model-api:
 * <ul>
 *   <li>{@link GatewayToolClient} honors {@link CallOptions#timeout()} promptly even when a
 *       blocking tool ignores thread interrupts;</li>
 *   <li>{@link GatewayModelClient} propagates pre-invoke {@code encode()} failures directly rather
 *       than misclassifying them as {@link UncertainAsyncOperationException}.</li>
 * </ul>
 */
@Timeout(20)
class Wave3ModelApiHardeningTest {

    @Test
    void gatewayToolClientHonorsCallOptionsTimeoutEvenIfBlockingCallIgnoresInterrupt()
            throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        TaskReference hangRef = new TaskReference("hang.tool", "1");
        try (var dispatcher = BoundedBlockingDispatcher.platform(1, 0);
                var engine =
                        MerakEngine.createAndStart(
                                MerakConfigurator.builder().workerThreads(2).build())) {
            ExternalClient<ToolCall, Values> hangingClient =
                    new merak.external.executor.BlockingClient<>(
                            dispatcher,
                            tc -> {
                                while (release.getCount() > 0) {
                                    try {
                                        release.await();
                                    } catch (InterruptedException ignored) {
                                        // Simulate non-interruptible blocking SDK call
                                    }
                                }
                                return Values.of("late", true);
                            });
            ToolRegistry registry = new ToolRegistry();
            registry.register(
                    new ToolDescriptor(
                            hangRef,
                            ConfigurationSchema.anyObject(),
                            ConfigurationSchema.anyObject(),
                            TaskDescriptor.Effect.READ_ONLY,
                            TaskDescriptor.Recovery.REPLAY_SAFE,
                            Duration.ofSeconds(30), // long Merak attempt timeout; CallOptions 150ms MUST fire first!
                            "ext",
                            1,
                            0L,
                            Set.of("ext.read"),
                            false,
                            CancellationCapability.REQUEST_ONLY),
                    new GatewayToolClient(hangingClient, CallOptions.within(Duration.ofMillis(150))));

            AtomicInteger turn = new AtomicInteger();
            AgentDefinition def =
                    new AgentDefinition(
                            new TaskReference("timeout-model", "1"),
                            (req, ctx) -> {
                                if (turn.incrementAndGet() == 1) {
                                    return CompletableFuture.completedStage(
                                            new ModelResponse(
                                                    new AgentAction.CallTools(
                                                            List.of(new ToolCall("tc1", hangRef, Values.empty()))),
                                                    new ModelResponse.Usage(2, 2, 4)));
                                }
                                return CompletableFuture.completedStage(
                                        new ModelResponse(
                                                new AgentAction.Finish(Values.of("done", true)),
                                                new ModelResponse.Usage(2, 2, 4)));
                            },
                            Values.empty(),
                            "Call hang tool",
                            registry,
                            Set.of(hangRef),
                            Set.of("ext.read"),
                            ConfigurationSchema.anyObject(),
                            AgentLimits.defaults(),
                            ToolAuthorizationPolicy.declaredScopes(),
                            Optional.empty());

            long start = System.nanoTime();
            try {
                MerakJobResult result =
                        engine.submit(AgentJobs.job("tool-timeout", def, AgentInput.goal("go"))).await();
                long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
                assertFalse(result.isSucceed());
                assertTrue(
                        elapsedMs < 5000,
                        "CallOptions.timeout (150ms) must trigger failure well before 30s attempt timeout, took "
                                + elapsedMs
                                + "ms");
            } finally {
                release.countDown();
            }
        }
    }

    @Test
    void preInvokeEncodeErrorDoesNotBecomeUncertainAsyncOperationException() throws Exception {
        try (var dispatcher = BoundedBlockingDispatcher.platform(1, 0);
                var engine =
                        MerakEngine.createAndStart(
                                MerakConfigurator.builder().workerThreads(1).build())) {
            ModelGateway gateway =
                    new BlockingModelGateway<>(
                            dispatcher,
                            new ModelMapping<String, String>() {
                                @Override
                                public String encode(ModelRequest request) {
                                    throw new IllegalArgumentException("bad prompt before remote call");
                                }

                                @Override
                                public ModelResponse decode(ModelRequest request, String response) {
                                    throw new AssertionError("unreachable");
                                }
                            },
                            s -> {
                                throw new AssertionError("remote invoke must never be called");
                            });
            GatewayModelClient client =
                    new GatewayModelClient(gateway, CallOptions.within(Duration.ofSeconds(2)));
            var observedError = new java.util.concurrent.atomic.AtomicReference<Throwable>();
            ModelClient spy =
                    (req, ctx) ->
                            client.complete(req, ctx)
                                    .whenComplete(
                                            (ok, err) -> {
                                                if (err != null) observedError.set(err);
                                            });
            AgentDefinition def =
                    new AgentDefinition(
                            new TaskReference("det-err-model", "1"),
                            spy,
                            Values.empty(),
                            "rules",
                            new ToolRegistry(),
                            Set.of(),
                            Set.of(),
                            ConfigurationSchema.anyObject(),
                            AgentLimits.defaults(),
                            ToolAuthorizationPolicy.declaredScopes(),
                            Optional.empty());
            MerakJobResult res =
                    engine.submit(AgentJobs.job("det-err", def, AgentInput.goal("test"))).await();
            assertFalse(res.isSucceed());
            assertNotNull(observedError.get());
            Throwable root =
                    observedError.get() instanceof CompletionException && observedError.get().getCause() != null
                            ? observedError.get().getCause()
                            : observedError.get();
            assertInstanceOf(
                    IllegalArgumentException.class,
                    root,
                    "Local encode failure before invoke MUST propagate directly, not as UncertainAsyncOperationException; got "
                            + root);
        }
    }
}

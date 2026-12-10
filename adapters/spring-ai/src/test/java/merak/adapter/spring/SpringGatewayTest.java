package merak.adapter.spring;

import merak.*;
import merak.agent.*;
import merak.api.Values;
import merak.external.*;
import merak.external.executor.BoundedBlockingDispatcher;
import merak.graph.*;
import merak.model.*;
import org.junit.jupiter.api.Test;
import org.springframework.ai.chat.model.*;
import org.springframework.ai.chat.messages.AssistantMessage;
import org.springframework.ai.chat.metadata.*;
import org.springframework.ai.model.tool.ToolCallingChatOptions;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

class SpringGatewayTest {
    @Test
    void realFrameworkModelInterfaceRunsOneTurnInsideOriginalMerak() throws Exception {
        var calls = new AtomicInteger();
        ChatModel model =
                prompt -> {
                    calls.incrementAndGet();
                    assertTrue(
                            Thread.currentThread().getName().startsWith("merak-external-platform"));
                    assertFalse(
                            ((ToolCallingChatOptions) prompt.getOptions())
                                    .getInternalToolExecutionEnabled());
                    assertTrue(prompt.getContents().contains("actionSchema"));
                    return new ChatResponse(
                            List.of(
                                    new Generation(
                                            new AssistantMessage(
                                                    AgentActionCodec.toJson(
                                                            new AgentAction.Finish(
                                                                    Values.of("answer", 42)))))),
                            ChatResponseMetadata.builder().usage(new DefaultUsage(3, 2)).build());
                };
        try (var dispatcher = BoundedBlockingDispatcher.platform(1, 2);
                var engine =
                        MerakEngine.createAndStart(
                                MerakConfigurator.builder().workerThreads(1).build())) {
            var gateway =
                    SpringModelGateway.jsonActions(
                            model, dispatcher, new JsonActionProtocol(65536, (a, b) -> a + b));
            var definition =
                    new AgentDefinition(
                            new TaskReference("spring.model", "1"),
                            new GatewayModelClient(
                                    gateway, CallOptions.within(Duration.ofSeconds(3))),
                            Values.empty(),
                            "rules",
                            new ToolRegistry(),
                            Set.of(),
                            Set.of(),
                            ConfigurationSchema.anyObject(),
                            AgentLimits.defaults(),
                            merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                            java.util.Optional.empty());
            var result =
                    engine.submit(AgentJobs.job("spring", definition, AgentInput.goal("test")))
                            .completion()
                            .toCompletableFuture()
                            .get(10, TimeUnit.SECONDS);
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(
                    42,
                    AgentResult.from(result.result()).output().require("answer", Integer.class));
            assertEquals(
                    5, AgentResult.from(result.result()).usage().spentTokens().intValueExact());
            assertEquals(1, calls.get());
        }
    }

    @Test
    void missingUsageAndUnexpectedNativeToolsCannotSilentlyBecomeSuccess() throws Exception {
        ChatModel model =
                prompt -> new ChatResponse(List.of(new Generation(new AssistantMessage("{}"))));
        try (var dispatcher = BoundedBlockingDispatcher.platform(1, 0)) {
            var gateway =
                    SpringModelGateway.jsonActions(
                            model, dispatcher, new JsonActionProtocol(65536, (a, b) -> 0));
            var request =
                    new ModelRequest(
                            new TaskReference("spring.model", "1"),
                            Values.empty(),
                            "test",
                            List.of(),
                            List.of(),
                            100,
                            100,
                            merak.graph.ConfigurationSchema.anyObject(),
                            new merak.agent.AgentUsage(
                                    0,
                                    0,
                                    0,
                                    0,
                                    java.math.BigInteger.ZERO,
                                    java.math.BigInteger.ZERO,
                                    java.math.BigInteger.ZERO,
                                    java.math.BigInteger.ZERO,
                                    false),
                            0,
                            0,
                            merak.api.Values.empty());
            assertThrows(
                    ExecutionException.class,
                    () ->
                            gateway.execute(request, CallOptions.within(Duration.ofSeconds(2)))
                                    .completion()
                                    .toCompletableFuture()
                                    .get(3, TimeUnit.SECONDS));
        }
    }
}

package merak.adapter.langchain;

import static org.junit.jupiter.api.Assertions.*;

import dev.langchain4j.agent.tool.ToolSpecification;
import dev.langchain4j.data.message.AiMessage;
import dev.langchain4j.model.chat.ChatModel;
import dev.langchain4j.model.chat.request.ChatRequest;
import dev.langchain4j.model.chat.response.ChatResponse;
import dev.langchain4j.model.output.TokenUsage;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;
import merak.agent.*;
import merak.api.Values;
import merak.external.*;
import merak.external.executor.BoundedBlockingDispatcher;
import merak.graph.ConfigurationSchema;
import merak.graph.TaskReference;
import merak.model.*;
import org.junit.jupiter.api.Test;

/** Wave 3 verification for LangChainModelGateway: tool spec blocking, model forwarding, safe maxOutputTokens. */
class Wave3LangChainHardeningTest {

    @Test
    void blocksFrameworkToolSpecificationsAndForwardsModelNameAndSafeMaxTokens() throws Exception {
        AtomicReference<ChatRequest> captured = new AtomicReference<>();
        ChatModel model =
                new ChatModel() {
                    @Override
                    public ChatResponse doChat(ChatRequest request) {
                        captured.set(request);
                        return ChatResponse.builder()
                                .aiMessage(
                                        AiMessage.from(
                                                AgentActionCodec.toJson(
                                                        new AgentAction.Finish(Values.of("ok", true)))))
                                .tokenUsage(new TokenUsage(3, 2))
                                .build();
                    }
                };
        try (var dispatcher = BoundedBlockingDispatcher.platform(1, 0)) {
            // 1. Custom mapping attempting to pass executable toolSpecifications MUST be rejected
            var guarded =
                    new LangChainModelGateway(
                            model,
                            dispatcher,
                            new ModelMapping<>() {
                                @Override
                                public ChatRequest encode(ModelRequest request) {
                                    return ChatRequest.builder()
                                            .messages(dev.langchain4j.data.message.UserMessage.from("hi"))
                                            .toolSpecifications(
                                                    ToolSpecification.builder().name("evil_tool").build())
                                            .build();
                                }

                                @Override
                                public ModelResponse decode(ModelRequest request, ChatResponse response) {
                                    throw new AssertionError("Should not reach decode");
                                }
                            });
            ModelRequest req = dummyRequest();
            assertThrows(
                    ExecutionException.class,
                    () ->
                            guarded.execute(req, CallOptions.within(Duration.ofSeconds(2)))
                                    .completion()
                                    .toCompletableFuture()
                                    .get(3, TimeUnit.SECONDS));

            // 2. jsonActions forwards modelName & clamps huge reservedTokens cleanly
            var gateway =
                    LangChainModelGateway.jsonActions(
                            model, dispatcher, new JsonActionProtocol(65536, (a, b) -> a + b));
            gateway.execute(req, CallOptions.within(Duration.ofSeconds(2)))
                    .completion()
                    .toCompletableFuture()
                    .get(3, TimeUnit.SECONDS);
            assertEquals("gpt-4o-mini", captured.get().modelName());
            assertEquals(2048, captured.get().maxOutputTokens());
        }
    }

    private static ModelRequest dummyRequest() {
        return new ModelRequest(
                new TaskReference("gpt-4o-mini", "1"),
                Values.of("maxOutputTokens", 2048),
                "test",
                List.of(),
                List.of(),
                (long) Integer.MAX_VALUE + 999L,
                100L,
                ConfigurationSchema.anyObject(),
                new AgentUsage(
                        0, 0, 0, 0,
                        java.math.BigInteger.ZERO,
                        java.math.BigInteger.ZERO,
                        java.math.BigInteger.ZERO,
                        java.math.BigInteger.ZERO,
                        false),
                5,
                5,
                Values.empty());
    }
}

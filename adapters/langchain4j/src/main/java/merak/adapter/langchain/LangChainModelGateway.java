package merak.adapter.langchain;

import dev.langchain4j.model.chat.ChatModel;
import dev.langchain4j.model.chat.request.ChatRequest;
import dev.langchain4j.model.chat.response.ChatResponse;
import dev.langchain4j.data.message.*;
import merak.agent.*;
import merak.external.*;
import merak.model.*;
import java.util.Objects;

/**
 * Uses one low-level model request. AiServices, memory and tool executors are not installed, and
 * framework-native tool specifications are rejected before dispatch.
 */
public final class LangChainModelGateway implements ModelGateway {
    private static final int DEFAULT_MAX_OUTPUT_TOKENS = 16_384;
    private final BlockingModelGateway<ChatRequest, ChatResponse> delegate;

    public LangChainModelGateway(
            ChatModel model,
            BlockingDispatcher dispatcher,
            ModelMapping<ChatRequest, ChatResponse> mapping) {
        Objects.requireNonNull(model);
        delegate =
                new BlockingModelGateway<>(
                        dispatcher,
                        mapping,
                        chatRequest -> {
                            if (chatRequest.toolSpecifications() != null
                                    && !chatRequest.toolSpecifications().isEmpty()) {
                                throw new IllegalArgumentException(
                                        "Executable framework tools are not allowed in the model adapter");
                            }
                            return model.chat(chatRequest);
                        });
    }

    public static LangChainModelGateway jsonActions(
            ChatModel model, BlockingDispatcher dispatcher, JsonActionProtocol protocol) {
        return jsonActions(model, dispatcher, protocol, DEFAULT_MAX_OUTPUT_TOKENS);
    }

    public static LangChainModelGateway jsonActions(
            ChatModel model,
            BlockingDispatcher dispatcher,
            JsonActionProtocol protocol,
            int defaultMaxOutputTokens) {
        if (defaultMaxOutputTokens < 1) {
            throw new IllegalArgumentException("defaultMaxOutputTokens must be >= 1");
        }
        return new LangChainModelGateway(
                model,
                dispatcher,
                new ModelMapping<>() {
                    public ChatRequest encode(ModelRequest request) throws Exception {
                        int maxOutputTokens = resolveMaxOutputTokens(request, defaultMaxOutputTokens);
                        var builder =
                                ChatRequest.builder()
                                        .messages(
                                                SystemMessage.from(protocol.instructions()),
                                                UserMessage.from(protocol.prompt(request)))
                                        .maxOutputTokens(maxOutputTokens);
                        if (request.model() != null
                                && request.model().type() != null
                                && !request.model().type().isBlank()) {
                            builder.modelName(request.model().type());
                        }
                        request.configuration()
                                .get("temperature")
                                .filter(Number.class::isInstance)
                                .map(v -> ((Number) v).doubleValue())
                                .ifPresent(builder::temperature);
                        return builder.build();
                    }

                    public ModelResponse decode(ModelRequest request, ChatResponse response) {
                        if (response == null
                                || response.aiMessage() == null
                                || response.aiMessage().hasToolExecutionRequests())
                            throw new IllegalArgumentException(
                                    "Expected structured JSON action, not native tool calls");
                        var usage =
                                Objects.requireNonNull(
                                        response.tokenUsage(), "Missing model usage");
                        return protocol.decode(
                                response.aiMessage().text(),
                                usage.inputTokenCount(),
                                usage.outputTokenCount());
                    }
                });
    }

    private static int resolveMaxOutputTokens(ModelRequest request, int defaultMaxOutputTokens) {
        long requested =
                request.configuration()
                        .get("maxOutputTokens")
                        .filter(Number.class::isInstance)
                        .map(v -> ((Number) v).longValue())
                        .filter(v -> v > 0)
                        .orElse((long) defaultMaxOutputTokens);
        long reserved = request.reservedTokens() > 0 ? request.reservedTokens() : requested;
        long capped = Math.min(requested, reserved);
        return (int) Math.max(1L, Math.min(Integer.MAX_VALUE, capped));
    }

    @Override
    public ExternalCall<ModelResponse> execute(ModelRequest request, CallOptions options) {
        return delegate.execute(request, options);
    }
}

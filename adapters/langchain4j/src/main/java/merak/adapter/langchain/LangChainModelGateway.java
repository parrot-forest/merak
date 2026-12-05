package merak.adapter.langchain;

import dev.langchain4j.model.chat.ChatModel;
import dev.langchain4j.model.chat.request.ChatRequest;
import dev.langchain4j.model.chat.response.ChatResponse;
import dev.langchain4j.data.message.*;
import merak.agent.*;
import merak.external.*;
import merak.model.*;
import java.util.Objects;

/** Uses one low-level model request. AiServices, memory and tool executors are not installed. */
public final class LangChainModelGateway implements ModelGateway {
    private final BlockingModelGateway<ChatRequest, ChatResponse> delegate;

    public LangChainModelGateway(
            ChatModel model,
            BlockingDispatcher dispatcher,
            ModelMapping<ChatRequest, ChatResponse> mapping) {
        Objects.requireNonNull(model);
        delegate = new BlockingModelGateway<>(dispatcher, mapping, model::chat);
    }

    public static LangChainModelGateway jsonActions(
            ChatModel model, BlockingDispatcher dispatcher, JsonActionProtocol protocol) {
        return new LangChainModelGateway(
                model,
                dispatcher,
                new ModelMapping<>() {
                    public ChatRequest encode(ModelRequest request) throws Exception {
                        return ChatRequest.builder()
                                .messages(
                                        SystemMessage.from(protocol.instructions()),
                                        UserMessage.from(protocol.prompt(request)))
                                .maxOutputTokens(Math.toIntExact(request.reservedTokens()))
                                .build();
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

    @Override
    public ExternalCall<ModelResponse> execute(ModelRequest request, CallOptions options) {
        return delegate.execute(request, options);
    }
}

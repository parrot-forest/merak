package merak.adapter.spring;

import merak.agent.*;
import merak.external.*;
import merak.model.*;
import org.springframework.ai.chat.model.*;
import org.springframework.ai.chat.prompt.Prompt;
import org.springframework.ai.chat.messages.*;
import org.springframework.ai.model.tool.ToolCallingChatOptions;
import java.util.*;

/** Low-level ChatModel only. No ChatClient advisors, memory, tool manager or agent loop. */
public final class SpringModelGateway implements ModelGateway {
    private static final int DEFAULT_MAX_OUTPUT_TOKENS = 16_384;
    private final BlockingModelGateway<Prompt, ChatResponse> delegate;

    public SpringModelGateway(
            ChatModel model,
            BlockingDispatcher dispatcher,
            ModelMapping<Prompt, ChatResponse> mapping) {
        Objects.requireNonNull(model);
        delegate =
                new BlockingModelGateway<>(
                        dispatcher,
                        mapping,
                        prompt -> {
                            if (!(prompt.getOptions() instanceof ToolCallingChatOptions tools)
                                    || !Boolean.FALSE.equals(
                                            tools.getInternalToolExecutionEnabled()))
                                throw new IllegalArgumentException(
                                        "Model options must disable internal tool execution");
                            if (!tools.getToolCallbacks().isEmpty()
                                    || !tools.getToolNames().isEmpty())
                                throw new IllegalArgumentException(
                                        "Executable framework tools are not allowed in the model adapter");
                            return model.call(prompt);
                        });
    }

    public static SpringModelGateway jsonActions(
            ChatModel model, BlockingDispatcher dispatcher, JsonActionProtocol protocol) {
        return jsonActions(model, dispatcher, protocol, DEFAULT_MAX_OUTPUT_TOKENS);
    }

    public static SpringModelGateway jsonActions(
            ChatModel model,
            BlockingDispatcher dispatcher,
            JsonActionProtocol protocol,
            int defaultMaxOutputTokens) {
        if (defaultMaxOutputTokens < 1) {
            throw new IllegalArgumentException("defaultMaxOutputTokens must be >= 1");
        }
        return new SpringModelGateway(
                model,
                dispatcher,
                new ModelMapping<>() {
                    public Prompt encode(ModelRequest request) throws Exception {
                        int maxTokens = resolveMaxOutputTokens(request, defaultMaxOutputTokens);
                        var builder =
                                ToolCallingChatOptions.builder()
                                        .internalToolExecutionEnabled(false)
                                        .toolCallbacks(List.of())
                                        .toolNames(Set.of())
                                        .maxTokens(maxTokens);
                        if (request.model() != null
                                && request.model().type() != null
                                && !request.model().type().isBlank()) {
                            builder.model(request.model().type());
                        }
                        request.configuration()
                                .get("temperature")
                                .filter(Number.class::isInstance)
                                .map(v -> ((Number) v).doubleValue())
                                .ifPresent(builder::temperature);
                        return new Prompt(
                                List.of(
                                        new SystemMessage(protocol.instructions()),
                                        new UserMessage(protocol.prompt(request))),
                                builder.build());
                    }

                    public ModelResponse decode(ModelRequest request, ChatResponse response) {
                        if (response == null
                                || response.getResults() == null
                                || response.getResults().size() != 1
                                || response.hasToolCalls())
                            throw new IllegalArgumentException(
                                    "Expected exactly one structured action, without native tool calls");
                        var metadata = response.getMetadata();
                        var usage = metadata == null ? null : metadata.getUsage();
                        if (usage == null
                                || usage instanceof org.springframework.ai.chat.metadata.EmptyUsage)
                            throw new IllegalArgumentException("Missing model usage");
                        return protocol.decode(
                                response.getResult().getOutput().getText(),
                                usage.getPromptTokens(),
                                usage.getCompletionTokens());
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

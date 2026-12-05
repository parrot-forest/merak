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
        return new SpringModelGateway(
                model,
                dispatcher,
                new ModelMapping<>() {
                    public Prompt encode(ModelRequest request) throws Exception {
                        var options =
                                ToolCallingChatOptions.builder()
                                        .internalToolExecutionEnabled(false)
                                        .toolCallbacks(List.of())
                                        .toolNames(Set.of())
                                        .maxTokens(Math.toIntExact(request.reservedTokens()))
                                        .build();
                        return new Prompt(
                                List.of(
                                        new SystemMessage(protocol.instructions()),
                                        new UserMessage(protocol.prompt(request))),
                                options);
                    }

                    public ModelResponse decode(ModelRequest request, ChatResponse response) {
                        if (response == null
                                || response.getResults().size() != 1
                                || response.hasToolCalls())
                            throw new IllegalArgumentException(
                                    "Expected exactly one structured action, without native tool calls");
                        var usage = response.getMetadata().getUsage();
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

    @Override
    public ExternalCall<ModelResponse> execute(ModelRequest request, CallOptions options) {
        return delegate.execute(request, options);
    }
}

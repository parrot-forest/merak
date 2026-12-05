package merak.adapter.agentscope;

import io.agentscope.core.model.*;
import io.agentscope.core.message.*;
import merak.agent.*;
import merak.external.*;
import merak.model.*;
import java.time.Duration;
import java.util.*;

/** Bounded single model stream. No ReActAgent, toolkit or framework-owned loop is constructed. */
public final class AgentScopeModelGateway implements ModelGateway {
    public enum TextMode {
        DELTAS,
        SNAPSHOTS
    }

    public record Request(List<Msg> messages, GenerateOptions options) {
        public Request {
            messages = List.copyOf(messages);
            Objects.requireNonNull(options);
        }
    }

    private final BlockingModelGateway<Request, List<ChatResponse>> delegate;

    public AgentScopeModelGateway(
            Model model,
            BlockingDispatcher dispatcher,
            ModelMapping<Request, List<ChatResponse>> mapping,
            int maxEvents) {
        Objects.requireNonNull(model);
        if (maxEvents < 1 || maxEvents > 4096)
            throw new IllegalArgumentException("Invalid stream event limit");
        delegate =
                new BlockingModelGateway<>(
                        dispatcher,
                        mapping,
                        request -> {
                            var bytes = new java.util.concurrent.atomic.AtomicLong();
                            var responses =
                                    model.stream(request.messages(), List.of(), request.options())
                                            .take((long) maxEvents + 1)
                                            .doOnNext(
                                                    response -> {
                                                        for (var block : response.getContent()) {
                                                            if (!(block instanceof TextBlock text))
                                                                throw new IllegalArgumentException(
                                                                        "Only text action content is allowed");
                                                            if (bytes.addAndGet(
                                                                            text.getText()
                                                                                    .getBytes(
                                                                                            java.nio
                                                                                                    .charset
                                                                                                    .StandardCharsets
                                                                                                    .UTF_8)
                                                                                    .length)
                                                                    > 1_048_576)
                                                                throw new IllegalArgumentException(
                                                                        "Model stream byte limit exceeded");
                                                        }
                                                    })
                                            .collectList()
                                            .block();
                            if (responses == null
                                    || responses.isEmpty()
                                    || responses.size() > maxEvents)
                                throw new IllegalArgumentException(
                                        "Model stream event limit exceeded or empty stream");
                            return responses;
                        });
    }

    /** Text delta streams with a final cumulative usage snapshot. */
    public static AgentScopeModelGateway jsonActions(
            Model model, BlockingDispatcher dispatcher, JsonActionProtocol protocol) {
        return jsonActions(model, dispatcher, protocol, TextMode.DELTAS);
    }

    public static AgentScopeModelGateway jsonActions(
            Model model,
            BlockingDispatcher dispatcher,
            JsonActionProtocol protocol,
            TextMode mode) {
        Objects.requireNonNull(mode);
        return new AgentScopeModelGateway(
                model,
                dispatcher,
                new ModelMapping<>() {
                    public Request encode(ModelRequest request) throws Exception {
                        var messages =
                                List.of(
                                        Msg.builder()
                                                .name("system")
                                                .role(MsgRole.SYSTEM)
                                                .textContent(protocol.instructions())
                                                .build(),
                                        Msg.builder()
                                                .name("user")
                                                .role(MsgRole.USER)
                                                .textContent(protocol.prompt(request))
                                                .build());
                        var execution =
                                ExecutionConfig.builder()
                                        .maxAttempts(1)
                                        .timeout(Duration.ofSeconds(30))
                                        .build();
                        return new Request(
                                messages,
                                GenerateOptions.builder()
                                        .maxTokens(Math.toIntExact(request.reservedTokens()))
                                        .executionConfig(execution)
                                        .build());
                    }

                    public ModelResponse decode(
                            ModelRequest request, List<ChatResponse> responses) {
                        var text = new StringBuilder();
                        ChatUsage usage = null;
                        for (var response : responses) {
                            if (response.getUsage() != null) usage = response.getUsage();
                            if (mode == TextMode.SNAPSHOTS && !response.getContent().isEmpty())
                                text.setLength(0);
                            for (var block : response.getContent()) {
                                if (!(block instanceof TextBlock part))
                                    throw new IllegalArgumentException(
                                            "Unexpected native model content");
                                text.append(part.getText());
                            }
                        }
                        Objects.requireNonNull(usage, "Missing final cumulative model usage");
                        return protocol.decode(
                                text.toString(), usage.getInputTokens(), usage.getOutputTokens());
                    }
                },
                1024);
    }

    @Override
    public ExternalCall<ModelResponse> execute(ModelRequest request, CallOptions options) {
        return delegate.execute(request, options);
    }
}

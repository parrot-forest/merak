package merak.adapter.agentscope;

import io.agentscope.core.model.*;
import io.agentscope.core.message.*;
import merak.agent.*;
import merak.external.*;
import merak.model.*;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;

/** Bounded single model stream. No ReActAgent, toolkit or framework-owned loop is constructed. */
public final class AgentScopeModelGateway implements ModelGateway {
    private static final int DEFAULT_MAX_OUTPUT_TOKENS = 16_384;
    private static final int MAX_STREAM_BYTES = 1_048_576;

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
        this(model, dispatcher, mapping, maxEvents, TextMode.DELTAS);
    }

    public AgentScopeModelGateway(
            Model model,
            BlockingDispatcher dispatcher,
            ModelMapping<Request, List<ChatResponse>> mapping,
            int maxEvents,
            TextMode mode) {
        Objects.requireNonNull(model);
        Objects.requireNonNull(mode);
        if (maxEvents < 1 || maxEvents > 16_384)
            throw new IllegalArgumentException("Invalid stream event limit");
        delegate =
                new BlockingModelGateway<>(
                        dispatcher,
                        mapping,
                        request -> {
                            var deltaBytes = new java.util.concurrent.atomic.AtomicLong();
                            var responses =
                                    model.stream(request.messages(), List.of(), request.options())
                                            .take((long) maxEvents + 1)
                                            .doOnNext(
                                                    response -> {
                                                        long snapshotBytes = 0L;
                                                        for (var block : response.getContent()) {
                                                            if (block instanceof ThinkingBlock) {
                                                                continue;
                                                            }
                                                            if (!(block instanceof TextBlock text)) {
                                                                throw new IllegalArgumentException(
                                                                        "Only text action content is allowed");
                                                            }
                                                            int len =
                                                                    text.getText() == null
                                                                            ? 0
                                                                            : text.getText()
                                                                                    .getBytes(StandardCharsets.UTF_8)
                                                                                    .length;
                                                            if (mode == TextMode.SNAPSHOTS) {
                                                                snapshotBytes += len;
                                                                if (snapshotBytes > MAX_STREAM_BYTES) {
                                                                    throw new IllegalArgumentException(
                                                                            "Model stream byte limit exceeded");
                                                                }
                                                            } else {
                                                                if (deltaBytes.addAndGet(len) > MAX_STREAM_BYTES) {
                                                                    throw new IllegalArgumentException(
                                                                            "Model stream byte limit exceeded");
                                                                }
                                                            }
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
        return jsonActions(model, dispatcher, protocol, TextMode.DELTAS, 1024, DEFAULT_MAX_OUTPUT_TOKENS);
    }

    public static AgentScopeModelGateway jsonActions(
            Model model,
            BlockingDispatcher dispatcher,
            JsonActionProtocol protocol,
            TextMode mode) {
        return jsonActions(model, dispatcher, protocol, mode, 1024, DEFAULT_MAX_OUTPUT_TOKENS);
    }

    public static AgentScopeModelGateway jsonActions(
            Model model,
            BlockingDispatcher dispatcher,
            JsonActionProtocol protocol,
            TextMode mode,
            int maxEvents,
            int defaultMaxOutputTokens) {
        Objects.requireNonNull(mode);
        if (defaultMaxOutputTokens < 1) {
            throw new IllegalArgumentException("defaultMaxOutputTokens must be >= 1");
        }
        return new AgentScopeModelGateway(
                model,
                dispatcher,
                new ModelMapping<>() {
                    @Override
                    public Request encode(ModelRequest request) throws Exception {
                        return encode(request, CallOptions.within(Duration.ofSeconds(30)));
                    }

                    @Override
                    public Request encode(ModelRequest request, CallOptions options) throws Exception {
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
                        Duration timeout =
                                options != null && options.timeout() != null
                                        ? options.timeout()
                                        : Duration.ofSeconds(30);
                        var execution =
                                ExecutionConfig.builder()
                                        .maxAttempts(1)
                                        .timeout(timeout)
                                        .build();
                        var genBuilder =
                                GenerateOptions.builder()
                                        .maxTokens(resolveMaxOutputTokens(request, defaultMaxOutputTokens))
                                        .executionConfig(execution);
                        request.configuration()
                                .get("temperature")
                                .filter(Number.class::isInstance)
                                .map(v -> ((Number) v).doubleValue())
                                .ifPresent(genBuilder::temperature);
                        return new Request(messages, genBuilder.build());
                    }

                    @Override
                    public ModelResponse decode(
                            ModelRequest request, List<ChatResponse> responses) {
                        var text = new StringBuilder();
                        ChatUsage usage = null;
                        for (var response : responses) {
                            ChatUsage candidate = response.getUsage();
                            if (candidate != null
                                    && (usage == null
                                            || candidate.getInputTokens() > 0
                                            || candidate.getOutputTokens() > 0)) {
                                usage = candidate;
                            }
                            boolean hasText = false;
                            for (var block : response.getContent()) {
                                if (block instanceof TextBlock) {
                                    hasText = true;
                                    break;
                                }
                            }
                            if (mode == TextMode.SNAPSHOTS && hasText) {
                                text.setLength(0);
                            }
                            for (var block : response.getContent()) {
                                if (block instanceof ThinkingBlock) {
                                    continue;
                                }
                                if (!(block instanceof TextBlock part)) {
                                    throw new IllegalArgumentException(
                                            "Unexpected native model content");
                                }
                                if (part.getText() != null) {
                                    text.append(part.getText());
                                }
                            }
                        }
                        Objects.requireNonNull(usage, "Missing final cumulative model usage");
                        return protocol.decode(
                                text.toString(), usage.getInputTokens(), usage.getOutputTokens());
                    }
                },
                maxEvents,
                mode);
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

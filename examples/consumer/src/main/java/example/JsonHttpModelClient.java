package example;

import com.fasterxml.jackson.core.*;
import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.json.JsonMapper;
import merak.agent.*;
import merak.api.UncertainAsyncOperationException;
import java.net.URI;
import java.net.http.*;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.Flow;
import java.util.function.Supplier;

/** 公开JSON/HTTP协议示例；由宿主提供HttpClient、endpoint及凭证供应，不写入图配置。 */
public final class JsonHttpModelClient implements ModelClient {
    private static final int MAX_BYTES = 1_048_576;
    private static final ObjectMapper JSON =
            JsonMapper.builder(
                            JsonFactory.builder()
                                    .streamReadConstraints(
                                            StreamReadConstraints.builder()
                                                    .maxDocumentLength(MAX_BYTES)
                                                    .maxNestingDepth(64)
                                                    .maxStringLength(65536)
                                                    .maxNumberLength(128)
                                                    .build())
                                    .build())
                    .enable(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
                    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .build();
    private final HttpClient client;
    private final URI endpoint;
    private final Supplier<String> bearerToken;
    private final Duration timeout;

    public JsonHttpModelClient(
            HttpClient client, URI endpoint, Supplier<String> bearerToken, Duration timeout) {
        this.client = Objects.requireNonNull(client);
        this.endpoint = Objects.requireNonNull(endpoint);
        this.bearerToken = Objects.requireNonNull(bearerToken);
        this.timeout = Objects.requireNonNull(timeout);
        if (!(endpoint.getScheme().equals("http") || endpoint.getScheme().equals("https"))
                || endpoint.getUserInfo() != null
                || endpoint.getFragment() != null
                || endpoint.getHost() == null
                || timeout.isZero()
                || timeout.isNegative())
            throw new IllegalArgumentException("Invalid model HTTP endpoint or timeout");
    }

    @Override
    public CompletionStage<ModelResponse> complete(ModelRequest request, AgentCallContext context)
            throws Exception {
        context.checkCancelled();
        var document = new LinkedHashMap<String, Object>();
        document.put(
                "model",
                Map.of("type", request.model().type(), "version", request.model().version()));
        document.put("configuration", request.configuration().asMap());
        document.put("goal", request.goal());
        document.put(
                "context",
                request.context().stream()
                        .map(
                                message ->
                                        Map.of(
                                                "source",
                                                message.source().name(),
                                                "content",
                                                message.content().asMap()))
                        .toList());
        var tools = new ArrayList<Object>();
        for (var tool : request.tools())
            tools.add(
                    Map.of(
                            "type",
                            tool.reference().type(),
                            "version",
                            tool.reference().version(),
                            "inputSchema",
                            JSON.readTree(tool.inputSchema().json()),
                            "outputSchema",
                            JSON.readTree(tool.outputSchema().json()),
                            "effect",
                            tool.effect().name(),
                            "requiresApproval",
                            tool.requiresApproval(),
                            "cancellationCapability",
                            tool.cancellationCapability().name()));
        document.put("tools", tools);
        document.put("outputSchema", JSON.readTree(request.outputSchema().json()));
        document.put("max_total_tokens", request.reservedTokens());
        document.put("reserved_estimated_cost_micros", request.reservedEstimatedCostMicros());
        document.put("remainingToolCalls", request.remainingToolCalls());
        document.put("remainingTurns", request.remainingTurns());
        if (request.graphCapabilities().size() != 0) {
            document.put("graphCapabilities", request.graphCapabilities().asMap());
            document.put("actionSchema", JSON.readTree(request.actionSchema().json()));
        }
        var body = new LimitedBytes();
        JSON.writeValue(body, document);
        var builder =
                HttpRequest.newBuilder(endpoint)
                        .timeout(timeout)
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofByteArray(body.toByteArray()));
        String token = bearerToken.get();
        if (token != null && !token.isBlank()) builder.header("Authorization", "Bearer " + token);
        var sent = client.sendAsync(builder.build(), info -> new LimitedSubscriber());
        var cancellation = context.onCancellation(() -> sent.cancel(true));
        return sent.handle(
                (response, error) -> {
                    cancellation.close();
                    if (error != null) throw new UncertainAsyncOperationException(error);
                    if (response.statusCode() != 200)
                        throw new AgentExecutionException(
                                "MODEL_HTTP_STATUS_" + response.statusCode());
                    if (!response.headers()
                            .firstValue("Content-Type")
                            .orElse("")
                            .toLowerCase(Locale.ROOT)
                            .startsWith("application/json"))
                        throw new AgentExecutionException("MODEL_HTTP_CONTENT_TYPE");
                    try {
                        var root = JSON.readTree(response.body());
                        fields(root, "action", "usage");
                        var usage = root.get("usage");
                        fields(usage, "inputTokens", "outputTokens", "estimatedCostMicros");
                        return new ModelResponse(
                                AgentActionCodec.fromJson(root.get("action").toString()),
                                new ModelResponse.Usage(
                                        integer(usage.get("inputTokens")),
                                        integer(usage.get("outputTokens")),
                                        integer(usage.get("estimatedCostMicros"))));
                    } catch (java.io.IOException | IllegalArgumentException invalid) {
                        throw new AgentExecutionException("INVALID_MODEL_HTTP_RESPONSE");
                    }
                });
    }

    private static void fields(JsonNode node, String... fields) {
        if (node == null || !node.isObject())
            throw new IllegalArgumentException("Invalid model object");
        var actual = new HashSet<String>();
        node.fieldNames().forEachRemaining(actual::add);
        if (!actual.equals(Set.of(fields)))
            throw new IllegalArgumentException("Invalid model fields");
    }

    private static long integer(JsonNode node) {
        if (node == null
                || !node.isIntegralNumber()
                || !node.canConvertToLong()
                || node.longValue() < 0) throw new IllegalArgumentException("Invalid model usage");
        return node.longValue();
    }

    private static final class LimitedBytes extends java.io.ByteArrayOutputStream {
        private void check(int count) {
            if (count > MAX_BYTES - size())
                throw new IllegalArgumentException("Model HTTP byte limit exceeded");
        }

        @Override
        public synchronized void write(int value) {
            check(1);
            super.write(value);
        }

        @Override
        public synchronized void write(byte[] bytes, int offset, int length) {
            check(length);
            super.write(bytes, offset, length);
        }
    }

    private static final class LimitedSubscriber implements HttpResponse.BodySubscriber<byte[]> {
        private final CompletableFuture<byte[]> body = new CompletableFuture<>();
        private final LimitedBytes bytes = new LimitedBytes();
        private Flow.Subscription subscription;

        @Override
        public CompletionStage<byte[]> getBody() {
            return body;
        }

        @Override
        public void onSubscribe(Flow.Subscription value) {
            if (subscription != null) {
                value.cancel();
                return;
            }
            subscription = value;
            subscription.request(1);
        }

        @Override
        public void onNext(List<ByteBuffer> chunks) {
            try {
                for (var chunk : chunks) {
                    int count = chunk.remaining();
                    if (count > MAX_BYTES - bytes.size())
                        throw new IllegalArgumentException("Model HTTP byte limit exceeded");
                    var part = new byte[count];
                    chunk.get(part);
                    bytes.write(part, 0, count);
                }
                subscription.request(1);
            } catch (RuntimeException invalid) {
                subscription.cancel();
                body.completeExceptionally(invalid);
            }
        }

        @Override
        public void onError(Throwable error) {
            body.completeExceptionally(error);
        }

        @Override
        public void onComplete() {
            body.complete(bytes.toByteArray());
        }
    }
}

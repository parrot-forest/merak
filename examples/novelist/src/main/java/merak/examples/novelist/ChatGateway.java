package merak.examples.novelist;

import merak.agent.*;
import merak.external.*;
import merak.model.*;
import java.net.http.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.*;

/** Native async transport; cancellation keeps the actual response available for the original ledger. */
final class ChatGateway implements ModelGateway {
    private final HttpClient http;
    private final Supplier<ModelSettings> settings;
    private final Consumer<String> status;
    private final AtomicInteger active = new AtomicInteger();
    private final JsonActionProtocol protocol =
            new JsonActionProtocol(524288, (input, output) -> 0);

    ChatGateway(HttpClient http, Supplier<ModelSettings> settings, Consumer<String> status) {
        this.http = http;
        this.settings = settings;
        this.status = status;
    }

    public ExternalCall<ModelResponse> execute(ModelRequest request, CallOptions options) {
        var selected = settings.get();
        if (!selected.configured()) throw new IllegalStateException("请先配置模型连接");
        if (active.incrementAndGet() > 4) {
            active.decrementAndGet();
            throw new RejectedExecutionException("模型并发已满");
        }
        var result = new CompletableFuture<ModelResponse>();
        var completion = new CompletableFuture<ModelResponse>();
        var settled = new CompletableFuture<Void>();
        var cancelled = new AtomicBoolean();
        result.orTimeout(options.timeout().toNanos(), TimeUnit.NANOSECONDS);
        try {
            var body = Json.object();
            body.put("model", selected.model());
            body.put("stream", false);
            body.put("max_tokens", Math.min(16384, request.reservedTokens()));
            body.putObject("response_format").put("type", "json_object");
            var messages = body.putArray("messages");
            messages.addObject()
                    .put("role", "system")
                    .put(
                            "content",
                            protocol.instructions()
                                    + "\nRespond in Chinese. Only emit one top-level JSON action, without Markdown fences or an action wrapper. Required examples: {\"formatVersion\":3,\"type\":\"continue\",\"context\":{\"plan\":\"公开执行计划\"}}; {\"formatVersion\":3,\"type\":\"finish\",\"output\":{...fields matching outputSchema...}}; {\"formatVersion\":3,\"type\":\"callTools\",\"calls\":[{\"id\":\"call.1\",\"tool\":{\"type\":\"story.inspect\",\"version\":\"1\"},\"arguments\":{}}]}. Never omit formatVersion or invent fields. Do not return hidden reasoning.");
            for (var message : request.context())
                if (message.source() == AgentMessage.Source.SYSTEM)
                    messages.addObject()
                            .put("role", "system")
                            .put(
                                    "content",
                                    message.content().require("instructions", String.class));
            if (!request.context().isEmpty()) {
                var previous = request.context().get(request.context().size() - 1);
                if (previous.source() == AgentMessage.Source.ASSISTANT
                        && previous.content().get("plan").isPresent()) {
                    messages.addObject()
                            .put("role", "system")
                            .put(
                                    "content",
                                    "公开计划已经发布。本轮必须执行必要工具或finish完成，禁止再次返回纯计划continue；无法继续时按actionSchema返回fail。");
                }
            }
            messages.addObject()
                    .put("role", "user")
                    .put("content", protocol.prompt(request, false));
            byte[] payload = Json.bytes(body);
            if (payload.length > 524288) throw new IllegalArgumentException("模型上下文过大");
            var builder =
                    HttpRequest.newBuilder(selected.endpoint())
                            .timeout(Duration.ofSeconds(90))
                            .header("Content-Type", "application/json");
            if (!selected.apiKey().isBlank())
                builder.header("Authorization", "Bearer " + selected.apiKey());
            status.accept("model.requested");
            http.sendAsync(
                            builder.POST(HttpRequest.BodyPublishers.ofByteArray(payload)).build(),
                            info -> new LimitedBody(Json.MAX_BYTES))
                    .whenComplete(
                            (response, error) -> {
                                try {
                                    if (error != null) throw new CompletionException(error);
                                    if (response.statusCode() != 200)
                                        throw new IllegalStateException(
                                                "模型HTTP状态 " + response.statusCode());
                                    var json = Json.parse(response.body());
                                    if (json.has("code")) {
                                        if (!json.path("code").isIntegralNumber()
                                                || json.path("code").intValue() != 0)
                                            throw new IllegalStateException(
                                                    "模型网关业务错误 "
                                                            + json.path("code").asText("unknown"));
                                        if (json.path("data").isObject())
                                            json =
                                                    (com.fasterxml.jackson.databind.node.ObjectNode)
                                                            json.path("data");
                                    }
                                    var choices = json.path("choices");
                                    if (!choices.isArray()
                                            || choices.size() != 1
                                            || !choices.get(0)
                                                    .path("message")
                                                    .path("content")
                                                    .isTextual()
                                            || choices.get(0)
                                                    .path("message")
                                                    .hasNonNull("tool_calls"))
                                        throw new IllegalArgumentException("模型响应不是单个JSON动作");
                                    var usage = json.path("usage");
                                    var input = usage.path("prompt_tokens");
                                    var output = usage.path("completion_tokens");
                                    if (!input.isIntegralNumber()
                                            || !output.isIntegralNumber()
                                            || !input.canConvertToLong()
                                            || !output.canConvertToLong())
                                        throw new IllegalArgumentException("模型缺少有效token用量");
                                    var actualUsage =
                                            new ModelResponse.Usage(
                                                    input.longValue(), output.longValue(), 0);
                                    ModelResponse decoded;
                                    try {
                                        if (choices.get(0)
                                                .path("finish_reason")
                                                .asText()
                                                .equals("length"))
                                            throw new IllegalArgumentException(
                                                    "MODEL_OUTPUT_TRUNCATED");
                                        decoded =
                                                protocol.decode(
                                                        choices.get(0)
                                                                .path("message")
                                                                .path("content")
                                                                .textValue(),
                                                        input.longValue(),
                                                        output.longValue());
                                    } catch (IllegalArgumentException invalid) {
                                        status.accept("model.invalid-action");
                                        String diagnostics =
                                                System.getProperty("novelist.diagnostics", "");
                                        if (!diagnostics.isBlank())
                                            try {
                                                var directory = java.nio.file.Path.of(diagnostics);
                                                java.nio.file.Files.createDirectories(directory);
                                                java.nio.file.Files.writeString(
                                                        directory.resolve(
                                                                "invalid-"
                                                                        + UUID.randomUUID()
                                                                        + ".json"),
                                                        choices.get(0)
                                                                .path("message")
                                                                .path("content")
                                                                .textValue());
                                            } catch (java.io.IOException ignored) {
                                            }
                                        boolean repaired =
                                                request.context().stream()
                                                        .anyMatch(
                                                                message ->
                                                                        message.source()
                                                                                        == AgentMessage
                                                                                                .Source
                                                                                                .ASSISTANT
                                                                                && message.content()
                                                                                        .get("kind")
                                                                                        .equals(
                                                                                                Optional
                                                                                                        .of(
                                                                                                                "modelProtocolRepair")));
                                        boolean truncated =
                                                choices.get(0)
                                                        .path("finish_reason")
                                                        .asText()
                                                        .equals("length");
                                        AgentAction action =
                                                repaired
                                                        ? new AgentAction.Fail(
                                                                truncated
                                                                        ? "MODEL_OUTPUT_TRUNCATED"
                                                                        : "INVALID_MODEL_ACTION")
                                                        : new AgentAction.Continue(
                                                                merak.api.Values.copyOf(
                                                                        Map.of(
                                                                                "kind",
                                                                                "modelProtocolRepair",
                                                                                "error",
                                                                                (truncated
                                                                                                ? "Your previous output was truncated. Return a much shorter complete response. "
                                                                                                : "")
                                                                                        + "Return one top-level JSON object with integer formatVersion=3 and type=finish, continue or callTools. Tools use calls:[{id,tool:{type,version},arguments}]. Finish uses output matching outputSchema. Reviewers must only return score, issues, revisionBrief and plan; never repeat the manuscript. Do not use action, function, name, result or tools wrapper fields.")));
                                        decoded = new ModelResponse(action, actualUsage);
                                    }
                                    result.complete(decoded);
                                    completion.complete(decoded);
                                    status.accept("model.completed");
                                } catch (Throwable failure) {
                                    result.completeExceptionally(failure);
                                    completion.completeExceptionally(failure);
                                    status.accept("model.failed");
                                } finally {
                                    active.decrementAndGet();
                                    settled.complete(null);
                                }
                            });
        } catch (Exception error) {
            active.decrementAndGet();
            result.completeExceptionally(error);
            completion.completeExceptionally(error);
            settled.complete(null);
        }
        return new ExternalCall<>() {
            public CompletionStage<ModelResponse> result() {
                return result.minimalCompletionStage();
            }

            public CompletionStage<ModelResponse> completion() {
                return completion.minimalCompletionStage();
            }

            public CompletionStage<Void> settled() {
                return settled.minimalCompletionStage();
            }

            public boolean cancel() {
                if (completion.isDone() || !cancelled.compareAndSet(false, true)) return false;
                result.completeExceptionally(new CancellationException("模型调用已请求取消，等待远端结算"));
                return true;
            }
        };
    }
}

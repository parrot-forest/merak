package merak.examples.novelist;

import com.sun.net.httpserver.HttpServer;
import merak.agent.*;
import merak.api.Values;
import merak.graph.TaskReference;
import merak.external.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.net.*;
import java.net.http.HttpClient;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(10)
class TransportTest {
    @Test
    void nativeSystemInstructionsAreSentOnceAndArtifactSourcesRemain() throws Exception {
        var received = new CompletableFuture<com.fasterxml.jackson.databind.JsonNode>();
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(
                "/v1/chat/completions",
                exchange -> {
                    received.complete(Json.parse(exchange.getRequestBody().readAllBytes()));
                    var reply = Json.object();
                    reply.putArray("choices")
                            .addObject()
                            .putObject("message")
                            .put(
                                    "content",
                                    AgentActionCodec.toJson(
                                            new AgentAction.Finish(Values.of("ok", true))));
                    reply.putObject("usage").put("prompt_tokens", 2).put("completion_tokens", 1);
                    byte[] bytes = Json.bytes(reply);
                    exchange.sendResponseHeaders(200, bytes.length);
                    try (var body = exchange.getResponseBody()) {
                        body.write(bytes);
                    }
                });
        server.start();
        try {
            var settings =
                    new ModelSettings(
                            URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/v1"),
                            "contract-model",
                            "");
            var gateway = new ChatGateway(HttpClient.newHttpClient(), () -> settings, event -> {});
            var request =
                    new ModelRequest(
                            new TaskReference("model", "1"),
                            Values.empty(),
                            "goal",
                            List.of(
                                    new AgentMessage(
                                            AgentMessage.Source.SYSTEM,
                                            Values.of("instructions", "fixed-only-once")),
                                    new AgentMessage(
                                            AgentMessage.Source.ARTIFACT,
                                            Values.of("fact", "kept")),
                                    new AgentMessage(
                                            AgentMessage.Source.ASSISTANT,
                                            Values.of("plan", "已经发布计划"))),
                            List.of(),
                            100,
                            0,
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
            gateway.execute(request, CallOptions.within(Duration.ofSeconds(5)))
                    .completion()
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            var payload = received.get(5, TimeUnit.SECONDS);
            assertEquals(1, payload.toString().split("fixed-only-once", -1).length - 1);
            assertTrue(
                    payload.path("messages").get(2).path("content").asText().contains("公开计划已经发布"));
            var envelope =
                    Json.parse(
                            payload.path("messages")
                                    .get(3)
                                    .path("content")
                                    .asText()
                                    .getBytes(java.nio.charset.StandardCharsets.UTF_8));
            assertEquals("ARTIFACT", envelope.path("messages").get(0).path("source").asText());
        } finally {
            server.stop(0);
        }
    }

    static ModelRequest request() {
        return new ModelRequest(
                new TaskReference("model", "1"),
                Values.empty(),
                "query",
                List.of(),
                List.of(),
                100,
                0,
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
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "direct",
                "envelope",
                "business-error",
                "missing-usage",
                "invalid-action",
                "oversize",
                "truncated"
            })
    void realHttpContractChecksBusinessStatusUsageActionAndBounds(String kind) throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(
                "/v1/chat/completions",
                exchange -> {
                    exchange.getRequestBody().readAllBytes();
                    var reply = Json.object();
                    var message = reply.putArray("choices").addObject();
                    message.put("finish_reason", kind.equals("truncated") ? "length" : "stop");
                    message.putObject("message")
                            .put(
                                    "content",
                                    kind.equals("invalid-action")
                                            ? "{\"type\":\"unknown\"}"
                                            : AgentActionCodec.toJson(
                                                    new AgentAction.Finish(Values.of("ok", true))));
                    if (!kind.equals("missing-usage"))
                        reply.putObject("usage")
                                .put("prompt_tokens", 3)
                                .put("completion_tokens", 2);
                    byte[] data =
                            kind.equals("oversize")
                                    ? new byte[Json.MAX_BYTES + 1]
                                    : Json.bytes(
                                            kind.equals("envelope")
                                                    ? Json.object(Map.of("code", 0, "data", reply))
                                                    : kind.equals("business-error")
                                                            ? Map.of(
                                                                    "code",
                                                                    4294,
                                                                    "error",
                                                                    "quota exceeded")
                                                            : reply);
                    exchange.sendResponseHeaders(200, data.length);
                    try (var out = exchange.getResponseBody()) {
                        out.write(data);
                    }
                });
        server.start();
        try {
            var settings =
                    new ModelSettings(
                            URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/v1"),
                            "contract",
                            "");
            var gateway = new ChatGateway(HttpClient.newHttpClient(), () -> settings, event -> {});
            var call = gateway.execute(request(), CallOptions.within(Duration.ofSeconds(3)));
            if (Set.of("direct", "envelope", "invalid-action", "truncated").contains(kind)) {
                var response = call.completion().toCompletableFuture().get(5, TimeUnit.SECONDS);
                assertEquals(3, response.usage().inputTokens());
                assertEquals(2, response.usage().outputTokens());
                if (Set.of("invalid-action", "truncated").contains(kind))
                    assertInstanceOf(AgentAction.Continue.class, response.action());
                else assertInstanceOf(AgentAction.Finish.class, response.action());
            } else
                assertThrows(
                        ExecutionException.class,
                        () -> call.completion().toCompletableFuture().get(5, TimeUnit.SECONDS));
            call.settled().toCompletableFuture().get(5, TimeUnit.SECONDS);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void cancelDoesNotDiscardLateResponseOrPretendTransportSettled() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(
                "/v1/chat/completions",
                exchange -> {
                    entered.countDown();
                    try {
                        release.await();
                        byte[] data =
                                Json.bytes(
                                        Map.of(
                                                "choices",
                                                List.of(
                                                        Map.of(
                                                                "message",
                                                                Map.of(
                                                                        "content",
                                                                        AgentActionCodec.toJson(
                                                                                new AgentAction
                                                                                        .Finish(
                                                                                        Values.of(
                                                                                                "ok",
                                                                                                true)))))),
                                                "usage",
                                                Map.of(
                                                        "prompt_tokens",
                                                        7,
                                                        "completion_tokens",
                                                        4)));
                        exchange.sendResponseHeaders(200, data.length);
                        try (var out = exchange.getResponseBody()) {
                            out.write(data);
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                });
        server.start();
        try {
            var settings =
                    new ModelSettings(
                            URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/v1"),
                            "contract",
                            "");
            var call =
                    new ChatGateway(HttpClient.newHttpClient(), () -> settings, event -> {})
                            .execute(request(), CallOptions.within(Duration.ofSeconds(3)));
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            assertTrue(call.cancel());
            assertFalse(call.settled().toCompletableFuture().isDone());
            assertFalse(call.completion().toCompletableFuture().isDone());
            release.countDown();
            assertEquals(
                    7,
                    call.completion()
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS)
                            .usage()
                            .inputTokens());
            assertThrows(ExecutionException.class, () -> call.result().toCompletableFuture().get());
        } finally {
            release.countDown();
            server.stop(0);
        }
    }
}

package example;

import com.sun.net.httpserver.HttpServer;
import com.fasterxml.jackson.databind.ObjectMapper;
import merak.MerakEngine;
import merak.agent.*;
import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.net.*;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.atomic.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class HttpModelConsumerTest {
    @Test
    void theHttpModelReceivesGraphCapabilitiesAndReturnsARealPlanBeforeFinishing()
            throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var calls = new AtomicInteger();
        var taskCalls = new AtomicInteger();
        var failure = new AtomicReference<Throwable>();
        var json = new ObjectMapper();
        var reference = new TaskReference("http.unit", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        reference,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context -> {
                                            taskCalls.incrementAndGet();
                                            context.setResult("answer", 42);
                                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "host.1")
                        .allowTask(reference)
                        .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH))
                        .build();
        var plan =
                GraphEvolutionRequest.subgraph(
                        "http.plan",
                        GraphDocument.of(
                                Values.copyOf(
                                        Map.of(
                                                "schemaVersion",
                                                1,
                                                "nodes",
                                                List.of(
                                                        Map.of(
                                                                "id",
                                                                "work",
                                                                "tasks",
                                                                List.of(
                                                                        Map.of(
                                                                                "type",
                                                                                reference.type(),
                                                                                "version",
                                                                                reference
                                                                                        .version()))))))),
                        Values.empty());
        server.createContext(
                "/model",
                exchange -> {
                    byte[] body;
                    try {
                        var request = json.readTree(exchange.getRequestBody());
                        assertEquals(
                                policy.contractHash(),
                                request.get("graphCapabilities").get("policyHash").textValue());
                        assertTrue(request.has("actionSchema"));
                        AgentAction action;
                        if (calls.incrementAndGet() == 1) {
                            assertEquals(0, taskCalls.get());
                            action = new AgentAction.EvolveGraph(plan);
                        } else {
                            assertEquals(1, taskCalls.get());
                            assertTrue(request.get("context").toString().contains("COMPLETED"));
                            action = new AgentAction.Finish(Values.of("answer", 42));
                        }
                        body =
                                ("{\"action\":"
                                                + AgentActionCodec.toJson(action)
                                                + ",\"usage\":{\"inputTokens\":2,\"outputTokens\":3,\"estimatedCostMicros\":0}}")
                                        .getBytes(StandardCharsets.UTF_8);
                    } catch (Throwable invalid) {
                        failure.set(invalid);
                        body = "{}".getBytes(StandardCharsets.UTF_8);
                    }
                    exchange.getResponseHeaders().set("Content-Type", "application/json");
                    exchange.sendResponseHeaders(200, body.length);
                    exchange.getResponseBody().write(body);
                    exchange.close();
                });
        server.start();
        try (var engine = MerakEngine.createAndStart()) {
            var client =
                    new JsonHttpModelClient(
                            HttpClient.newHttpClient(),
                            new URI(
                                    "http",
                                    null,
                                    "127.0.0.1",
                                    server.getAddress().getPort(),
                                    "/model",
                                    null,
                                    null),
                            () -> "",
                            Duration.ofSeconds(3));
            var result =
                    engine.submit(
                                    AgentJobs.job(
                                            "http.plan",
                                            definition(client)
                                                    .withGraphPolicy(AgentGraphPolicy.of(policy)),
                                            AgentInput.goal("plan")))
                            .await();
            assertNull(failure.get());
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(
                    42,
                    AgentResult.from(result.result()).output().require("answer", Integer.class));
            assertEquals(2, calls.get());
            assertEquals(1, taskCalls.get());
        } finally {
            server.stop(0);
        }
    }

    private static AgentDefinition definition(JsonHttpModelClient model) {
        return new AgentDefinition(
                new TaskReference("http-mock", "1"),
                model,
                Values.empty(),
                "Host rules",
                new ToolRegistry(),
                Set.of(),
                Set.of(),
                ConfigurationSchema.anyObject(),
                AgentLimits.defaults(),
                merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                java.util.Optional.empty());
    }

    @Test
    void realJarModelSpiUsesPublicHttpAndBoundedStructuredResponseWithHostCredentials()
            throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var observed = new AtomicReference<String>();
        var authenticated = new AtomicBoolean();
        server.createContext(
                "/model",
                exchange -> {
                    authenticated.set(
                            "Bearer test-host-secret"
                                    .equals(
                                            exchange.getRequestHeaders()
                                                    .getFirst("Authorization")));
                    observed.set(
                            new String(
                                    exchange.getRequestBody().readNBytes(1_048_577),
                                    StandardCharsets.UTF_8));
                    var body =
                            ("{\"action\":"
                                            + AgentActionCodec.toJson(
                                                    new AgentAction.Finish(Values.of("answer", 42)))
                                            + ",\"usage\":{\"inputTokens\":4,\"outputTokens\":4,\"estimatedCostMicros\":0}}")
                                    .getBytes(StandardCharsets.UTF_8);
                    exchange.getResponseHeaders().set("Content-Type", "application/json");
                    exchange.sendResponseHeaders(200, body.length);
                    exchange.getResponseBody().write(body);
                    exchange.close();
                });
        server.start();
        try (var engine = MerakEngine.createAndStart()) {
            var client =
                    new JsonHttpModelClient(
                            HttpClient.newHttpClient(),
                            new URI(
                                    "http",
                                    null,
                                    "127.0.0.1",
                                    server.getAddress().getPort(),
                                    "/model",
                                    null,
                                    null),
                            () -> "test-host-secret",
                            Duration.ofSeconds(3));
            var handle =
                    engine.submit(
                            AgentJobs.job("http", definition(client), AgentInput.goal("answer")));
            var result = handle.await();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(
                    42,
                    AgentResult.from(result.result()).output().require("answer", Integer.class));
            assertTrue(authenticated.get());
            assertFalse(observed.get().contains("test-host-secret"));
            var document = new ObjectMapper().readTree(observed.get());
            assertEquals(8192, document.get("max_total_tokens").longValue());
            assertEquals(31, document.get("remainingTurns").intValue());
            assertFalse(document.has("graphCapabilities"));
            assertFalse(document.has("actionSchema"));
            assertEquals("SYSTEM", document.get("context").get(0).get("source").textValue());
            assertFalse(handle.plan().orElseThrow().toJson().contains("test-host-secret"));
        } finally {
            server.stop(0);
        }
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "unknown-action",
                "duplicate-json-key",
                "negative-usage",
                "oversized",
                "http-error"
            })
    void invalidOrOversizedHttpResponsesNeverBecomeSuccessfulAgentOutput(String mode)
            throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(
                "/model",
                exchange -> {
                    exchange.getRequestBody().close();
                    String response =
                            switch (mode) {
                                case "unknown-action" ->
                                        "{\"action\":{\"formatVersion\":1,\"type\":\"executeScript\"},\"usage\":{\"inputTokens\":0,\"outputTokens\":0,\"estimatedCostMicros\":0}}";
                                case "duplicate-json-key" ->
                                        "{\"action\":{},\"action\":{},\"usage\":{}}";
                                case "negative-usage" ->
                                        "{\"action\":"
                                                + AgentActionCodec.toJson(
                                                        new AgentAction.Finish(Values.empty()))
                                                + ",\"usage\":{\"inputTokens\":-1,\"outputTokens\":0,\"estimatedCostMicros\":0}}";
                                case "oversized" -> "x".repeat(1_048_577);
                                default -> "{}";
                            };
                    byte[] body = response.getBytes(StandardCharsets.UTF_8);
                    exchange.getResponseHeaders().set("Content-Type", "application/json");
                    exchange.sendResponseHeaders(
                            mode.equals("http-error") ? 401 : 200, body.length);
                    try {
                        exchange.getResponseBody().write(body);
                    } catch (java.io.IOException cancelled) {
                    } finally {
                        exchange.close();
                    }
                });
        server.start();
        try (var engine = MerakEngine.createAndStart()) {
            var client =
                    new JsonHttpModelClient(
                            HttpClient.newHttpClient(),
                            new URI(
                                    "http",
                                    null,
                                    "127.0.0.1",
                                    server.getAddress().getPort(),
                                    "/model",
                                    null,
                                    null),
                            () -> "",
                            Duration.ofSeconds(3));
            var result =
                    engine.submit(
                                    AgentJobs.job(
                                            "invalid_http",
                                            definition(client),
                                            AgentInput.goal("answer")))
                            .await();
            assertFalse(result.isSucceed());
            assertTrue(result.result().get(AgentResult.RESULT_KEY).isEmpty());
        } finally {
            server.stop(0);
        }
    }
}

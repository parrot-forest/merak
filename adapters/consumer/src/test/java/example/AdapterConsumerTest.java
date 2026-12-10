package example;

import merak.*;
import merak.agent.*;
import merak.api.*;
import merak.graph.*;
import merak.external.*;
import merak.external.executor.*;
import merak.model.*;
import merak.runtime.*;
import java.util.stream.Stream;
import merak.adapter.spring.SpringModelGateway;
import merak.adapter.langchain.LangChainModelGateway;
import merak.adapter.agentscope.AgentScopeModelGateway;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.Function;
import static org.junit.jupiter.api.Assertions.*;

/** All three framework libraries coexist; every production type must load from installed JARs. */
@Timeout(20)
class AdapterConsumerTest {
    static final TaskReference TOOL = new TaskReference("lookup", "1");
    static final CallOptions OPTIONS = CallOptions.within(Duration.ofSeconds(5));

    /** 同一业务场景覆盖全部可用协调后端与执行域，不调用远端模型。 */
    record RuntimeSelection(BackendId backend, ExecutionMode execution) {
        MerakConfigurator.MerakConfiguratorBuilder configuration() {
            var defaults = RuntimeConfiguration.defaults();
            return MerakConfigurator.builder()
                    .runtime(
                            new RuntimeConfiguration(
                                    backend,
                                    Set.of(backend),
                                    defaults.coordinationThreads(),
                                    defaults.mailboxCapacity(),
                                    defaults.controlCellCapacity(),
                                    defaults.eventsPerTurn()))
                    .executionProfiles(
                            List.of(new ExecutionProfile("sdk-consumer", 1, execution, 1, 8)))
                    .defaultExecutionProfile("sdk-consumer");
        }
    }

    static Stream<Arguments> frameworkRuntimes() {
        return Arrays.stream(BackendId.values())
                .flatMap(
                        backend ->
                                Arrays.stream(ExecutionMode.values())
                                        .filter(
                                                mode ->
                                                        mode != ExecutionMode.VIRTUAL
                                                                || Runtime.version().feature()
                                                                        >= 21)
                                        .flatMap(
                                                mode ->
                                                        Stream.of(
                                                                        "spring",
                                                                        "langchain",
                                                                        "agentscope")
                                                                .map(
                                                                        framework ->
                                                                                Arguments.of(
                                                                                        framework,
                                                                                        new RuntimeSelection(
                                                                                                backend,
                                                                                                mode)))));
    }

    static Stream<Arguments> graphRuntimes() {
        return frameworkRuntimes()
                .flatMap(
                        arguments ->
                                Arrays.stream(GraphEvolutionMode.values())
                                        .map(
                                                mode ->
                                                        Arguments.of(
                                                                arguments.get()[0],
                                                                mode.name(),
                                                                arguments.get()[1])));
    }

    static ModelGateway gateway(
            String framework, BlockingDispatcher dispatcher, Function<String, String> invoke) {
        var protocol = new JsonActionProtocol(1_048_576, (in, out) -> in + out);
        return switch (framework) {
            case "spring" ->
                    SpringModelGateway.jsonActions(
                            prompt -> {
                                assertFalse(
                                        ((org.springframework.ai.model.tool.ToolCallingChatOptions)
                                                        prompt.getOptions())
                                                .getInternalToolExecutionEnabled());
                                return new org.springframework.ai.chat.model.ChatResponse(
                                        List.of(
                                                new org.springframework.ai.chat.model.Generation(
                                                        new org.springframework.ai.chat.messages
                                                                .AssistantMessage(
                                                                invoke.apply(
                                                                        prompt.getContents())))),
                                        org.springframework.ai.chat.metadata.ChatResponseMetadata
                                                .builder()
                                                .usage(
                                                        new org.springframework.ai.chat.metadata
                                                                .DefaultUsage(3, 2))
                                                .build());
                            },
                            dispatcher,
                            protocol);
            case "langchain" ->
                    LangChainModelGateway.jsonActions(
                            new dev.langchain4j.model.chat.ChatModel() {
                                public dev.langchain4j.model.chat.response.ChatResponse doChat(
                                        dev.langchain4j.model.chat.request.ChatRequest request) {
                                    return dev.langchain4j.model.chat.response.ChatResponse
                                            .builder()
                                            .aiMessage(
                                                    dev.langchain4j.data.message.AiMessage.from(
                                                            invoke.apply(
                                                                    request.messages().toString())))
                                            .tokenUsage(
                                                    new dev.langchain4j.model.output.TokenUsage(
                                                            3, 2))
                                            .build();
                                }
                            },
                            dispatcher,
                            protocol);
            case "agentscope" ->
                    AgentScopeModelGateway.jsonActions(
                            new io.agentscope.core.model.Model() {
                                public String getModelName() {
                                    return "local-contract";
                                }

                                public reactor.core.publisher.Flux<
                                                io.agentscope.core.model.ChatResponse>
                                        stream(
                                                List<io.agentscope.core.message.Msg> messages,
                                                List<io.agentscope.core.model.ToolSchema> tools,
                                                io.agentscope.core.model.GenerateOptions options) {
                                    assertTrue(tools.isEmpty());
                                    assertEquals(1, options.getExecutionConfig().getMaxAttempts());
                                    return reactor.core.publisher.Flux.defer(
                                            () ->
                                                    reactor.core.publisher.Flux.just(
                                                            io.agentscope.core.model.ChatResponse
                                                                    .builder()
                                                                    .content(
                                                                            List.of(
                                                                                    io.agentscope
                                                                                            .core
                                                                                            .message
                                                                                            .TextBlock
                                                                                            .builder()
                                                                                            .text(
                                                                                                    invoke
                                                                                                            .apply(
                                                                                                                    messages
                                                                                                                            .stream()
                                                                                                                            .map(
                                                                                                                                    io
                                                                                                                                                    .agentscope
                                                                                                                                                    .core
                                                                                                                                                    .message
                                                                                                                                                    .Msg
                                                                                                                                            ::getTextContent)
                                                                                                                            .collect(
                                                                                                                                    java
                                                                                                                                            .util
                                                                                                                                            .stream
                                                                                                                                            .Collectors
                                                                                                                                            .joining(
                                                                                                                                                    "\n"))))
                                                                                            .build()))
                                                                    .usage(
                                                                            new io.agentscope.core
                                                                                    .model
                                                                                    .ChatUsage(
                                                                                    3, 2, 0))
                                                                    .build()));
                                }
                            },
                            dispatcher,
                            protocol);
            default -> throw new IllegalArgumentException(framework);
        };
    }

    static AgentDefinition definition(
            ModelGateway gateway,
            ToolRegistry tools,
            Set<TaskReference> allowed,
            Set<String> permissions,
            AgentLimits limits) {
        return new AgentDefinition(
                new TaskReference("model", "1"),
                new GatewayModelClient(gateway, OPTIONS),
                Values.empty(),
                "rules",
                tools,
                allowed,
                permissions,
                ConfigurationSchema.anyObject(),
                limits,
                merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                java.util.Optional.empty());
    }

    static String json(AgentAction action) {
        return AgentActionCodec.toJson(action);
    }

    static ToolDescriptor tool(boolean approval) {
        return new ToolDescriptor(
                TOOL,
                ConfigurationSchema.anyObject(),
                ConfigurationSchema.anyObject(),
                TaskDescriptor.Effect.READ_ONLY,
                TaskDescriptor.Recovery.REPLAY_SAFE,
                Duration.ofSeconds(3),
                "lookup",
                1,
                0,
                Set.of("read"),
                approval,
                CancellationCapability.REQUEST_ONLY);
    }

    static void eventually(java.util.function.BooleanSupplier condition) throws Exception {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > end) fail("Condition did not become true");
            Thread.sleep(2);
        }
    }

    @Test
    void installedArtifactsOnly() {
        for (var type :
                List.of(
                        MerakEngine.class,
                        ModelGateway.class,
                        ExternalClient.class,
                        BoundedBlockingDispatcher.class,
                        SpringModelGateway.class,
                        LangChainModelGateway.class,
                        AgentScopeModelGateway.class))
            assertTrue(
                    type.getResource(type.getSimpleName() + ".class").toString().startsWith("jar:"),
                    type.getName());
    }

    @ParameterizedTest
    @MethodSource("frameworkRuntimes")
    void exactToolArgumentsRequireHostApprovalAndOriginalLoopResumes(
            String framework, RuntimeSelection selection) throws Exception {
        var turns = new AtomicInteger();
        var toolsCalled = new AtomicInteger();
        try (var dispatcher = BoundedBlockingDispatcher.platform(2, 8);
                var engine =
                        MerakEngine.createAndStart(
                                selection.configuration().workerThreads(1).build())) {
            var gateway =
                    gateway(
                            framework,
                            dispatcher,
                            prompt -> {
                                assertTrue(
                                        Thread.currentThread()
                                                .getName()
                                                .startsWith("merak-external"));
                                return json(
                                        turns.incrementAndGet() == 1
                                                ? new AgentAction.CallTools(
                                                        List.of(
                                                                new ToolCall(
                                                                        "call.1",
                                                                        TOOL,
                                                                        Values.of(
                                                                                "query", "exact"))))
                                                : new AgentAction.Finish(Values.of("answer", 42)));
                            });
            var toolClient =
                    new BlockingClient<ToolCall, Values>(
                            dispatcher,
                            call -> {
                                assertEquals(
                                        "exact", call.arguments().require("query", String.class));
                                toolsCalled.incrementAndGet();
                                return Values.of("value", 42);
                            });
            var tools =
                    new ToolRegistry()
                            .register(tool(true), new GatewayToolClient(toolClient, OPTIONS));
            var handle =
                    engine.submit(
                            AgentJobs.job(
                                    "approval",
                                    definition(
                                            gateway,
                                            tools,
                                            Set.of(TOOL),
                                            Set.of("read"),
                                            AgentLimits.defaults()),
                                    AgentInput.goal("query")));
            eventually(() -> !handle.waitSnapshots().isEmpty());
            assertEquals(0, toolsCalled.get());
            assertEquals(1, turns.get());
            var wait = handle.waitSnapshots().values().iterator().next();
            var event =
                    wait.event(
                            UUID.randomUUID(),
                            Values.copyOf(
                                    Map.of(
                                            "approved",
                                            true,
                                            "contentHash",
                                            wait.request()
                                                    .metadata()
                                                    .require("contentHash", String.class))));
            assertEquals(
                    EventReceipt.Status.ACCEPTED,
                    handle.signal(event).toCompletableFuture().get(5, TimeUnit.SECONDS).status());
            var result = handle.await();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(
                    42,
                    AgentResult.from(result.result()).output().require("answer", Integer.class));
            assertEquals(
                    10, AgentResult.from(result.result()).usage().spentTokens().intValueExact());
            assertEquals(1, toolsCalled.get());
            assertEquals(2, turns.get());
        }
    }

    @ParameterizedTest
    @MethodSource("frameworkRuntimes")
    void permissionDenialNeverInvokesTool(String framework, RuntimeSelection selection)
            throws Exception {
        var toolsCalled = new AtomicInteger();
        try (var dispatcher = BoundedBlockingDispatcher.platform(1, 2);
                var engine = MerakEngine.createAndStart(selection.configuration().build())) {
            var gateway =
                    gateway(
                            framework,
                            dispatcher,
                            p ->
                                    json(
                                            new AgentAction.CallTools(
                                                    List.of(
                                                            new ToolCall(
                                                                    "call.1",
                                                                    TOOL,
                                                                    Values.empty())))));
            var tools =
                    new ToolRegistry()
                            .register(
                                    tool(false),
                                    (call, ctx) -> {
                                        toolsCalled.incrementAndGet();
                                        return CompletableFuture.completedFuture(Values.empty());
                                    });
            var result =
                    engine.submit(
                                    AgentJobs.job(
                                            "denied",
                                            definition(
                                                    gateway,
                                                    tools,
                                                    Set.of(TOOL),
                                                    Set.of(),
                                                    AgentLimits.defaults()),
                                            AgentInput.goal("query")))
                            .await();
            assertFalse(result.isSucceed());
            assertEquals(0, toolsCalled.get());
        }
    }

    @ParameterizedTest
    @MethodSource("graphRuntimes")
    void frameworkGeneratedGraphExecutesAndReturnsFeedback(
            String framework, String modeName, RuntimeSelection selection) throws Exception {
        var mode = GraphEvolutionMode.valueOf(modeName);
        var ref = new TaskReference("calculate", "1");
        var turns = new AtomicInteger();
        var executed = new AtomicInteger();
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        ref,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                config ->
                                        ctx -> {
                                            executed.incrementAndGet();
                                            ctx.setResult("answer", 42);
                                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(ref)
                        .modes(Set.of(mode))
                        .build();
        try (var dispatcher = BoundedBlockingDispatcher.platform(1, 2);
                var engine =
                        MerakEngine.createAndStart(
                                selection
                                        .configuration()
                                        .workerThreads(1)
                                        .maxMaterializedNodes(1)
                                        .build())) {
            var gateway =
                    gateway(
                            framework,
                            dispatcher,
                            prompt -> {
                                if (turns.incrementAndGet() == 1) {
                                    assertTrue(prompt.contains("graphCapabilities"));
                                    var node =
                                            Values.copyOf(
                                                    Map.of(
                                                            "id",
                                                            "generated",
                                                            "tasks",
                                                            List.of(
                                                                    Map.of(
                                                                            "type",
                                                                            ref.type(),
                                                                            "version",
                                                                            ref.version()))));
                                    var plan =
                                            mode == GraphEvolutionMode.PATCH_SCOPE
                                                    ? GraphEvolutionRequest.patch(
                                                            "plan",
                                                            0,
                                                            GraphPatch.builder()
                                                                    .addNode(node)
                                                                    .build())
                                                    : new GraphEvolutionRequest(
                                                            "plan",
                                                            mode,
                                                            0,
                                                            GraphDocument.of(
                                                                    Values.copyOf(
                                                                            Map.of(
                                                                                    "schemaVersion",
                                                                                    1,
                                                                                    "nodes",
                                                                                    List.of(
                                                                                            node
                                                                                                    .asMap())))),
                                                            Values.empty(),
                                                            null,
                                                            null,
                                                            merak.api.GraphEvolutionRequest
                                                                    .FailurePolicy.FAIL_NODE,
                                                            null);
                                    return json(new AgentAction.EvolveGraph(plan));
                                }
                                assertTrue(prompt.contains("COMPLETED"));
                                assertTrue(prompt.contains("42"));
                                return json(new AgentAction.Finish(Values.of("answer", 42)));
                            });
            var def =
                    definition(
                                    gateway,
                                    new ToolRegistry(),
                                    Set.of(),
                                    Set.of(),
                                    AgentLimits.defaults())
                            .withGraphPolicy(AgentGraphPolicy.of(policy));
            var result =
                    engine.submit(AgentJobs.job("graph", def, AgentInput.goal("calculate")))
                            .await();
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(1, executed.get());
            assertEquals(2, turns.get());
        }
    }

    @ParameterizedTest
    @MethodSource("frameworkRuntimes")
    void runtimeTimeoutPublishesTerminalButRetainsLateUsageAndQuota(
            String framework, RuntimeSelection selection) throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        try (var dispatcher = BoundedBlockingDispatcher.platform(1, 0);
                var engine = MerakEngine.createAndStart(selection.configuration().build())) {
            var gateway =
                    gateway(
                            framework,
                            dispatcher,
                            p -> {
                                entered.countDown();
                                while (release.getCount() != 0)
                                    try {
                                        release.await();
                                    } catch (InterruptedException ignored) {
                                    }
                                return json(new AgentAction.Finish(Values.of("answer", 42)));
                            });
            var limits =
                    AgentLimits.defaults().toBuilder().modelTimeout(Duration.ofMillis(200)).build();
            var handle =
                    engine.submit(
                            AgentJobs.job(
                                    "timeout",
                                    definition(
                                            gateway,
                                            new ToolRegistry(),
                                            Set.of(),
                                            Set.of(),
                                            limits),
                                    AgentInput.goal("query")));
            try {
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                assertFalse(
                        handle.completion()
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS)
                                .isSucceed());
                assertEquals(1, dispatcher.snapshot().active());
            } finally {
                release.countDown();
            }
            eventually(
                    () ->
                            AgentEvent.latestUsage(handle)
                                            .orElseThrow()
                                            .spentTokens()
                                            .intValueExact()
                                    == 5);
            eventually(() -> dispatcher.snapshot().active() == 0);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"spring", "langchain", "agentscope"})
    void actualLocalHttpTransportAndMalformedResponseDoNotRetry(String framework) throws Exception {
        var server =
                com.sun.net.httpserver.HttpServer.create(
                        new java.net.InetSocketAddress("127.0.0.1", 0), 0);
        var calls = new AtomicInteger();
        server.createContext(
                "/model",
                exchange -> {
                    calls.incrementAndGet();
                    var data = "malformed".getBytes(java.nio.charset.StandardCharsets.UTF_8);
                    exchange.getRequestBody().readAllBytes();
                    exchange.sendResponseHeaders(200, data.length);
                    try (var out = exchange.getResponseBody()) {
                        out.write(data);
                    }
                });
        server.start();
        try (var dispatcher = BoundedBlockingDispatcher.platform(1, 1)) {
            var client = java.net.http.HttpClient.newHttpClient();
            var gateway =
                    gateway(
                            framework,
                            dispatcher,
                            p -> {
                                try {
                                    return client.send(
                                                    java.net.http.HttpRequest.newBuilder(
                                                                    java.net.URI.create(
                                                                            "http://127.0.0.1:"
                                                                                    + server.getAddress()
                                                                                            .getPort()
                                                                                    + "/model"))
                                                            .POST(
                                                                    java.net.http.HttpRequest
                                                                            .BodyPublishers
                                                                            .ofString(p))
                                                            .timeout(Duration.ofSeconds(3))
                                                            .build(),
                                                    java.net.http.HttpResponse.BodyHandlers
                                                            .ofString())
                                            .body();
                                } catch (Exception e) {
                                    throw new CompletionException(e);
                                }
                            });
            var request =
                    new ModelRequest(
                            new TaskReference("model", "1"),
                            Values.empty(),
                            "query",
                            List.of(),
                            List.of(),
                            100,
                            100,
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
            assertThrows(
                    ExecutionException.class,
                    () ->
                            gateway.execute(request, OPTIONS)
                                    .completion()
                                    .toCompletableFuture()
                                    .get(5, TimeUnit.SECONDS));
            assertEquals(1, calls.get());
        } finally {
            server.stop(0);
        }
    }
}

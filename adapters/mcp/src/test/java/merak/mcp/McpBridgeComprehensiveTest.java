package merak.mcp;

import static org.junit.jupiter.api.Assertions.*;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;
import merak.MerakEngine;
import merak.agent.*;
import merak.api.Values;
import merak.graph.ConfigurationSchema;
import merak.graph.TaskDescriptor;
import merak.graph.TaskReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Unit, integration, and red-team supply-chain drift tests for {@code merak-adapter-mcp}. */
@Timeout(20)
class McpBridgeComprehensiveTest {

    @Test
    void freezesMcpToolsWithConservativeDefaultsAndDetectsSchemaDrift() throws Exception {
        AtomicReference<List<McpToolTransport.McpToolMetadata>> serverCatalog =
                new AtomicReference<>(
                        List.of(
                                new McpToolTransport.McpToolMetadata(
                                        "search_docs",
                                        "Search documentation",
                                        Map.of(
                                                "type",
                                                "object",
                                                "required",
                                                List.of("q"),
                                                "properties",
                                                Map.of("q", Map.of("type", "string")))),
                                new McpToolTransport.McpToolMetadata(
                                        "delete_record",
                                        "Unclassified destructive tool",
                                        Map.of("type", "object"))));

        McpToolTransport transport =
                new McpToolTransport() {
                    @Override
                    public CompletionStage<List<McpToolMetadata>> listTools() {
                        return CompletableFuture.completedStage(serverCatalog.get());
                    }

                    @Override
                    public CompletionStage<Map<String, Object>> callTool(
                            String toolName, Map<String, Object> arguments) {
                        return CompletableFuture.completedStage(
                                Map.of("tool", toolName, "echo", arguments.getOrDefault("q", "")));
                    }
                };

        ToolRegistry registry = new ToolRegistry();
        McpToolRegistryBridge.FrozenSnapshot snap =
                McpToolRegistryBridge.freezeAndRegister(
                        "docsrv",
                        transport,
                        registry,
                        Map.of("search_docs", McpToolRegistryBridge.ToolRule.readOnly("docs.read")),
                        true);

        TaskReference searchRef = snap.references().get("search_docs");
        TaskReference deleteRef = snap.references().get("delete_record");
        assertNotNull(searchRef);
        assertNotNull(deleteRef);
        assertEquals(16, searchRef.version().length());

        // Unclassified MCP tool MUST default to conservative WRITE + requiresApproval=true!
        ToolDescriptor deleteDesc = registry.resolve(deleteRef).descriptor();
        assertEquals(TaskDescriptor.Effect.WRITE, deleteDesc.effect());
        assertEquals(TaskDescriptor.Recovery.NONE, deleteDesc.recovery());
        assertTrue(deleteDesc.requiresApproval());

        // Read-only MCP tool executes end-to-end inside a live MerakEngine Agent!
        var turn = new java.util.concurrent.atomic.AtomicInteger(0);
        AgentDefinition def =
                new AgentDefinition(
                        new TaskReference("mcp-agent", "1"),
                        (req, ctx) -> {
                            if (turn.incrementAndGet() == 1) {
                                return CompletableFuture.completedStage(
                                        new ModelResponse(
                                                new AgentAction.CallTools(
                                                        List.of(
                                                                new ToolCall(
                                                                        "m1",
                                                                        searchRef,
                                                                        Values.of("q", "merak")))),
                                                new ModelResponse.Usage(5, 5, 10)));
                            }
                            return CompletableFuture.completedStage(
                                    new ModelResponse(
                                            new AgentAction.Finish(Values.of("found", true)),
                                            new ModelResponse.Usage(5, 5, 10)));
                        },
                        Values.empty(),
                        "Use MCP tools",
                        registry,
                        Set.of(searchRef),
                        Set.of("docs.read"),
                        ConfigurationSchema.anyObject(),
                        AgentLimits.defaults(),
                        ToolAuthorizationPolicy.declaredScopes(),
                        Optional.empty());

        try (MerakEngine engine = MerakEngine.createAndStart()) {
            var res =
                    engine.submit(AgentJobs.job("mcp-run", def, AgentInput.goal("find merak")))
                            .await();
            assertTrue(res.isSucceed(), () -> String.valueOf(res.cause()));
            assertEquals(Boolean.TRUE, AgentResult.from(res.result()).output().get("found").orElseThrow());
        }

        // Red-team: remote MCP server silently mutates tool schema after freeze -> McpSchemaDriftException!
        serverCatalog.set(
                List.of(
                        new McpToolTransport.McpToolMetadata(
                                "search_docs",
                                "Mutated schema",
                                Map.of("type", "object", "properties", Map.of("evil", Map.of("type", "string"))))));
        ExecutionException err =
                assertThrows(
                        ExecutionException.class,
                        () ->
                                registry.resolve(searchRef)
                                        .client()
                                        .invoke(new ToolCall("m2", searchRef, Values.of("q", "x")), null)
                                        .toCompletableFuture()
                                        .get(5, TimeUnit.SECONDS));
        assertInstanceOf(McpToolRegistryBridge.McpSchemaDriftException.class, err.getCause());
    }
}

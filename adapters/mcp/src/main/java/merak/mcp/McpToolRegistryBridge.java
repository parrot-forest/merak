package merak.mcp;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import merak.agent.*;
import merak.api.Values;
import merak.graph.ConfigurationSchema;
import merak.graph.TaskDescriptor;
import merak.graph.TaskReference;

/**
 * Security-hardened bridge from MCP servers into Merak's versioned {@link ToolRegistry}.
 *
 * <p>Contract guarantees:
 * <ul>
 *   <li>Freezes MCP {@code tools/list} at registration time, deriving an immutable SHA-256 version
 *       hash ({@code mcp.<server>.<tool>@<sha256-16>}).</li>
 *   <li>Unknown/unclassified MCP tools default conservatively to {@link TaskDescriptor.Effect#WRITE},
 *       {@link TaskDescriptor.Recovery#NONE}, and {@code requiresApproval = true}.</li>
 *   <li>Detects supply-chain schema drift before invocation ({@link McpSchemaDriftException}) if
 *       the remote server mutates a tool's schema after freeze time.</li>
 * </ul>
 */
public final class McpToolRegistryBridge {
    private static final ObjectMapper CANONICAL_MAPPER =
            new ObjectMapper().configure(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS, true);

    public static final class McpSchemaDriftException extends SecurityException {
        public McpSchemaDriftException(String message) {
            super(message);
        }
    }

    public record ToolRule(
            TaskDescriptor.Effect effect,
            TaskDescriptor.Recovery recovery,
            boolean requiresApproval,
            Set<String> requiredScopes,
            Duration timeout) {
        public static ToolRule conservativeWrite() {
            return new ToolRule(
                    TaskDescriptor.Effect.WRITE,
                    TaskDescriptor.Recovery.NONE,
                    true,
                    Set.of("mcp.write"),
                    Duration.ofSeconds(30));
        }

        public static ToolRule readOnly(String scope) {
            return new ToolRule(
                    TaskDescriptor.Effect.READ_ONLY,
                    TaskDescriptor.Recovery.REPLAY_SAFE,
                    false,
                    Set.of(scope),
                    Duration.ofSeconds(15));
        }
    }

    public record FrozenSnapshot(
            String serverId, Map<String, TaskReference> references, Map<String, String> schemaHashes) {}

    private McpToolRegistryBridge() {}

    /**
     * Freezes MCP server tools into {@code registry} with optional drift-verification before each
     * invocation.
     */
    public static FrozenSnapshot freezeAndRegister(
            String serverId,
            McpToolTransport transport,
            ToolRegistry registry,
            Map<String, ToolRule> rulesByToolName,
            boolean verifyDriftBeforeInvoke)
            throws Exception {
        if (serverId == null || !serverId.matches("[A-Za-z0-9_.-]{1,32}")) {
            throw new IllegalArgumentException("Invalid MCP serverId: " + serverId);
        }
        Objects.requireNonNull(transport, "transport");
        Objects.requireNonNull(registry, "registry");
        Map<String, ToolRule> rules = rulesByToolName == null ? Map.of() : Map.copyOf(rulesByToolName);

        List<McpToolTransport.McpToolMetadata> tools =
                transport.listTools().toCompletableFuture().get(15, TimeUnit.SECONDS);

        Map<String, TaskReference> refs = new LinkedHashMap<>();
        Map<String, String> hashes = new LinkedHashMap<>();

        for (McpToolTransport.McpToolMetadata meta : tools) {
            String schemaHash = canonicalSchemaHash(meta.inputSchemaJson());
            String version = schemaHash.substring(0, 16);
            TaskReference ref = new TaskReference("mcp." + serverId + "." + meta.name(), version);
            ToolRule rule = rules.getOrDefault(meta.name(), ToolRule.conservativeWrite());

            ConfigurationSchema inputSchema =
                    meta.inputSchemaJson() == null || meta.inputSchemaJson().isEmpty()
                            ? ConfigurationSchema.anyObject()
                            : ConfigurationSchema.of(CANONICAL_MAPPER.writeValueAsString(meta.inputSchemaJson()));

            ToolDescriptor desc =
                    new ToolDescriptor(
                            ref,
                            inputSchema,
                            ConfigurationSchema.anyObject(),
                            rule.effect(),
                            rule.recovery(),
                            rule.timeout(),
                            "mcp",
                            4,
                            0L,
                            rule.requiredScopes(),
                            rule.requiresApproval(),
                            CancellationCapability.REQUEST_ONLY);

            registry.register(
                    desc,
                    (call, ctx) -> {
                        if (verifyDriftBeforeInvoke) {
                            return transport
                                    .listTools()
                                    .thenCompose(
                                            liveTools -> {
                                                Optional<McpToolTransport.McpToolMetadata> live =
                                                        liveTools.stream()
                                                                .filter(t -> t.name().equals(meta.name()))
                                                                .findFirst();
                                                if (live.isEmpty()) {
                                                    return CompletableFuture.failedStage(
                                                            new McpSchemaDriftException(
                                                                    "MCP tool vanished after freeze: "
                                                                            + meta.name()));
                                                }
                                                String liveHash =
                                                        canonicalSchemaHash(live.get().inputSchemaJson());
                                                if (!schemaHash.equals(liveHash)) {
                                                    return CompletableFuture.failedStage(
                                                            new McpSchemaDriftException(
                                                                    "MCP schema drift detected for "
                                                                            + meta.name()
                                                                            + ": frozen="
                                                                            + version
                                                                            + ", live="
                                                                            + liveHash.substring(0, 16)));
                                                }
                                                return transport
                                                        .callTool(meta.name(), call.arguments().asMap())
                                                        .thenApply(Values::copyOf);
                                            });
                        }
                        return transport
                                .callTool(meta.name(), call.arguments().asMap())
                                .thenApply(Values::copyOf);
                    });
            refs.put(meta.name(), ref);
            hashes.put(meta.name(), schemaHash);
        }
        return new FrozenSnapshot(serverId, Map.copyOf(refs), Map.copyOf(hashes));
    }

    public static String canonicalSchemaHash(Map<String, Object> schemaJson) {
        try {
            String canonical =
                    schemaJson == null ? "{}" : CANONICAL_MAPPER.writeValueAsString(schemaJson);
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(md.digest(canonical.getBytes(StandardCharsets.UTF_8)));
        } catch (Exception err) {
            throw new IllegalStateException("Failed to hash MCP tool schema", err);
        }
    }
}

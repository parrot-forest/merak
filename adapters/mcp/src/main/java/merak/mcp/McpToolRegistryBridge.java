package merak.mcp;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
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
 *   <li>Freezes MCP {@code tools/list} (name + description + inputSchema) at registration time,
 *       deriving an immutable SHA-256 version hash ({@code mcp.<server>.<tool>@<sha256-16>}).</li>
 *   <li>Validates all tools atomically before mutating {@link ToolRegistry}.</li>
 *   <li>Sanitizes {@code null} entries in MCP responses so {@link Values#copyOf} never throws
 *       {@link NullPointerException}.</li>
 *   <li>Unknown/unclassified MCP tools default conservatively to {@link TaskDescriptor.Effect#WRITE},
 *       {@link TaskDescriptor.Recovery#NONE}, and {@code requiresApproval = true}.</li>
 *   <li>Detects supply-chain schema &amp; description drift before invocation
 *       ({@link McpSchemaDriftException}).</li>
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

    @FunctionalInterface
    public interface McpReconciler {
        CompletionStage<AgentOperationResolution<Values>> reconcile(
                String toolName, ToolCall call, AgentCallContext context);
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

    public static FrozenSnapshot freezeAndRegister(
            String serverId,
            McpToolTransport transport,
            ToolRegistry registry,
            Map<String, ToolRule> rulesByToolName,
            boolean verifyDriftBeforeInvoke)
            throws Exception {
        return freezeAndRegister(
                serverId, transport, registry, rulesByToolName, verifyDriftBeforeInvoke, null);
    }

    /**
     * Freezes MCP server tools into {@code registry} atomically with optional drift-verification
     * and optional {@link McpReconciler} for {@link TaskDescriptor.Recovery#RECONCILE} tools.
     */
    public static FrozenSnapshot freezeAndRegister(
            String serverId,
            McpToolTransport transport,
            ToolRegistry registry,
            Map<String, ToolRule> rulesByToolName,
            boolean verifyDriftBeforeInvoke,
            McpReconciler reconciler)
            throws Exception {
        if (serverId == null || !serverId.matches("[A-Za-z0-9_.-]{1,32}")) {
            throw new IllegalArgumentException("Invalid MCP serverId: " + serverId);
        }
        Objects.requireNonNull(transport, "transport");
        Objects.requireNonNull(registry, "registry");
        Map<String, ToolRule> rules = rulesByToolName == null ? Map.of() : Map.copyOf(rulesByToolName);

        List<McpToolTransport.McpToolMetadata> tools =
                transport.listTools().toCompletableFuture().get(15, TimeUnit.SECONDS);

        record PreparedRegistration(
                String name, String hash, ToolDescriptor descriptor, ToolClient client) {}

        List<PreparedRegistration> prepared = new ArrayList<>(tools.size());
        Set<String> seenNames = new HashSet<>();

        // Phase 1: Validate and compile ALL tools before registering any into ToolRegistry.
        for (McpToolTransport.McpToolMetadata meta : tools) {
            if (meta == null || meta.name() == null || meta.name().isBlank()) {
                throw new IllegalArgumentException("MCP server returned a tool with blank name");
            }
            if (!seenNames.add(meta.name())) {
                throw new IllegalArgumentException("Duplicate MCP tool name: " + meta.name());
            }
            String toolHash = canonicalToolHash(meta);
            String version = toolHash.substring(0, 16);
            TaskReference ref = new TaskReference("mcp." + serverId + "." + meta.name(), version);
            ToolRule rule = rules.getOrDefault(meta.name(), ToolRule.conservativeWrite());
            if (rule.recovery() == TaskDescriptor.Recovery.RECONCILE && reconciler == null) {
                throw new IllegalArgumentException(
                        "Tool " + meta.name() + " declares Recovery.RECONCILE without an McpReconciler");
            }

            ConfigurationSchema inputSchema = compileInputSchema(meta.inputSchemaJson());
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

            ToolClient baseClient =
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
                                                String liveHash = canonicalToolHash(live.get());
                                                if (!toolHash.equals(liveHash)) {
                                                    return CompletableFuture.failedStage(
                                                            new McpSchemaDriftException(
                                                                    "MCP schema/description drift detected for "
                                                                            + meta.name()
                                                                            + ": frozen="
                                                                            + version
                                                                            + ", live="
                                                                            + liveHash.substring(0, 16)));
                                                }
                                                return transport
                                                        .callTool(meta.name(), call.arguments().asMap())
                                                        .thenApply(McpToolRegistryBridge::toSafeValues);
                                            });
                        }
                        return transport
                                .callTool(meta.name(), call.arguments().asMap())
                                .thenApply(McpToolRegistryBridge::toSafeValues);
                    };

            ToolClient effectiveClient =
                    rule.recovery() == TaskDescriptor.Recovery.RECONCILE
                            ? new ReconcilingToolClient() {
                                @Override
                                public TaskReference recoveryReference() {
                                    return new TaskReference(
                                            "mcp." + serverId + "." + meta.name() + ".reconcile", version);
                                }

                                @Override
                                public CompletionStage<Values> invoke(
                                        ToolCall call, AgentCallContext context) throws Exception {
                                    return baseClient.invoke(call, context);
                                }

                                @Override
                                public CompletionStage<AgentOperationResolution<Values>> reconcile(
                                        ToolCall call, AgentCallContext context) {
                                    return reconciler.reconcile(meta.name(), call, context);
                                }
                            }
                            : baseClient;

            prepared.add(new PreparedRegistration(meta.name(), toolHash, desc, effectiveClient));
        }

        // Phase 2: Commit all validated tools into ToolRegistry.
        Map<String, TaskReference> refs = new LinkedHashMap<>();
        Map<String, String> hashes = new LinkedHashMap<>();
        for (PreparedRegistration reg : prepared) {
            registry.register(reg.descriptor(), reg.client());
            refs.put(reg.name(), reg.descriptor().reference());
            hashes.put(reg.name(), reg.hash());
        }
        return new FrozenSnapshot(serverId, Map.copyOf(refs), Map.copyOf(hashes));
    }

    private static ConfigurationSchema compileInputSchema(Map<String, Object> rawSchema)
            throws Exception {
        if (rawSchema == null || rawSchema.isEmpty()) {
            return ConfigurationSchema.anyObject();
        }
        Map<String, Object> normalized = normalizeSchemaNode(rawSchema, true);
        return ConfigurationSchema.of(CANONICAL_MAPPER.writeValueAsString(normalized));
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> normalizeSchemaNode(
            Map<String, Object> raw, boolean isRootSchema) {
        Map<String, Object> copy = new LinkedHashMap<>();
        for (var entry : raw.entrySet()) {
            String key = entry.getKey();
            Object val = entry.getValue();
            if ("$schema".equals(key) || "$id".equals(key) || "$comment".equals(key) || val == null) {
                continue;
            }
            if ("properties".equals(key) && val instanceof Map<?, ?> propsMap) {
                Map<String, Object> normProps = new LinkedHashMap<>();
                for (var pe : propsMap.entrySet()) {
                    if (pe.getKey() == null || pe.getValue() == null) continue;
                    if (pe.getValue() instanceof Map<?, ?> propSchema) {
                        normProps.put(
                                String.valueOf(pe.getKey()),
                                normalizeSchemaNode((Map<String, Object>) propSchema, false));
                    } else {
                        normProps.put(String.valueOf(pe.getKey()), pe.getValue());
                    }
                }
                copy.put(key, normProps);
            } else if ("items".equals(key) && val instanceof Map<?, ?> itemSchema) {
                copy.put(key, normalizeSchemaNode((Map<String, Object>) itemSchema, false));
            } else {
                copy.put(key, val);
            }
        }
        if (isRootSchema && !copy.containsKey("type")) {
            copy.put("type", "object");
        }
        return copy;
    }

    static Values toSafeValues(Map<String, Object> raw) {
        if (raw == null || raw.isEmpty()) {
            return Values.empty();
        }
        Map<String, Object> sanitized = sanitizeMap(raw);
        return Values.copyOf(sanitized);
    }

    private static Map<String, Object> sanitizeMap(Map<?, ?> raw) {
        Map<String, Object> out = new LinkedHashMap<>();
        for (var entry : raw.entrySet()) {
            if (entry.getKey() == null || entry.getValue() == null) continue;
            Object sanitized = sanitizeValue(entry.getValue());
            if (sanitized != null) {
                out.put(String.valueOf(entry.getKey()), sanitized);
            }
        }
        return out;
    }

    private static Object sanitizeValue(Object val) {
        if (val == null) return null;
        if (val instanceof Map<?, ?> m) {
            return sanitizeMap(m);
        }
        if (val instanceof List<?> list) {
            List<Object> clean = new ArrayList<>(list.size());
            for (Object item : list) {
                Object s = sanitizeValue(item);
                if (s != null) clean.add(s);
            }
            return List.copyOf(clean);
        }
        return val;
    }

    public static String canonicalToolHash(McpToolTransport.McpToolMetadata meta) {
        try {
            Map<String, Object> fingerprint = new LinkedHashMap<>();
            fingerprint.put("name", meta == null || meta.name() == null ? "" : meta.name());
            fingerprint.put(
                    "description", meta == null || meta.description() == null ? "" : meta.description());
            fingerprint.put(
                    "inputSchema",
                    meta == null || meta.inputSchemaJson() == null ? Map.of() : meta.inputSchemaJson());
            String canonical = CANONICAL_MAPPER.writeValueAsString(fingerprint);
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(md.digest(canonical.getBytes(StandardCharsets.UTF_8)));
        } catch (Exception err) {
            throw new IllegalStateException("Failed to hash MCP tool metadata", err);
        }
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

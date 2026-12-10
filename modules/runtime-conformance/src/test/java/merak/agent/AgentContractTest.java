package merak.agent;

import merak.api.Values;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.time.*;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import static org.junit.jupiter.api.Assertions.*;

class AgentContractTest {
    static ToolDescriptor tool(String type, long cost, int concurrency) {
        return new ToolDescriptor(
                new TaskReference(type, "1"),
                ConfigurationSchema.anyObject(),
                ConfigurationSchema.anyObject(),
                TaskDescriptor.Effect.READ_ONLY,
                TaskDescriptor.Recovery.REPLAY_SAFE,
                Duration.ofSeconds(1),
                "search",
                concurrency,
                cost,
                Set.of("read"),
                false,
                merak.agent.CancellationCapability.REQUEST_ONLY);
    }

    static AgentDefinition definition(AgentLimits limits) {
        return new AgentDefinition(
                new TaskReference("model", "1"),
                (request, context) ->
                        CompletableFuture.completedFuture(
                                new ModelResponse(
                                        new AgentAction.Finish(Values.empty()),
                                        new ModelResponse.Usage(0, 0, 0))),
                Values.empty(),
                "system",
                new ToolRegistry(),
                Set.of(),
                Set.of(),
                ConfigurationSchema.anyObject(),
                limits,
                merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                java.util.Optional.empty());
    }

    private static ToolCall call(Values arguments) {
        return new ToolCall("c1", new TaskReference("lookup", "1"), arguments);
    }

    @Test
    void argumentsAndMessagesAreDeeplyFrozen() {
        var list = new ArrayList<>(List.of("original"));
        var map = new LinkedHashMap<String, Object>();
        map.put("nested", list);
        var call = call(Values.copyOf(map));
        var message = new AgentMessage(AgentMessage.Source.USER, Values.copyOf(map));
        list.set(0, "changed");
        map.put("new", true);
        assertEquals(List.of("original"), call.arguments().require("nested", List.class));
        assertEquals(call.arguments(), message.content());
        assertThrows(
                UnsupportedOperationException.class,
                () -> call.arguments().require("nested", List.class).clear());
    }

    @Test
    void arbitraryObjectsDefaultsAndNullAreRejected() {
        assertThrows(IllegalArgumentException.class, () -> call(Values.of("object", new Object())));
        assertThrows(
                IllegalArgumentException.class,
                () -> new AgentAction.Finish(Values.of("n", Double.NaN)));
        var defaultValue = new merak.core.base.ValueMap();
        defaultValue.setObject("hidden");
        assertThrows(
                IllegalArgumentException.class,
                () -> new AgentMessage(AgentMessage.Source.USER, Values.from(defaultValue)));
        var nested = new HashMap<String, Object>();
        nested.put("n", null);
        assertThrows(IllegalArgumentException.class, () -> call(Values.of("nested", nested)));
    }

    @Test
    void duplicateCallIdsAndUnboundedWaitsAreRejected() {
        var call = call(Values.empty());
        assertThrows(
                IllegalArgumentException.class,
                () -> new AgentAction.CallTools(List.of(call, call)));
        assertThrows(IllegalArgumentException.class, () -> new AgentAction.CallTools(List.of()));
        assertThrows(
                IllegalArgumentException.class,
                () -> new AgentAction.AwaitEvent("e", List.of(call, call), Duration.ofSeconds(1)));
        assertThrows(
                IllegalArgumentException.class,
                () -> new AgentAction.AwaitEvent("e", List.of(), Duration.ZERO));
        assertThrows(
                IllegalArgumentException.class,
                () -> new AgentAction.AwaitEvent("e", List.of(), Duration.ofSeconds(-1)));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new AgentAction.AwaitEvent(
                                "e", List.of(), Duration.ofSeconds(Long.MAX_VALUE)));
        assertEquals(
                List.of(),
                new AgentAction.AwaitEvent("event", List.of(), Duration.ofSeconds(1)).calls());
    }

    @Test
    void registrySnapshotsUseExactVersionsAndCannotBeMutated() {
        var registry = new ToolRegistry();
        var first = tool("lookup", 1, 2);
        registry.register(
                first, (call, context) -> CompletableFuture.completedFuture(Values.empty()));
        var snapshot = registry.snapshot();
        registry.register(
                tool("other", 0, 1),
                (call, context) -> CompletableFuture.completedFuture(Values.empty()));
        assertEquals(1, snapshot.descriptors().size());
        assertEquals(2, registry.descriptors().size());
        assertEquals(first, snapshot.resolve(first.reference()).descriptor());
        assertThrows(
                IllegalArgumentException.class,
                () -> snapshot.resolve(new TaskReference("lookup", "2")));
        assertThrows(
                IllegalArgumentException.class,
                () -> registry.register(first, (call, context) -> null));
        assertThrows(
                UnsupportedOperationException.class,
                () -> snapshot.register(first, (call, context) -> null));
        assertThrows(UnsupportedOperationException.class, () -> snapshot.descriptors().clear());
    }

    @Test
    void definitionSnapshotsHostAuthorizationAndRegistry() {
        var registry = new ToolRegistry();
        var tool = tool("lookup", 0, 1);
        registry.register(tool, (call, context) -> null);
        var scopes = new HashSet<>(Set.of("read"));
        var allowed = new HashSet<>(Set.of(tool.reference()));
        var original = definition(AgentLimits.defaults());
        var definition =
                new AgentDefinition(
                        original.model(),
                        original.modelClient(),
                        Values.empty(),
                        "system",
                        registry,
                        allowed,
                        scopes,
                        original.outputSchema(),
                        original.limits(),
                        merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                        java.util.Optional.empty());
        allowed.clear();
        scopes.clear();
        registry.register(tool("extra", 0, 1), (call, context) -> null);
        assertEquals(Set.of(tool.reference()), definition.allowedTools());
        assertEquals(Set.of("read"), definition.grantedScopes());
        assertEquals(1, definition.tools().descriptors().size());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new AgentDefinition(
                                original.model(),
                                original.modelClient(),
                                Values.empty(),
                                "system",
                                new ToolRegistry(),
                                definition.allowedTools(),
                                Set.of(),
                                original.outputSchema(),
                                original.limits(),
                                merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                                java.util.Optional.empty()));
    }

    @ParameterizedTest
    @ValueSource(strings = {"SYSTEM", "TOOL", "ASSISTANT", "RUNTIME"})
    void initialInputCannotForgeTrustedSources(String source) {
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new AgentInput(
                                "goal",
                                List.of(
                                        new AgentMessage(
                                                AgentMessage.Source.valueOf(source),
                                                Values.empty()))));
    }

    @Test
    void approvalHashCanonicalizesObjectKeysButBindsEverythingElse() {
        var first = new LinkedHashMap<String, Object>();
        first.put("b", 2);
        first.put("a", Map.of("y", 2, "x", 1));
        var second = new LinkedHashMap<String, Object>();
        second.put("a", Map.of("x", 1, "y", 2));
        second.put("b", 2);
        var expiry = Instant.parse("2030-01-01T00:00:00Z");
        var approval =
                new AgentApproval(
                        "approval",
                        List.of(call(Values.copyOf(first))),
                        Set.of("read", "write"),
                        expiry);
        var reordered =
                new AgentApproval(
                        "approval",
                        List.of(call(Values.copyOf(second))),
                        new LinkedHashSet<>(List.of("write", "read")),
                        expiry);
        assertEquals(approval.contentHash(), reordered.contentHash());
        assertTrue(approval.accepts(reordered.contentHash(), expiry.minusNanos(1)));
        assertFalse(approval.accepts(approval.contentHash(), expiry));
        assertFalse(approval.accepts("wrong", expiry.minusSeconds(1)));
        var variants =
                List.of(
                        new AgentApproval(
                                "other", approval.calls(), approval.requiredScopes(), expiry),
                        new AgentApproval(
                                "approval",
                                List.of(call(Values.of("b", 3))),
                                approval.requiredScopes(),
                                expiry),
                        new AgentApproval(
                                "approval",
                                List.of(
                                        new ToolCall(
                                                "c1",
                                                new TaskReference("lookup", "2"),
                                                Values.copyOf(first))),
                                approval.requiredScopes(),
                                expiry),
                        new AgentApproval("approval", approval.calls(), Set.of("read"), expiry),
                        new AgentApproval(
                                "approval",
                                approval.calls(),
                                approval.requiredScopes(),
                                expiry.plusSeconds(1)));
        variants.forEach(variant -> assertNotEquals(approval.contentHash(), variant.contentHash()));
        assertNotEquals(
                call(Values.of("n", 1)).contentHash(), call(Values.of("n", 1L)).contentHash());
    }

    @Test
    void toolsMustDeclareEffectsFiniteTimeoutsAndExplicitWriteRecovery() {
        var good = tool("lookup", 0, 1);
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new ToolDescriptor(
                                good.reference(),
                                good.inputSchema(),
                                good.outputSchema(),
                                TaskDescriptor.Effect.UNKNOWN,
                                TaskDescriptor.Recovery.NONE,
                                good.timeout(),
                                good.category(),
                                1,
                                0,
                                Set.of(),
                                false,
                                merak.agent.CancellationCapability.REQUEST_ONLY));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new ToolDescriptor(
                                good.reference(),
                                good.inputSchema(),
                                good.outputSchema(),
                                TaskDescriptor.Effect.WRITE,
                                TaskDescriptor.Recovery.REPLAY_SAFE,
                                good.timeout(),
                                good.category(),
                                1,
                                0,
                                Set.of(),
                                false,
                                merak.agent.CancellationCapability.REQUEST_ONLY));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new ToolDescriptor(
                                good.reference(),
                                good.inputSchema(),
                                good.outputSchema(),
                                good.effect(),
                                good.recovery(),
                                Duration.ZERO,
                                good.category(),
                                1,
                                0,
                                Set.of(),
                                false,
                                merak.agent.CancellationCapability.REQUEST_ONLY));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new ToolDescriptor(
                                good.reference(),
                                good.inputSchema(),
                                good.outputSchema(),
                                good.effect(),
                                good.recovery(),
                                good.timeout(),
                                " invalid ",
                                1,
                                0,
                                Set.of(),
                                false,
                                merak.agent.CancellationCapability.REQUEST_ONLY));
    }

    @Test
    void limitsRejectInvalidReservationsAndTimeoutOverflow() {
        var base = AgentLimits.defaults();
        assertThrows(
                IllegalArgumentException.class,
                () -> base.toBuilder().modelTokenReservation(base.maxTokens() + 1).build());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        base.toBuilder()
                                .modelCostReservationMicros(base.maxEstimatedCostMicros() + 1)
                                .build());
        assertThrows(
                IllegalArgumentException.class,
                () -> base.toBuilder().maxInFlightRequests(0).build());
        assertThrows(
                IllegalArgumentException.class,
                () -> base.toBuilder().modelTimeout(Duration.ZERO).build());
        assertThrows(
                IllegalArgumentException.class,
                () -> base.toBuilder().deadline(Duration.ofSeconds(Long.MAX_VALUE)).build());
        assertThrows(IllegalArgumentException.class, () -> new ModelResponse.Usage(-1, 0, 0));
    }

    @Test
    void defaultDescriptionsExcludePayloadAndConfiguration() {
        var call = call(Values.of("token", "secret-marker"));
        var message = new AgentMessage(AgentMessage.Source.USER, call.arguments());
        assertFalse(call.toString().contains("secret-marker"));
        assertFalse(message.toString().contains("secret-marker"));
        assertFalse(
                new AgentApproval("a", List.of(call), Set.of(), Instant.now())
                        .toString()
                        .contains("secret-marker"));
    }
}

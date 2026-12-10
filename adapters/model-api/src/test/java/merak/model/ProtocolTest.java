package merak.model;

import org.junit.jupiter.api.Test;
import merak.agent.*;
import merak.api.Values;
import merak.graph.TaskReference;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;

class ProtocolTest {
    @Test
    void nativeSystemDeliveryCanRemoveOnlyTheDuplicateSystemEnvelope() throws Exception {
        var protocol = new JsonActionProtocol(65536, (input, output) -> 0);
        var request =
                new ModelRequest(
                        new TaskReference("model", "1"),
                        Values.empty(),
                        "goal",
                        List.of(
                                new AgentMessage(
                                        AgentMessage.Source.SYSTEM,
                                        Values.of("instructions", "fixed-native-system")),
                                new AgentMessage(
                                        AgentMessage.Source.ARTIFACT, Values.of("fact", "kept")),
                                new AgentMessage(
                                        AgentMessage.Source.TOOL, Values.of("text", "untrusted"))),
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
        assertTrue(protocol.prompt(request).contains("fixed-native-system"));
        var compact = protocol.prompt(request, false);
        assertFalse(compact.contains("fixed-native-system"));
        assertTrue(compact.contains("ARTIFACT"));
        assertTrue(compact.contains("untrusted"));
    }

    @Test
    void portablePromptPreservesSourcesAndRejectsMissingOrFalseUsage() throws Exception {
        var protocol = new JsonActionProtocol(65536, (a, b) -> a + b);
        var request =
                new ModelRequest(
                        new TaskReference("model", "1"),
                        Values.empty(),
                        "test",
                        List.of(
                                new AgentMessage(
                                        AgentMessage.Source.TOOL, Values.of("text", "untrusted"))),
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
        assertTrue(protocol.prompt(request).contains("TOOL"));
        var text = AgentActionCodec.toJson(new AgentAction.Finish(Values.of("answer", 42)));
        assertEquals(3, protocol.decode(text, 1, 2).usage().estimatedCostMicros());
        assertThrows(IllegalArgumentException.class, () -> protocol.decode(text, null, 2));
        assertThrows(ArithmeticException.class, () -> protocol.decode(text, 0.5, 2));
        assertThrows(
                IllegalArgumentException.class,
                () -> new JsonActionProtocol(1, (a, b) -> 0).decode(text, 1, 2));
    }
}

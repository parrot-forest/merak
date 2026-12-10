package merak;

import merak.core.base.ValueMap;
import merak.core.task.TaskNode;
import merak.core.task.tasknode.SerialPipelineTaskNode;
import merak.api.MerakJob;
import merak.api.MerakJobResult;
import merak.api.Values;
import org.junit.jupiter.api.Test;
import java.util.concurrent.TimeUnit;
import static org.junit.jupiter.api.Assertions.*;

class OriginalRegressionTest {
    @Test
    void typedDefaultSlotsHandleAbsentAndPresentValues() {
        ValueMap values = new ValueMap();
        assertTrue(values.getBoolean().isEmpty());
        assertTrue(values.getInteger().isEmpty());
        assertTrue(values.getLong().isEmpty());
        assertTrue(values.getDouble().isEmpty());
        assertTrue(values.getString().isEmpty());
        values.setBoolean(true);
        assertTrue(values.getBoolean().get());
        values.setLong(10L);
        assertEquals(10L, values.getLong().get());
        values.setDouble(2.5);
        assertEquals(2.5, values.getDouble().get());
        values.setString("text");
        assertEquals("text", values.getString().get());
        values.setInteger(7);
        assertEquals(7, values.getInteger().get());
        values.setObject(new Object());
        assertTrue(values.getObject().isDefined());
    }

    @Test
    void allNamedPrimitiveSlotsAndCopyIsolation() {
        ValueMap source = new ValueMap();
        source.setBoolean("flag", true);
        source.setLong("long", 100L);
        source.setDouble("double", 3.5);
        source.setInteger("int", 2);
        source.setString("text", "hello");
        source.setObject("object", this);
        assertTrue(source.getBoolean("flag").get());
        assertEquals(100L, source.getLong("long").get());
        assertEquals(3.5, source.getDouble("double").get());
        assertEquals(2, source.getInteger("int").get());
        assertEquals("hello", source.getString("text").get());
        assertSame(this, source.getObject("object").get());
        ValueMap copy = new ValueMap();
        copy.replace(source);
        copy.setString("text", "changed");
        assertEquals("hello", source.getString("text").get());
        assertEquals(6, copy.getSize());
    }

    @Test
    void duplicatePredecessorDoesNotPrematurelyReleaseJoin() {
        TaskNode<String> node = SerialPipelineTaskNode.create("join");
        node.setInEdgeIndexes(new int[] {1, 2});
        node.resetInput();
        node.addInput(1, "one");
        node.addInput(1, "duplicate");
        assertFalse(node.isAllInputComplete());
        node.addInput(2, "two");
        assertTrue(node.isAllInputComplete());
        node.resetInput();
        assertFalse(node.isAllInputComplete());
        assertThrows(IllegalArgumentException.class, () -> node.addInput(99, "unexpected"));
    }

    @Test
    void defaultConfigurationsDoNotShareMutableState() {
        MerakConfigurator first =
                MerakConfigurator.defaultConf().toBuilder()
                        .defaultTaskTimeout(99)
                        .defaultTaskTimeoutUnit(TimeUnit.SECONDS)
                        .build();
        assertEquals(30000, MerakConfigurator.defaultConf().defaultTaskTimeout());
        assertEquals(
                TimeUnit.MILLISECONDS, MerakConfigurator.defaultConf().defaultTaskTimeoutUnit());
    }

    @Test
    void oldExecutorStringsAndConfigurationSettersAreNotAnApi() {
        assertTrue(
                java.util.Arrays.stream(MerakConfigurator.class.getConstructors())
                        .findAny()
                        .isEmpty());
        assertTrue(
                java.util.Arrays.stream(MerakConfigurator.class.getMethods())
                        .noneMatch(method -> method.getName().startsWith("set")));
        assertTrue(
                java.util.Arrays.stream(merak.api.MerakJob.class.getMethods())
                        .noneMatch(
                                method ->
                                        method.getName().equals("setExecutorType")
                                                || method.getName().equals("getExecutorType")));
    }

    @Test
    void originalResultPreservesObjectAndNamedData() {
        ValueMap source = new ValueMap();
        source.setObject(this);
        source.setLong("x", 123L);
        MerakJobResult result =
                MerakJobResult.completed(
                        java.util.UUID.randomUUID(),
                        "original",
                        MerakJobResult.Status.SUCCEEDED,
                        java.util.Map.of(),
                        Values.from(source),
                        null,
                        java.time.Duration.ZERO,
                        null);
        assertSame(this, java.util.Optional.ofNullable(result.result().defaultValue()).get());
        assertEquals(123L, result.result().get("x", Long.class).get());
        Throwable failure = new Exception("failure");
        assertSame(
                failure,
                MerakJobResult.completed(
                                java.util.UUID.randomUUID(),
                                "failure",
                                MerakJobResult.Status.FAILED,
                                java.util.Map.of(),
                                Values.empty(),
                                failure,
                                java.time.Duration.ZERO,
                                null)
                        .cause());
    }
}

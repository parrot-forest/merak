package merak;

import merak.core.base.ValueMap;
import merak.core.task.TaskNode;
import merak.core.task.tasknode.SerialPipelineTaskNode;
import merak.core.dsl.DSLParserCreate;
import merak.core.dag.DAGSchedulerCreate;
import merak.api.MerakJob;
import merak.api.MerakJobResult;
import merak.core.job.JobResult;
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
        node.getReadyDetector().initOrReset();
        node.addInput(1, "one");
        node.addInput(1, "duplicate");
        assertFalse(node.getReadyDetector().isReady());
        node.addInput(2, "two");
        assertTrue(node.getReadyDetector().isReady());
        node.getReadyDetector().detectorComplete();
        assertFalse(node.getReadyDetector().isReady());
        assertThrows(IllegalArgumentException.class, () -> node.addInput(99, "unexpected"));
    }

    @Test
    void defaultConfigurationsDoNotShareMutableState() {
        MerakConfigurator first = MerakConfigurator.defaultConf();
        first.setDefaultTaskTimeout(99);
        first.setDefaultTaskTimeoutUnit(TimeUnit.SECONDS);
        assertEquals(30000, MerakConfigurator.defaultConf().getDefaultTaskTimeout());
        assertEquals(TimeUnit.MILLISECONDS, MerakConfigurator.conf().getDefaultTaskTimeoutUnit());
    }

    @Test
    void unsupportedExecutorTypesAreExplicit() {
        for (String type : java.util.List.of("actor_stream", "thread_pool", "unknown")) {
            MerakConfigurator config = MerakConfigurator.defaultConf();
            config.setDefaultExecutorType(type);
            assertThrows(
                    UnsupportedOperationException.class, () -> MerakEngine.createAndStart(config));
        }
    }

    @Test
    void originalResultPreservesObjectAndNamedData() {
        JobResult source = new JobResult();
        source.setObject(this);
        source.setLong("x", 123L);
        MerakJobResult result = MerakJobResult.succeed().replace(source);
        assertSame(this, result.getResultData().get());
        assertEquals(123L, result.getLong("x").get());
        Throwable failure = new Exception("failure");
        assertSame(failure, MerakJobResult.failed(failure).getException().get());
    }
}

package merak.api;

import io.vavr.control.Option;
import merak.ExtData;
import merak.MerakConfigurator;
import merak.core.base.ValueMap;
import merak.core.job.*;
import merak.core.task.TaskContext;
import merak.core.task.TaskNode;
import merak.core.task.tasknode.SerialPipelineTaskNode;
import org.junit.jupiter.api.Test;
import java.util.Map;
import static org.junit.jupiter.api.Assertions.*;

/** 检验原上下文公开 API 的数据契约，避免只恢复类名而遗漏实际输入输出。 */
class MerakTaskContextContractTest {
    private static class Context extends TaskContext {
        Context(TaskNode<?> node, JobContext job, Map<Integer, Option<ValueMap>> inputs) {
            super(node, job);
            setInputValueMap(inputs);
        }

        ValueMap outputValues() {
            return getOutput();
        }

        JobResult resultValues() {
            return getResult();
        }
    }

    private record Fixture(
            MerakTaskContext api,
            Context context,
            ValueMap input,
            JobManager manager,
            ExtData ext) {}

    private Fixture fixture() {
        ValueMap input = new ValueMap();
        input.setInteger(11);
        input.setInteger("int", 12);
        input.setBoolean("flag", true);
        input.setDouble("double", 3.5);
        input.setString("text", "hello");
        input.setObject("object", this);
        TaskNode<?> node = SerialPipelineTaskNode.create("contract");
        node.setTaskNodeIndex(9).setInEdgeIndexes(new int[] {7});
        JobManager manager = new JobManager(MerakConfigurator.defaultConf(), "context_manager");
        JobInfo info = JobInfo.builder().jobManager(manager).build();
        ExtData ext = new ExtData();
        JobContext job =
                new JobContext(info, MerakConfigurator.defaultConf(), null, null, ext, null, null);
        JobParameter param = new JobParameter();
        param.setString("request", "r1");
        job.setParam(param);
        Context context = new Context(node, job, Map.of(7, Option.of(input)));
        return new Fixture(new MerakTaskContext(context), context, input, manager, ext);
    }

    @Test
    void namedAndDefaultInputsPreserveTypesAndFallbacks() {
        Fixture f = fixture();
        MerakTaskContext api = f.api();
        assertEquals("r1", api.getJobParameter().getString("request").get());
        assertSame(f.manager(), api.getJobManager());
        assertSame(f.ext(), api.getExtData());
        assertEquals(9, api.getTaskIndex());
        assertEquals(1, api.inputCount());
        assertEquals(12, api.inputIsInteger(7, "int").get());
        assertEquals(12, api.inputIsIntegerOrDefault(7, "int", -1));
        assertEquals(11, api.inputIsIntegerOrDefault(7, -1));
        assertTrue(api.inputIsBoolean(7, "flag").get());
        assertTrue(api.inputIsBooleanOrDefault(7, "flag", false));
        f.input().setBoolean(true);
        assertTrue(api.inputIsBooleanOrDefault(7, false));
        assertEquals(3.5, api.inputIsDouble(7, "double").get());
        assertEquals(3.5, api.inputIsDoubleOrDefault(7, "double", -1));
        f.input().setDouble(5.5);
        assertEquals(5.5, api.inputIsDoubleOrDefault(7, -1));
        assertEquals("hello", api.inputIsString(7, "text").get());
        assertEquals("hello", api.inputIsStringOrDefault(7, "text", "missing"));
        f.input().setString("default");
        assertEquals("default", api.inputIsStringOrDefault(7, "missing"));
        assertSame(this, api.inputIsObject(7, "object").get());
        assertSame(this, api.inputIsObjectOrDefault(7, "object", null));
        f.input().setObject(this);
        assertSame(this, api.inputIsObjectOrDefault(7, null));
        assertEquals(-9, api.inputIsIntegerOrDefault(999, "x", -9));
        assertTrue(api.inputIsInteger(999, "x").isFailure());
        assertTrue(api.CopyInputToOutput(999).isFailure());
        assertTrue(api.outputIsInput(999).isFailure());
    }

    @Test
    void outputAndResultSlotsRemainSeparateAndCanBeCopied() {
        Fixture f = fixture();
        MerakTaskContext api = f.api();
        api.setOutputBoolean("flag", true);
        api.setOutputInteger("int", 10);
        api.setOutputString("text", "output");
        api.setOutputDouble("double", 2.5);
        api.setOutputObject("object", this);
        api.setOutputBoolean(true);
        assertTrue(f.context().outputValues().getBoolean().get());
        api.setOutputInteger(1);
        assertEquals(1, f.context().outputValues().getInteger().get());
        api.setOutputString("default");
        assertEquals("default", f.context().outputValues().getString().get());
        api.setOutputDouble(9.5);
        assertEquals(9.5, f.context().outputValues().getDouble().get());
        api.setOutputObject(this);
        assertSame(this, f.context().outputValues().getObject().get());
        assertTrue(api.getResultInteger("int").isEmpty());
        api.CopyOutputToResult();
        assertTrue(api.getResultBoolean("flag").get());
        assertEquals(10, api.getResultInteger("int").get());
        assertEquals("output", api.getResultString("text").get());
        assertEquals(2.5, api.getResultDouble("double").get());
        assertSame(this, api.getResultObject("object").get());
        assertSame(this, api.getResultObject().get());
        api.setResultBoolean(false);
        assertFalse(api.getResultBoolean().get());
        api.setResultInteger(12);
        assertEquals(12, api.getResultInteger().get());
        api.setResultString("result");
        assertEquals("result", api.getResultString().get());
        api.setResultDouble(7.5);
        assertEquals(7.5, api.getResultDouble().get());
        api.setResultObject(this);
        assertSame(this, api.getResultObject().get());
        api.setResultBoolean("b", false);
        assertFalse(api.getResultBoolean("b").get());
        api.setResultInteger("i", 2);
        assertEquals(2, api.getResultInteger("i").get());
        api.setResultString("s", "r");
        assertEquals("r", api.getResultString("s").get());
        api.setResultDouble("d", 3.5);
        assertEquals(3.5, api.getResultDouble("d").get());
        api.setResultObject("o", this);
        assertSame(this, api.getResultObject("o").get());
        assertTrue(api.CopyInputToOutput(7).isSuccess());
        assertEquals("hello", f.context().outputValues().getString("text").get());
        api.CopyInputToOutput();
        assertEquals(12, f.context().outputValues().getInteger("int").get());
        assertTrue(api.outputIsInput(7).isSuccess());
        assertSame(f.input(), f.context().outputValues());
    }

    @Test
    void resultAccessorsAreEmptyBeforeAnyContribution() {
        MerakTaskContext api = fixture().api();
        assertTrue(api.getResultBoolean().isEmpty());
        assertTrue(api.getResultBoolean("x").isEmpty());
        assertTrue(api.getResultInteger().isEmpty());
        assertTrue(api.getResultInteger("x").isEmpty());
        assertTrue(api.getResultDouble().isEmpty());
        assertTrue(api.getResultDouble("x").isEmpty());
        assertTrue(api.getResultString().isEmpty());
        assertTrue(api.getResultString("x").isEmpty());
        assertTrue(api.getResultObject().isEmpty());
        assertTrue(api.getResultObject("x").isEmpty());
    }

    @Test
    void originalJobParameterSettersRoundTripAllSupportedKinds() {
        MerakJob job = new MerakJob();
        job.setParamBoolean("b", true);
        job.setParamBoolean(false);
        assertTrue(job.getParam().getBoolean("b").get());
        assertFalse(job.getParam().getBoolean().get());
        job.setParamInteger("i", 7);
        job.setParamInteger(8);
        assertEquals(7, job.getParam().getInteger("i").get());
        assertEquals(8, job.getParam().getInteger().get());
        job.setParamString("s", "a");
        job.setParamString("b");
        assertEquals("a", job.getParam().getString("s").get());
        assertEquals("b", job.getParam().getString().get());
        job.setParamDouble("d", 3.5);
        job.setParamDouble(4.5);
        assertEquals(3.5, job.getParam().getDouble("d").get());
        assertEquals(4.5, job.getParam().getDouble().get());
        job.setParamObject("o", this);
        job.setParamObject(this);
        assertSame(this, job.getParam().getObject("o").get());
        assertSame(this, job.getParam().getObject().get());
    }

    @Test
    void directContextTypedAndNamedApisShareTheSameStorage() {
        ValueMap input = new ValueMap();
        input.setBoolean("b", true);
        input.setInteger("i", 12);
        input.setString("s", "hello");
        input.setDouble("d", 3.5);
        input.setObject("o", this);
        input.setInteger(11);
        MerakTaskContext api =
                new MerakTaskContext(
                        java.util.UUID.randomUUID(),
                        "node.9",
                        Values.of("request", "r1"),
                        Map.of("node.7", Values.from(input)),
                        () -> false);
        JobInfo info =
                JobInfo.builder()
                        .jobManager(new JobManager(MerakConfigurator.defaultConf(), "direct"))
                        .build();
        ExtData ext = new ExtData();
        api.getJobContext().setExtData(ext);
        api.getJobContext().setJobInfo(info);
        assertSame(info.getJobManager(), api.getJobManager());
        assertSame(ext, api.getExtData());
        assertEquals("r1", api.getJobParameter().getString("request").get());
        assertEquals(9, api.getTaskIndex());
        assertEquals(1, api.inputCount());
        assertTrue(api.inputIsBoolean(7, "b").get());
        assertTrue(api.inputIsBooleanOrDefault(7, "b", false));
        assertFalse(api.inputIsBooleanOrDefault(7, false));
        assertEquals(12, api.inputIsInteger(7, "i").get());
        assertEquals(12, api.inputIsIntegerOrDefault(7, "i", -1));
        assertEquals(11, api.inputIsIntegerOrDefault(7, -1));
        assertEquals("hello", api.inputIsString(7, "s").get());
        assertEquals("hello", api.inputIsStringOrDefault(7, "s", "missing"));
        assertEquals("missing", api.inputIsStringOrDefault(7, "missing"));
        assertEquals(3.5, api.inputIsDouble(7, "d").get());
        assertEquals(3.5, api.inputIsDoubleOrDefault(7, "d", -1));
        assertEquals(-1, api.inputIsDoubleOrDefault(7, -1));
        assertSame(this, api.inputIsObject(7, "o").get());
        assertSame(this, api.inputIsObjectOrDefault(7, "o", null));
        assertEquals(11, api.inputIsObjectOrDefault(7, null));
        api.setOutputBoolean("b", true);
        api.setOutputInteger("i", 10);
        api.setOutputString("s", "output");
        api.setOutputDouble("d", 2.5);
        api.setOutputObject("o", this);
        api.setOutputBoolean(true);
        assertTrue(api.output().toValueMap().getBoolean().get());
        api.setOutputInteger(1);
        assertEquals(1, api.output().toValueMap().getInteger().get());
        api.setOutputString("default");
        assertEquals("default", api.output().toValueMap().getString().get());
        api.setOutputDouble(9.5);
        assertEquals(9.5, api.output().toValueMap().getDouble().get());
        api.setOutputObject(this);
        api.CopyOutputToResult();
        assertTrue(api.getResultBoolean("b").get());
        assertEquals(10, api.getResultInteger("i").get());
        assertEquals("output", api.getResultString("s").get());
        assertEquals(2.5, api.getResultDouble("d").get());
        assertSame(this, api.getResultObject("o").get());
        assertSame(this, api.getResultObject().get());
        api.setResultBoolean(false);
        assertFalse(api.getResultBoolean().get());
        api.setResultInteger(12);
        assertEquals(12, api.getResultInteger().get());
        api.setResultString("result");
        assertEquals("result", api.getResultString().get());
        api.setResultDouble(7.5);
        assertEquals(7.5, api.getResultDouble().get());
        api.setResultObject(this);
        assertSame(this, api.getResultObject().get());
        api.setResultBoolean("b", false);
        assertFalse(api.getResultBoolean("b").get());
        api.setResultInteger("i", 2);
        assertEquals(2, api.getResultInteger("i").get());
        api.setResultString("s", "r");
        assertEquals("r", api.getResultString("s").get());
        api.setResultDouble("d", 3.5);
        assertEquals(3.5, api.getResultDouble("d").get());
        api.setResultObject("o", this);
        assertSame(this, api.getResultObject("o").get());
        assertTrue(api.CopyInputToOutput(7).isSuccess());
        api.CopyInputToOutput();
        assertTrue(api.outputIsInput(7).isSuccess());
        assertEquals(12, api.output().require("i", Integer.class));
        assertTrue(api.CopyInputToOutput(999).isFailure());
        assertTrue(api.outputIsInput(999).isFailure());
        assertTrue(api.inputIsInteger(999, "i").isFailure());
    }
}

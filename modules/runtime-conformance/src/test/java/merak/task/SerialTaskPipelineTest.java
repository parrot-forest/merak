package merak.task;

import merak.annotation.AnnotationProcesser;
import merak.core.task.Task;
import merak.ExtensionRegistry;
import merak.core.task.TaskNode;
import merak.api.MerakStrategyTask;
import merak.core.task.tasknode.SerialPipelineTaskNode;
import io.vavr.control.Try;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.opentest4j.AssertionFailedError;

import static org.junit.jupiter.api.Assertions.*;

public class SerialTaskPipelineTest {

    private ExtensionRegistry registry;

    @BeforeEach
    public void setUp() {
        registry = new ExtensionRegistry().discoverTasks("merak");
    }

    @Test
    public void addTask() {
        TaskNode<?> pipeline = SerialPipelineTaskNode.create();
        Try<Task> tryTask = registry.newTask(MerakStrategyTask.TASK_TYPE, "testjob");
        assertTrue(tryTask.isSuccess());
        MerakStrategyTask task = tryTask.get().cast();
        var rejected = pipeline.addTask(task);
        assertTrue(rejected.isFailure());
        assertInstanceOf(merak.exception.CheckException.class, rejected.getCause());
        assertEquals(
                "MerakStrategyTask(MerakStrategyTask) not name", rejected.getCause().getMessage());
        task.setStrategyName("StrategyTest");
        assertTrue(pipeline.addTask(task).isSuccess());
        assertEquals(task.getStrategyName(), "StrategyTest");
        task = registry.newTask(MerakStrategyTask.TASK_TYPE, "testjob", null).get().cast();
        task.setStrategyName("StrategyTest2");
        pipeline.addTask(task).get();
        assertEquals(task.getStrategyName(), "StrategyTest2");
        assertEquals(pipeline.taskCount(), 2);
        pipeline.setTaskNodeIndex(1983);
        assertEquals(pipeline.getTaskNodeIndex(), 1983);
        int[] in = {1, 2, 3, 4, 5};
        pipeline.setInEdgeIndexes(in);
        assertEquals(pipeline.getInEdgeIndexes(), in);
        int[] out = {1, 9, 8, 3};
        pipeline.getOutEdgeIndexes(out);
        assertEquals(pipeline.getOutEdgeIndexes(), out);
    }

    @Test
    public void setTaskPipeline() {
        TaskNode<?> pipeline = SerialPipelineTaskNode.create("pipeline");
        MerakStrategyTask task =
                registry.newTask(MerakStrategyTask.TASK_TYPE, "pipeline_job").get().cast();
        task.setStrategyName("first");
        pipeline.setTaskNode(new java.util.ArrayList<>(java.util.List.of(task)));
        assertEquals(1, pipeline.taskCount());
        assertSame(task, pipeline.getTaskPipeline().get(0));
        assertEquals("pipeline", pipeline.getTaskNodeName());
    }
}

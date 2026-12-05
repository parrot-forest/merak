package merak.task;

import merak.annotation.AnnotationProcesser;
import merak.core.task.Task;
import merak.core.task.TaskFactory;
import merak.core.task.TaskNode;
import merak.core.task.strategy.StrategyTask;
import merak.core.task.tasknode.SerialPipelineTaskNode;
import io.vavr.control.Try;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.opentest4j.AssertionFailedError;

import static org.junit.jupiter.api.Assertions.*;

public class SerialTaskPipelineTest {

    @BeforeEach
    public void setUp() {
        AnnotationProcesser.process(false);
    }

    @Test
    public void addTask() {
        TaskNode<?> pipeline = SerialPipelineTaskNode.create();
        Try<Task> tryTask = TaskFactory.newTask(StrategyTask.TASK_TYPE, "testjob");
        assertTrue(tryTask.isSuccess());
        StrategyTask task = tryTask.get().cast();
        var rejected = pipeline.addTask(task);
        assertTrue(rejected.isFailure());
        assertInstanceOf(merak.exception.CheckException.class, rejected.getCause());
        assertEquals("StrategyTask(StrategyTask) not name", rejected.getCause().getMessage());
        task.setStrategyName("StrategyTest");
        assertTrue(pipeline.addTask(task).isSuccess());
        assertEquals(task.getStrategyName(), "StrategyTest");
        task = TaskFactory.newTask(StrategyTask.TASK_TYPE, "testjob", null).get().cast();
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
        StrategyTask task =
                TaskFactory.newTask(StrategyTask.TASK_TYPE, "pipeline_job").get().cast();
        task.setStrategyName("first");
        pipeline.setTaskNode(new java.util.ArrayList<>(java.util.List.of(task)));
        assertEquals(1, pipeline.taskCount());
        assertSame(task, pipeline.getTaskPipeline().get(0));
        assertEquals("pipeline", pipeline.getTaskNodeName());
    }
}

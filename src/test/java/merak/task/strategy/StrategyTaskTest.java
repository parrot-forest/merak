package merak.task.strategy;

import merak.annotation.AnnotationProcesser;
import merak.exception.CheckNameException;
import merak.core.task.Task;
import merak.core.task.TaskFactory;
import merak.core.task.TaskId;
import merak.core.task.strategy.StrategyTask;
import io.vavr.control.Try;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

public class StrategyTaskTest {

    @BeforeEach
    public void setUp() {
        AnnotationProcesser.process(false);
        TaskId.reset();
    }

    @Test
    public void taskId() {
        StrategyTask task = TaskFactory.newTask(StrategyTask.TASK_TYPE, "testjob")
                .getOrElseGet(e -> {throw (RuntimeException)e;}).cast();
        assertTrue(Try.run(task::taskId)
                .andThen(() -> {throw new RuntimeException("not assert?");})
                .onFailure(RuntimeException.class, e -> {throw e;}).isFailure());

        task.setStrategyName("hello");
        assertEquals(task.taskId(), "hello_testjob-strategy_task-1");

        task = TaskFactory.newTask(StrategyTask.TASK_TYPE, "testjob2").get().cast();
        task.setStrategyName("world");
        assertEquals(task.taskId(), "world_testjob2-strategy_task-2");
    }

    @Test
    public void setStrategyName() {
        StrategyTask task = new StrategyTask();
        task.initBaseTask();
        try {
            task.setStrategyName("test-name");
        } catch (CheckNameException e) {
        } catch (Exception e) {
            fail();
        }
        assertInstanceOf(Task.class, task.setStrategyName("test_name"));
    }
}

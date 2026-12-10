package merak.task.strategy;

import merak.annotation.AnnotationProcesser;
import merak.exception.CheckNameException;
import merak.core.task.Task;
import merak.ExtensionRegistry;
import merak.core.task.TaskId;
import merak.api.MerakStrategyTask;
import io.vavr.control.Try;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

public class StrategyTaskTest {

    private ExtensionRegistry registry;

    @BeforeEach
    public void setUp() {
        registry = new ExtensionRegistry().discoverTasks("merak");
        TaskId.reset();
    }

    @Test
    public void taskId() {
        MerakStrategyTask task =
                registry.newTask(MerakStrategyTask.TASK_TYPE, "testjob")
                        .getOrElseGet(
                                e -> {
                                    throw (RuntimeException) e;
                                })
                        .cast();
        assertThrows(IllegalStateException.class, task::taskId);

        task.setStrategyName("hello");
        assertEquals(task.taskId(), "hello_testjob-strategy_task-1");

        task = registry.newTask(MerakStrategyTask.TASK_TYPE, "testjob2").get().cast();
        task.setStrategyName("world");
        assertEquals(task.taskId(), "world_testjob2-strategy_task-2");
    }

    @Test
    public void setStrategyName() {
        MerakStrategyTask task = new MerakStrategyTask();
        task.initBaseTask();
        assertThrows(CheckNameException.class, () -> task.setStrategyName("test-name"));
        assertInstanceOf(Task.class, task.setStrategyName("test_name"));
    }
}

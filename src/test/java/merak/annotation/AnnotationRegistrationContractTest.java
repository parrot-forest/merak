package merak.annotation;

import merak.core.task.TaskFactory;
import merak.core.task.strategy.StrategyTask;
import merak.exception.AlreadyRegisterTaskException;
import org.junit.jupiter.api.Test;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

public class AnnotationRegistrationContractTest {
    @RegisterTask
    public static class Counted extends StrategyTask {
        public static final String TASK_TYPE = "annotation_metadata_only";
        static final AtomicInteger CONSTRUCTIONS = new AtomicInteger();

        public Counted() {
            CONSTRUCTIONS.incrementAndGet();
        }
    }

    @RegisterTask
    public static class ExplicitAlias extends StrategyTask {
        public static final String TASK_TYPE = "annotation_static_alias";
        static final AtomicInteger CONSTRUCTIONS = new AtomicInteger();

        public ExplicitAlias() {
            CONSTRUCTIONS.incrementAndGet();
        }

        @Override
        public String taskType() {
            return "annotation_explicit_instance_alias";
        }
    }

    @Test
    void defaultAnnotationRegistrationDoesNotConstructTasksButKeepsCustomAliases() {
        Counted.CONSTRUCTIONS.set(0);
        ExplicitAlias.CONSTRUCTIONS.set(0);
        AnnotationProcesser.process(false);
        assertAll(
                () -> assertEquals(0, Counted.CONSTRUCTIONS.get()),
                () -> assertTrue(TaskFactory.taskIsRegister(Counted.class)),
                () -> assertEquals(1, ExplicitAlias.CONSTRUCTIONS.get()));
        assertInstanceOf(Counted.class, TaskFactory.newTask(Counted.TASK_TYPE, "counted").get());
        assertEquals(1, Counted.CONSTRUCTIONS.get());
        assertInstanceOf(
                ExplicitAlias.class,
                TaskFactory.newTask("annotation_explicit_instance_alias", "alias").get());
    }

    @Test
    void duplicateScanFailsExplicitlyInsteadOfOnlyLogging() {
        AnnotationProcesser.process(false);
        assertThrows(AlreadyRegisterTaskException.class, () -> AnnotationProcesser.process(true));
        assertTrue(TaskFactory.taskIsRegister(Counted.class));
    }
}

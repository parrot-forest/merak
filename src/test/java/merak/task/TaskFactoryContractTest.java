package merak.task;

import merak.api.MerakJob;
import merak.core.task.Task;
import merak.core.task.TaskFactory;
import merak.core.task.strategy.StrategyTask;
import merak.exception.AlreadyRegisterTaskException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.util.ArrayList;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
public class TaskFactoryContractTest {
    public static class Declared extends StrategyTask {
        public static String TASK_TYPE = "factory_contract_declared";

        public Declared() {}

        public Declared(MerakJob job) {
            super(job);
        }
    }

    public static class Alias extends Declared {
        public static final String TASK_TYPE = "factory_contract_static_alias";

        public Alias() {}

        public Alias(MerakJob job) {
            super(job);
        }

        @Override
        public String taskType() {
            return "factory_contract_instance_alias";
        }
    }

    public static class ConstructorFailure extends StrategyTask {
        public static final String TASK_TYPE = "factory_contract_constructor_failure";
        static final IllegalStateException FAILURE =
                new IllegalStateException("constructor failure");

        public ConstructorFailure() {
            throw FAILURE;
        }
    }

    public static class MissingConstructor extends StrategyTask {
        public static final String TASK_TYPE = "factory_contract_no_constructor";

        private MissingConstructor() {}
    }

    public static class InstanceField extends StrategyTask {
        public String TASK_TYPE = "factory_contract_instance_field";

        public InstanceField() {}
    }

    public static class Racing extends StrategyTask {
        public static final String TASK_TYPE = "factory_contract_atomic";
        static CyclicBarrier secondLookup;
        final ThreadLocal<Integer> lookups = ThreadLocal.withInitial(() -> 0);

        public Racing() {}

        @Override
        public String taskType() {
            int count = lookups.get() + 1;
            lookups.set(count);
            if (count == 2) {
                try {
                    secondLookup.await(5, TimeUnit.SECONDS);
                } catch (Exception failure) {
                    throw new IllegalStateException(failure);
                }
            }
            return TASK_TYPE;
        }
    }

    @Test
    void duplicateRegistrationIsAtomicAndReadsInstanceAliasOnlyOnce() throws Exception {
        TaskFactory.unregisterTask(Racing.class);
        int count = 16;
        Racing.secondLookup = new CyclicBarrier(count);
        var task = new Racing();
        var executor = Executors.newFixedThreadPool(count);
        var successes = new AtomicInteger();
        var duplicates = new AtomicInteger();
        try {
            var submissions = new ArrayList<java.util.concurrent.Future<?>>();
            for (int index = 0; index < count; index++)
                submissions.add(
                        executor.submit(
                                () -> {
                                    try {
                                        TaskFactory.registerTask(task, Racing.class, true);
                                        successes.incrementAndGet();
                                    } catch (AlreadyRegisterTaskException expected) {
                                        duplicates.incrementAndGet();
                                    }
                                }));
            for (var submission : submissions) submission.get(10, TimeUnit.SECONDS);
            assertEquals(1, successes.get());
            assertEquals(count - 1, duplicates.get());
        } finally {
            TaskFactory.unregisterTask(Racing.class);
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void defaultStrategyTypeUsesItsActualClassDeclaration() {
        assertEquals(Declared.TASK_TYPE, new Declared().taskType());
        assertEquals(Declared.TASK_TYPE, Task.taskType(Declared.class));
        String saved = Declared.TASK_TYPE;
        try {
            Declared.TASK_TYPE = "factory_contract_changed";
            assertEquals(Declared.TASK_TYPE, Task.taskType(Declared.class));
        } finally {
            Declared.TASK_TYPE = saved;
        }
    }

    @Test
    void explicitInstanceAliasAndClassDeclarationBothWorkAndClassRemovalClearsAliases() {
        TaskFactory.unregisterTask(Alias.class);
        try {
            var alias = new Alias();
            TaskFactory.registerTask(alias, Alias.class, true);
            assertTrue(TaskFactory.taskIsRegister(alias));
            assertFalse(TaskFactory.taskIsRegister(Alias.class));
            assertInstanceOf(Alias.class, TaskFactory.newTask(alias.taskType(), "alias").get());
            TaskFactory.registerTask(Alias.class, true);
            assertInstanceOf(Alias.class, TaskFactory.newTask(Alias.TASK_TYPE, "declared").get());
        } finally {
            TaskFactory.unregisterTask(Alias.class);
        }
        assertTrue(TaskFactory.newTask("factory_contract_instance_alias", "removed").isFailure());
        assertTrue(TaskFactory.newTask(Alias.TASK_TYPE, "removed").isFailure());
    }

    @Test
    void constructorFailuresKeepTheOriginalCause() {
        TaskFactory.registerTask(ConstructorFailure.class, false);
        try {
            var failure = TaskFactory.newTask(ConstructorFailure.TASK_TYPE, "failure");
            assertTrue(failure.isFailure());
            assertSame(ConstructorFailure.FAILURE, failure.getCause());
        } finally {
            TaskFactory.unregisterTask(ConstructorFailure.class);
        }
    }

    @Test
    void unconstructibleClassFailsDuringRegistration() {
        assertThrows(
                IllegalArgumentException.class,
                () -> TaskFactory.registerTask(MissingConstructor.class, false));
        assertFalse(TaskFactory.taskIsRegister(MissingConstructor.class));
    }

    @Test
    void instanceFieldRegistrationAndAtomicBatchFailureKeepTheirContracts() {
        var instance = new InstanceField();
        try {
            assertEquals(instance.TASK_TYPE, instance.taskType());
            TaskFactory.registerTask(instance, InstanceField.class, false);
            assertInstanceOf(
                    InstanceField.class,
                    TaskFactory.newTask(instance.TASK_TYPE, "instance_field").get());
            assertThrows(IllegalArgumentException.class, () -> Task.taskType(InstanceField.class));
        } finally {
            TaskFactory.unregisterTask(InstanceField.class);
        }
        var batch = new java.util.LinkedHashMap<String, Class<? extends Task>>();
        batch.put("factory_contract_unpublished", Declared.class);
        batch.put("factory_contract_bad", MissingConstructor.class);
        assertThrows(IllegalArgumentException.class, () -> TaskFactory.registerTypes(batch, false));
        assertTrue(
                TaskFactory.newTask("factory_contract_unpublished", "not_published").isFailure());
    }
}

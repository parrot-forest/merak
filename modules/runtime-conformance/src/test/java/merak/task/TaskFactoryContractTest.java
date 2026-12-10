package merak.task;

import merak.api.MerakJob;
import merak.core.task.Task;
import merak.ExtensionRegistry;
import merak.api.MerakStrategyTask;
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
    private final ExtensionRegistry registry = new ExtensionRegistry();

    public static class Declared extends MerakStrategyTask {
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

    public static class ConstructorFailure extends MerakStrategyTask {
        public static final String TASK_TYPE = "factory_contract_constructor_failure";
        static final IllegalStateException FAILURE =
                new IllegalStateException("constructor failure");

        public ConstructorFailure() {
            throw FAILURE;
        }
    }

    public static class MissingConstructor extends MerakStrategyTask {
        public static final String TASK_TYPE = "factory_contract_no_constructor";

        private MissingConstructor() {}
    }

    public static class InstanceField extends MerakStrategyTask {
        public String TASK_TYPE = "factory_contract_instance_field";

        public InstanceField() {}
    }

    public static class Racing extends MerakStrategyTask {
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
                                        registry.registerTask(task.taskType(), Racing.class);
                                        successes.incrementAndGet();
                                    } catch (IllegalArgumentException expected) {
                                        duplicates.incrementAndGet();
                                    }
                                }));
            for (var submission : submissions) submission.get(10, TimeUnit.SECONDS);
            assertEquals(1, successes.get());
            assertEquals(count - 1, duplicates.get());
        } finally {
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
    void explicitAliasesAndClassDeclarationsRemainLocalToTheirRegistry() {
        var alias = new Alias();
        registry.registerTask(alias.taskType(), Alias.class);
        assertTrue(registry.hasTask(alias.taskType()));
        assertFalse(registry.hasTask(Alias.TASK_TYPE));
        assertInstanceOf(Alias.class, registry.newTask(alias.taskType(), "alias").get());
        registry.registerTask(Alias.class);
        assertInstanceOf(Alias.class, registry.newTask(Alias.TASK_TYPE, "declared").get());
        assertTrue(registry.hasTask(Alias.TASK_TYPE));

        var independent = new ExtensionRegistry();
        assertFalse(independent.hasTask("factory_contract_instance_alias"));
        assertFalse(independent.hasTask(Alias.TASK_TYPE));
    }

    @Test
    void constructorFailuresKeepTheOriginalCause() {
        registry.registerTask(ConstructorFailure.class);
        var failure = registry.newTask(ConstructorFailure.TASK_TYPE, "failure");
        assertTrue(failure.isFailure());
        assertSame(ConstructorFailure.FAILURE, failure.getCause());
        assertTrue(registry.hasTask(ConstructorFailure.TASK_TYPE));
    }

    @Test
    void unconstructibleClassFailsDuringRegistration() {
        assertThrows(
                IllegalArgumentException.class,
                () -> registry.registerTask(MissingConstructor.class));
        assertFalse(registry.hasTask(MissingConstructor.TASK_TYPE));
    }

    @Test
    void instanceFieldRegistrationAndAtomicBatchFailureKeepTheirContracts() {
        var instance = new InstanceField();
        assertEquals(instance.TASK_TYPE, instance.taskType());
        registry.registerTask(instance.taskType(), InstanceField.class);
        assertInstanceOf(
                InstanceField.class, registry.newTask(instance.TASK_TYPE, "instance_field").get());
        assertThrows(IllegalArgumentException.class, () -> Task.taskType(InstanceField.class));
        assertFalse(new ExtensionRegistry().hasTask(instance.TASK_TYPE));

        var batch = new java.util.LinkedHashMap<String, Class<? extends Task>>();
        batch.put("factory_contract_unpublished", Declared.class);
        batch.put("factory_contract_bad", MissingConstructor.class);
        assertThrows(IllegalArgumentException.class, () -> registry.registerTasks(batch));
        assertTrue(registry.newTask("factory_contract_unpublished", "not_published").isFailure());
    }
}

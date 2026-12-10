package merak.annotation;

import merak.ExtensionRegistry;
import merak.api.MerakStrategyTask;
import merak.exception.AlreadyRegisterTaskException;
import org.junit.jupiter.api.Test;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

public class AnnotationRegistrationContractTest {
    @RegisterTask
    public static class Counted extends MerakStrategyTask {
        public static final String TASK_TYPE = "annotation_metadata_only";
        static final AtomicInteger CONSTRUCTIONS = new AtomicInteger();

        public Counted() {
            CONSTRUCTIONS.incrementAndGet();
        }
    }

    @RegisterTask
    public static class ExplicitAlias extends MerakStrategyTask {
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
        var registry = new ExtensionRegistry().discoverTasks("merak");
        assertAll(
                () -> assertEquals(0, Counted.CONSTRUCTIONS.get()),
                () -> assertTrue(registry.hasTask(Counted.TASK_TYPE)),
                () -> assertEquals(1, ExplicitAlias.CONSTRUCTIONS.get()));
        assertInstanceOf(Counted.class, registry.newTask(Counted.TASK_TYPE, "counted").get());
        assertEquals(1, Counted.CONSTRUCTIONS.get());
        assertInstanceOf(
                ExplicitAlias.class,
                registry.newTask("annotation_explicit_instance_alias", "alias").get());
    }

    @Test
    void discoveryRequiresExplicitValidPackagesBeforeConstructingAliasProbes() {
        int before = ExplicitAlias.CONSTRUCTIONS.get();
        var registry = new ExtensionRegistry();
        assertThrows(IllegalArgumentException.class, () -> registry.discoverTasks());
        assertThrows(NullPointerException.class, () -> registry.discoverTasks((String[]) null));
        assertThrows(NullPointerException.class, () -> registry.discoverTasks("merak", null));
        for (String invalid :
                new String[] {"", " ", ".merak", "merak.", "merak.*", "merak..tasks"}) {
            assertThrows(
                    IllegalArgumentException.class, () -> registry.discoverTasks("merak", invalid));
        }
        assertThrows(
                IllegalArgumentException.class, () -> registry.discoverTasks("merak", "merak"));
        assertEquals(before, ExplicitAlias.CONSTRUCTIONS.get());
        assertTrue(registry.taskTypes().isEmpty());
    }

    @Test
    void readOnlyDiscoveryAndRegistrationDoNotConstructAliasProbes() {
        int before = ExplicitAlias.CONSTRUCTIONS.get();
        var snapshot = new ExtensionRegistry().snapshot();
        assertThrows(
                UnsupportedOperationException.class,
                () -> snapshot.discoverTasks("merak.annotation"));
        assertThrows(
                UnsupportedOperationException.class,
                () -> snapshot.registerTask(ExplicitAlias.class));
        assertEquals(before, ExplicitAlias.CONSTRUCTIONS.get());
    }

    @Test
    void duplicateScanFailsExplicitlyInsteadOfOnlyLogging() {
        var registry = new ExtensionRegistry().discoverTasks("merak");
        assertThrows(IllegalArgumentException.class, () -> registry.discoverTasks("merak"));
        assertTrue(registry.hasTask(Counted.TASK_TYPE));
    }
}

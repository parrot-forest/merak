package example;

import example.discovery.ConsumerDiscoveredTask;
import merak.ExtensionRegistry;
import merak.MerakConfigurator;
import merak.MerakEngine;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/** 实际JAR消费者在自己的包中发现任务，框架默认配置不扫描宿主classpath。 */
class TaskDiscoveryConsumerTest {
    @merak.annotation.RegisterTask
    public static class OutsideRequestedPackage extends merak.api.MerakStrategyTask {
        public static final String TASK_TYPE = "outside_requested_discovery";
    }

    @Test
    void hostPackageDiscoveryIsExplicitAndFrozenIntoTheConfiguration() {
        var host = new ExtensionRegistry().discoverTasks("example.discovery");
        assertFalse(host.hasTask(OutsideRequestedPackage.TASK_TYPE));
        var both = new ExtensionRegistry().discoverTasks("example.discovery", "example");
        assertTrue(both.hasTask(ConsumerDiscoveredTask.TASK_TYPE));
        assertTrue(both.hasTask(OutsideRequestedPackage.TASK_TYPE));
        var configuration = MerakConfigurator.builder().extensions(host).build();
        try (var engine = MerakEngine.createAndStart(configuration)) {
            assertEquals(
                    ConsumerDiscoveredTask.class,
                    engine.extensions().taskTypes().get(ConsumerDiscoveredTask.TASK_TYPE));
            assertInstanceOf(
                    ConsumerDiscoveredTask.class,
                    engine.extensions().newTask(ConsumerDiscoveredTask.TASK_TYPE, "host").get());
            assertTrue(MerakConfigurator.defaultConf().extensions().taskTypes().isEmpty());
            assertThrows(
                    UnsupportedOperationException.class,
                    () -> configuration.extensions().discoverTasks("example.discovery"));
        }
    }
}

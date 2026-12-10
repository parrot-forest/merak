package merak;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class ImmutableConfigurationTest {

    @Test
    void sourceMapAndReturnedMapCannotChangeAdmissionLimits() {
        Map<String, Integer> limits = new HashMap<>();
        limits.put("model", 2);

        MerakConfigurator configuration =
                MerakConfigurator.builder().asyncCategoryLimits(limits).build();
        limits.put("model", 100);
        limits.put("tool", 100);

        assertEquals(Map.of("model", 2), configuration.asyncCategoryLimits());
        assertThrows(
                UnsupportedOperationException.class,
                () -> configuration.asyncCategoryLimits().put("model", 100));
    }

    @Test
    void reusingBuilderDoesNotChangeAlreadyBuiltConfigurations() {
        MerakConfigurator.MerakConfiguratorBuilder builder =
                MerakConfigurator.builder().workerThreads(2).maxActiveJobs(8);
        MerakConfigurator first = builder.build();
        MerakConfigurator second = builder.workerThreads(4).maxActiveJobs(16).build();
        MerakConfigurator third = first.toBuilder().queueCapacity(32).build();

        assertEquals(2, first.workerThreads());
        assertEquals(8, first.maxActiveJobs());
        assertEquals(4096, first.queueCapacity());
        assertEquals(4, second.workerThreads());
        assertEquals(16, second.maxActiveJobs());
        assertEquals(2, third.workerThreads());
        assertEquals(32, third.queueCapacity());
    }

    @Test
    void invalidLimitsAreRejectedBeforeRuntimeCreation() {
        MerakConfigurator invalid = MerakConfigurator.builder().workerThreads(0).build();
        assertThrows(IllegalArgumentException.class, () -> MerakEngine.createAndStart(invalid));
    }

    @Test
    void defaultConfigurationUsesFiniteIndependentLimits() {
        MerakConfigurator defaults = MerakConfigurator.defaultConf();
        MerakConfigurator changed = defaults.toBuilder().maxEventWaits(1).build();

        assertEquals(4096, defaults.maxEventWaits());
        assertEquals(1, changed.maxEventWaits());
        assertEquals(4096, MerakConfigurator.defaultConf().maxEventWaits());
        assertEquals(Map.of(), defaults.asyncCategoryLimits());
    }
}

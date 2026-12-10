package merak.internal;

import merak.MerakConfigurator;
import org.junit.jupiter.api.Test;
import java.util.UUID;
import java.util.concurrent.*;
import static org.junit.jupiter.api.Assertions.*;

class EventWaitResourcesTest {
    @Test
    void waitQuotaReleasesAreIdempotentAndSafeAfterRunClose() {
        try (var budget =
                new RuntimeResourceBudget(
                        merak.RuntimeTestConfiguration.builder()
                                .maxEventWaitsPerRun(1)
                                .maxEventWaits(1)
                                .build())) {
            var first = budget.run(UUID.randomUUID());
            var second = budget.run(UUID.randomUUID());
            var lease = first.acquireEventWait();
            assertThrows(RejectedExecutionException.class, second::acquireEventWait);
            assertThrows(RejectedExecutionException.class, first::acquireEventWait);
            assertEquals(1, budget.snapshot(0).activeEventWaits());
            assertEquals(2, budget.snapshot(0).eventWaitAdmissionRejections());
            first.seal();
            assertThrows(CancellationException.class, first::acquireEventWait);
            lease.run();
            lease.run();
            assertEquals(0, budget.snapshot(0).activeEventWaits());
            var late = second.acquireEventWait();
            second.close();
            late.run();
            late.run();
            first.close();
            assertEquals(0, budget.snapshot(0).activeEventWaits());
        }
    }

    @Test
    void budgetCloseRejectsNewWaitsAndRunCloseCanStillReleaseExistingQuota() {
        var budget = new RuntimeResourceBudget(merak.RuntimeTestConfiguration.builder().build());
        var run = budget.run(UUID.randomUUID());
        run.acquireEventWait();
        budget.close();
        assertThrows(RejectedExecutionException.class, run::acquireEventWait);
        run.close();
        assertEquals(0, budget.snapshot(0).activeEventWaits());
    }
}

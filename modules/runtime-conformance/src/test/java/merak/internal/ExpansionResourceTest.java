package merak.internal;

import merak.MerakConfigurator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class ExpansionResourceTest {
    @Test
    void maximumIntegerReservationCanGrowToItsLimitAndRejectOverflowWithoutWrapping() {
        try (var budget =
                        new RuntimeResourceBudget(
                                merak.RuntimeTestConfiguration.builder()
                                        .maxNodesPerRun(Integer.MAX_VALUE)
                                        .maxAdmittedNodes(Integer.MAX_VALUE)
                                        .build());
                var run = budget.run(UUID.randomUUID())) {
            run.admitNodes(Integer.MAX_VALUE - 1);
            run.admitExpansionNodes(1);
            assertEquals(Integer.MAX_VALUE, budget.snapshot(0).admittedNodes());
            assertThrows(RejectedExecutionException.class, () -> run.admitExpansionNodes(1));
            assertEquals(Integer.MAX_VALUE, budget.snapshot(0).admittedNodes());
            assertThrows(IllegalArgumentException.class, () -> run.admitExpansionNodes(-1));
            run.close();
            assertEquals(0, budget.snapshot(0).admittedNodes());
            assertEquals(1, budget.snapshot(0).nodeAdmissionRejections());
        }
    }

    @Test
    void competingRunsCannotBothGrowPastTheSameGlobalQuota() throws Exception {
        var racers = Executors.newFixedThreadPool(2);
        try {
            for (int round = 0; round < 32; round++)
                try (var budget =
                                new RuntimeResourceBudget(
                                        merak.RuntimeTestConfiguration.builder()
                                                .maxNodesPerRun(4)
                                                .maxAdmittedNodes(4)
                                                .build());
                        var a = budget.run(UUID.randomUUID());
                        var b = budget.run(UUID.randomUUID())) {
                    a.admitNodes(1);
                    b.admitNodes(1);
                    var gate = new CountDownLatch(1);
                    var accepted = new AtomicInteger();
                    var rejected = new AtomicInteger();
                    var futures = new java.util.ArrayList<Future<?>>();
                    for (var run : java.util.List.of(a, b))
                        futures.add(
                                racers.submit(
                                        () -> {
                                            try {
                                                gate.await();
                                                run.admitExpansionNodes(2);
                                                accepted.incrementAndGet();
                                            } catch (RejectedExecutionException full) {
                                                rejected.incrementAndGet();
                                            } catch (InterruptedException interrupted) {
                                                throw new AssertionError(interrupted);
                                            }
                                        }));
                    gate.countDown();
                    for (var future : futures) future.get(3, TimeUnit.SECONDS);
                    assertEquals(1, accepted.get());
                    assertEquals(1, rejected.get());
                    assertEquals(4, budget.snapshot(0).admittedNodes());
                    assertEquals(0, budget.snapshot(0).reservedNodeCells());
                    a.close();
                    b.close();
                    assertEquals(0, budget.snapshot(0).admittedNodes());
                }
        } finally {
            racers.shutdownNow();
        }
    }

    @Test
    void sealingAndExpansionAdmissionAreAtomicAndNoRegistrationCanFollowTheSeal() throws Exception {
        var racers = Executors.newFixedThreadPool(2);
        try {
            for (int round = 0; round < 32; round++)
                try (var budget =
                                new RuntimeResourceBudget(
                                        merak.RuntimeTestConfiguration.builder()
                                                .maxNodesPerRun(10)
                                                .maxAdmittedNodes(10)
                                                .build());
                        var run = budget.run(UUID.randomUUID())) {
                    run.admitNodes(1);
                    var gate = new CountDownLatch(1);
                    var accepted = new AtomicInteger();
                    var expand =
                            racers.submit(
                                    () -> {
                                        try {
                                            gate.await();
                                            run.admitExpansionNodes(2);
                                            accepted.incrementAndGet();
                                        } catch (CancellationException sealed) {
                                        } catch (InterruptedException interrupted) {
                                            throw new AssertionError(interrupted);
                                        }
                                    });
                    var seal =
                            racers.submit(
                                    () -> {
                                        try {
                                            gate.await();
                                            run.seal();
                                        } catch (InterruptedException interrupted) {
                                            throw new AssertionError(interrupted);
                                        }
                                    });
                    gate.countDown();
                    expand.get(3, TimeUnit.SECONDS);
                    seal.get(3, TimeUnit.SECONDS);
                    assertEquals(1 + 2 * accepted.get(), budget.snapshot(0).admittedNodes());
                    assertThrows(CancellationException.class, () -> run.admitExpansionNodes(0));
                    assertThrows(CancellationException.class, () -> run.admitExpansionNodes(1));
                    run.close();
                    assertEquals(0, budget.snapshot(0).admittedNodes());
                }
        } finally {
            racers.shutdownNow();
        }
    }
}

package merak.agent;

import org.junit.jupiter.api.Test;
import java.math.BigInteger;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

class AgentBudgetTest {
    private static AgentLimits limits() {
        return AgentLimits.defaults().toBuilder()
                .maxTurns(4)
                .maxTokens(100)
                .modelTokenReservation(25)
                .maxEstimatedCostMicros(100)
                .modelCostReservationMicros(10)
                .maxToolCalls(8)
                .maxCallsPerTurn(4)
                .maxInFlightRequests(2)
                .build();
    }

    private static ModelResponse.Usage usage(long tokens, long cost) {
        return new ModelResponse.Usage(tokens, 0, cost);
    }

    @Test
    void spentUsageAndCallsRemainAfterSettlementAndDuplicateCallbacks() {
        var budget = new AgentBudget(limits());
        var lease = budget.reserveModel();
        assertTrue(lease.settle(usage(20, 7)));
        assertFalse(lease.settle(usage(25, 10)));
        assertEquals(BigInteger.valueOf(20), budget.snapshot().spentTokens());
        assertEquals(BigInteger.valueOf(7), budget.snapshot().spentEstimatedCostMicros());
        assertEquals(BigInteger.ZERO, budget.snapshot().reservedTokens());
        assertEquals(0, budget.snapshot().inFlightRequests());
        for (int i = 0; i < 3; i++) budget.reserveModel().settle(usage(0, 0));
        assertThrows(AgentBudgetExceededException.class, budget::reserveModel);
        assertEquals(4, budget.snapshot().modelCalls());
    }

    @Test
    void cancellationAcknowledgementReleasesOnlyConcurrencyUntilLateActualUsage() {
        var budget = new AgentBudget(limits());
        var first = budget.reserveModel();
        first.uncertainStart();
        assertEquals(1, budget.snapshot().uncertainRequests());
        assertTrue(first.confirmStopped());
        assertFalse(first.confirmStopped());
        assertEquals(0, budget.snapshot().inFlightRequests());
        assertEquals(BigInteger.valueOf(25), budget.snapshot().reservedTokens());
        var second = budget.reserveModel();
        budget.close();
        assertEquals(2, budget.snapshot().uncertainRequests());
        assertEquals(BigInteger.valueOf(50), budget.snapshot().reservedTokens());
        assertThrows(AgentBudgetExceededException.class, budget::reserveModel);
        assertTrue(first.settle(usage(17, 6)));
        assertTrue(second.settle(usage(9, 2)));
        assertEquals(BigInteger.valueOf(26), budget.snapshot().spentTokens());
        assertEquals(0, budget.snapshot().uncertainRequests());
        assertEquals(0, budget.snapshot().inFlightRequests());
        assertTrue(budget.snapshot().sealed());
    }

    @Test
    void closeReleasesUnstartedToolsButDoesNotRefundCallsOrActiveCost() {
        var budget = new AgentBudget(limits());
        var descriptor = AgentContractTest.tool("lookup", 10, 1);
        var leases = budget.reserveTools(List.of(descriptor, descriptor));
        leases.get(0).startTool();
        budget.close();
        assertEquals(2, budget.snapshot().toolCalls());
        assertEquals(BigInteger.TEN, budget.snapshot().reservedEstimatedCostMicros());
        assertEquals(1, budget.snapshot().inFlightRequests());
        assertEquals(1, budget.snapshot().uncertainRequests());
        assertFalse(leases.get(1).cancelUnstarted());
        assertThrows(AgentBudgetExceededException.class, leases.get(1)::startTool);
        assertTrue(leases.get(0).confirmStopped());
        assertEquals(BigInteger.TEN, budget.snapshot().reservedEstimatedCostMicros());
        assertTrue(leases.get(0).settleTool());
        assertEquals(BigInteger.TEN, budget.snapshot().spentEstimatedCostMicros());
    }

    @Test
    void rejectedToolBatchIsAtomicAcrossCostCountAndNullDescriptors() {
        var budget = new AgentBudget(limits());
        var costly = AgentContractTest.tool("lookup", 60, 2);
        var before = budget.snapshot();
        assertThrows(
                AgentBudgetExceededException.class,
                () -> budget.reserveTools(List.of(costly, costly)));
        assertEquals(before, budget.snapshot());
        assertThrows(
                AgentBudgetExceededException.class,
                () -> budget.reserveTools(Collections.nCopies(5, costly)));
        assertEquals(before, budget.snapshot());
        assertThrows(
                NullPointerException.class, () -> budget.reserveTools(Arrays.asList(costly, null)));
        assertEquals(before, budget.snapshot());
        budget.reserveTools(List.of(costly));
        assertEquals(BigInteger.valueOf(60), budget.snapshot().reservedEstimatedCostMicros());
    }

    @Test
    void modelAndToolReservationsShareOneEstimatedCostBudget() {
        var budget = new AgentBudget(limits());
        budget.reserveTools(List.of(AgentContractTest.tool("lookup", 95, 1)));
        assertThrows(AgentBudgetExceededException.class, budget::reserveModel);
        assertEquals(0, budget.snapshot().modelCalls());
    }

    @Test
    void toolConcurrencyIsPerExactVersionAndTotalConcurrencyIsSharedWithModels() {
        var budget = new AgentBudget(limits());
        var descriptor = AgentContractTest.tool("lookup", 1, 1);
        var tools =
                budget.reserveTools(
                        List.of(descriptor, descriptor, AgentContractTest.tool("other", 1, 1)));
        tools.get(0).startTool();
        assertThrows(AgentBudgetExceededException.class, tools.get(1)::startTool);
        var model = budget.reserveModel();
        assertThrows(AgentBudgetExceededException.class, tools.get(2)::startTool);
        assertTrue(model.settle(usage(0, 0)));
        tools.get(2).startTool();
        assertEquals(2, budget.snapshot().inFlightRequests());
        tools.get(0).settleTool();
        tools.get(1).startTool();
        tools.get(1).settleTool();
        tools.get(2).settleTool();
        assertEquals(0, budget.snapshot().inFlightRequests());
    }

    @Test
    void toolCannotSettleBeforeStartAndCannotRestartAfterAcknowledgement() {
        var budget = new AgentBudget(limits());
        var lease = budget.reserveTools(List.of(AgentContractTest.tool("lookup", 1, 1))).get(0);
        assertThrows(IllegalStateException.class, lease::settleTool);
        assertFalse(lease.confirmStopped());
        lease.startTool();
        assertTrue(lease.confirmStopped());
        assertThrows(AgentBudgetExceededException.class, lease::startTool);
        lease.settleTool();
        assertFalse(lease.settleTool());
        assertEquals(0, budget.snapshot().inFlightRequests());
    }

    @Test
    void supplierOverreportingKeepsActualUsageWithoutLongOverflowAndSealsBudget() {
        var budget = new AgentBudget(limits());
        var lease = budget.reserveModel();
        var active = budget.reserveModel();
        var planned = budget.reserveTools(List.of(AgentContractTest.tool("lookup", 1, 1))).get(0);
        assertThrows(
                AgentBudgetExceededException.class,
                () ->
                        lease.settle(
                                new ModelResponse.Usage(
                                        Long.MAX_VALUE, Long.MAX_VALUE, Long.MAX_VALUE)));
        assertEquals(
                BigInteger.valueOf(Long.MAX_VALUE).multiply(BigInteger.TWO),
                budget.snapshot().spentTokens());
        assertEquals(
                BigInteger.valueOf(Long.MAX_VALUE), budget.snapshot().spentEstimatedCostMicros());
        assertEquals(BigInteger.valueOf(25), budget.snapshot().reservedTokens());
        assertEquals(BigInteger.TEN, budget.snapshot().reservedEstimatedCostMicros());
        assertEquals(1, budget.snapshot().uncertainRequests());
        assertTrue(budget.snapshot().sealed());
        assertFalse(planned.cancelUnstarted());
        assertFalse(lease.settle(usage(0, 0)));
        assertThrows(AgentBudgetExceededException.class, () -> active.settle(usage(0, 0)));
        assertEquals(BigInteger.ZERO, budget.snapshot().reservedTokens());
        assertThrows(AgentBudgetExceededException.class, budget::reserveModel);
    }

    @Test
    void simultaneousReservationsCannotEachTakeFullBudget() throws Exception {
        var budget =
                new AgentBudget(
                        limits().toBuilder().maxToolCalls(100).maxCallsPerTurn(100).build());
        var pool = Executors.newFixedThreadPool(8);
        var barrier = new CountDownLatch(1);
        var accepted = new AtomicInteger();
        var rejected = new AtomicInteger();
        try {
            var tasks = new ArrayList<Future<?>>();
            for (int i = 0; i < 32; i++)
                tasks.add(
                        pool.submit(
                                () -> {
                                    barrier.await();
                                    try {
                                        budget.reserveTools(
                                                List.of(AgentContractTest.tool("lookup", 20, 1)));
                                        accepted.incrementAndGet();
                                    } catch (AgentBudgetExceededException expected) {
                                        rejected.incrementAndGet();
                                    }
                                    return null;
                                }));
            barrier.countDown();
            for (var task : tasks) task.get(10, TimeUnit.SECONDS);
            assertEquals(5, accepted.get());
            assertEquals(27, rejected.get());
            assertEquals(5, budget.snapshot().toolCalls());
            assertEquals(BigInteger.valueOf(100), budget.snapshot().reservedEstimatedCostMicros());
        } finally {
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
        }
    }

    @Test
    void concurrentCancellationSettlementAndCloseNeverDoubleRelease() throws Exception {
        var pool = Executors.newFixedThreadPool(3);
        try {
            for (int i = 0; i < 100; i++) {
                var budget = new AgentBudget(limits());
                var lease = budget.reserveModel();
                var barrier = new CountDownLatch(1);
                var cancelled =
                        pool.submit(
                                () -> {
                                    barrier.await();
                                    return lease.confirmStopped();
                                });
                var settled =
                        pool.submit(
                                () -> {
                                    barrier.await();
                                    return lease.settle(usage(10, 2));
                                });
                var closed =
                        pool.submit(
                                () -> {
                                    barrier.await();
                                    budget.close();
                                    return null;
                                });
                barrier.countDown();
                cancelled.get(10, TimeUnit.SECONDS);
                assertTrue(settled.get(10, TimeUnit.SECONDS));
                closed.get(10, TimeUnit.SECONDS);
                var result = budget.snapshot();
                assertEquals(0, result.inFlightRequests());
                assertEquals(0, result.uncertainRequests());
                assertEquals(BigInteger.TEN, result.spentTokens());
                assertEquals(BigInteger.ZERO, result.reservedTokens());
            }
        } finally {
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
        }
    }
}

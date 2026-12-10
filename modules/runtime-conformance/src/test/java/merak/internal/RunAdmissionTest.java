package merak.internal;

import merak.MerakConfigurator;
import merak.MerakEngine;
import merak.api.MerakJob;
import merak.api.MerakJobResult;
import merak.api.Values;
import merak.graph.ActorAgentGraph;
import merak.graph.GraphRegistry;
import merak.runtime.BackendId;
import merak.runtime.RuntimeConfiguration;
import merak.runtime.akka.AkkaBackend;
import merak.runtime.spi.CellHandler;
import merak.store.DurabilityOptions;
import merak.store.RunStore;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@Timeout(20)
class RunAdmissionTest {
    private enum Marker implements ExecutionProtocol.JobCommand {
        BLOCK,
        ORDINARY
    }

    private RuntimeConfiguration configuration(int mailbox, int cells) {
        return new RuntimeConfiguration(
                BackendId.AKKA, Set.of(BackendId.AKKA), 2, mailbox, cells, 1);
    }

    @Test
    void preReservedCancelAndSuspendSurviveAFullRunMailboxAndAreSingleUse() throws Exception {
        var admission = new AtomicReference<RunAdmission>();
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var cleanup = new AtomicInteger();
        var factories = new AtomicInteger();
        var messages = new LinkedBlockingQueue<ExecutionProtocol.JobCommand>();
        var system =
                new AkkaBackend()
                        .<ExecutionProtocol.Command>start(
                                context ->
                                        new CellHandler<>() {
                                            @Override
                                            public void onMessage(
                                                    ExecutionProtocol.Command message) {
                                                if (message
                                                        instanceof
                                                        ExecutionProtocol.Shutdown start) {
                                                    admission
                                                            .get()
                                                            .start(
                                                                    child -> {
                                                                        factories.incrementAndGet();
                                                                        assertSame(
                                                                                admission
                                                                                        .get()
                                                                                        .reference(),
                                                                                child.self());
                                                                        return new CellHandler<>() {
                                                                            @Override
                                                                            public void onMessage(
                                                                                    ExecutionProtocol
                                                                                                    .JobCommand
                                                                                            command)
                                                                                    throws
                                                                                            Exception {
                                                                                if (command
                                                                                        == Marker
                                                                                                .BLOCK) {
                                                                                    entered
                                                                                            .countDown();
                                                                                    assertTrue(
                                                                                            release
                                                                                                    .await(
                                                                                                            5,
                                                                                                            TimeUnit
                                                                                                                    .SECONDS));
                                                                                }
                                                                                messages.add(
                                                                                        command);
                                                                            }

                                                                            @Override
                                                                            public void onStop() {
                                                                                cleanup
                                                                                        .incrementAndGet();
                                                                            }
                                                                        };
                                                                    },
                                                                    "run");
                                                    start.acknowledgement().complete(null);
                                                }
                                            }

                                            @Override
                                            public void onStop() {}
                                        },
                                "run-admission-" + UUID.randomUUID(),
                                configuration(7, 2),
                                new merak.runtime.control.ControlCapacity(2));
        RunAdmission accepted = null;
        try {
            accepted = new RunAdmission(merak.runtime.BackendId.AKKA, system, UUID.randomUUID());
            admission.set(accepted);
            accepted.reference().tell(Marker.BLOCK);
            accepted.reference().tell(Marker.ORDINARY);
            assertEquals(0, factories.get());
            var started = new CompletableFuture<Void>();
            system.tell(new ExecutionProtocol.Shutdown(started));
            started.get(5, TimeUnit.SECONDS);
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            assertThrows(RejectedExecutionException.class, accepted.reference()::reserve);
            assertTrue(accepted.cancel());
            assertFalse(accepted.cancel());
            accepted.suspend();
            accepted.suspend();
            release.countDown();
            assertEquals(Marker.BLOCK, messages.poll(5, TimeUnit.SECONDS));
            assertEquals(Marker.ORDINARY, messages.poll(5, TimeUnit.SECONDS));
            assertEquals(ExecutionProtocol.CancelJob.INSTANCE, messages.poll(5, TimeUnit.SECONDS));
            assertEquals(ExecutionProtocol.SuspendJob.INSTANCE, messages.poll(5, TimeUnit.SECONDS));
            assertTrue(messages.isEmpty());
        } finally {
            release.countDown();
            if (accepted != null) accepted.close();
            system.terminate();
            system.termination().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
        assertEquals(1, factories.get());
        assertEquals(1, cleanup.get());
    }

    @Test
    void finalResultIsAlreadyAdmittedWhenTheRootOrdinaryMailboxIsFull() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var blocking = new CompletableFuture<Void>();
        var received = new CompletableFuture<MerakJobResult>();
        var system =
                new AkkaBackend()
                        .<ExecutionProtocol.Command>start(
                                context ->
                                        new CellHandler<>() {
                                            @Override
                                            public void onMessage(ExecutionProtocol.Command message)
                                                    throws Exception {
                                                if (message
                                                        instanceof
                                                        ExecutionProtocol.Shutdown signal) {
                                                    if (signal.acknowledgement() == blocking) {
                                                        entered.countDown();
                                                        assertTrue(
                                                                release.await(5, TimeUnit.SECONDS));
                                                    }
                                                    signal.acknowledgement().complete(null);
                                                } else if (message
                                                        instanceof
                                                        ExecutionProtocol.Finished finished) {
                                                    received.complete(finished.result());
                                                }
                                            }

                                            @Override
                                            public void onStop() {}
                                        },
                                "root-admission-" + UUID.randomUUID(),
                                configuration(6, 2),
                                new merak.runtime.control.ControlCapacity(2));
        RunAdmission admission = null;
        try {
            UUID id = UUID.randomUUID();
            admission = new RunAdmission(merak.runtime.BackendId.AKKA, system, id);
            system.tell(new ExecutionProtocol.Shutdown(blocking));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            system.tell(new ExecutionProtocol.Shutdown(new CompletableFuture<>()));
            assertThrows(RejectedExecutionException.class, system::reserve);
            var result =
                    MerakJobResult.completed(
                            id,
                            "admitted",
                            MerakJobResult.Status.SUCCEEDED,
                            Map.of(),
                            Values.empty(),
                            null,
                            Duration.ZERO,
                            Duration.ZERO);
            assertTrue(admission.completion().publish(new ExecutionProtocol.Finished(id, result)));
            release.countDown();
            assertSame(result, received.get(5, TimeUnit.SECONDS));
        } finally {
            release.countDown();
            if (admission != null) admission.close();
            system.terminate();
            system.termination().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void rejectedHostAdmissionNeverCallsBusinessFactoriesOrDurableLoadCreateAndClaim()
            throws Exception {
        var factories = new AtomicInteger();
        var bodies = new AtomicInteger();
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "node",
                                List.of(),
                                () -> {
                                    factories.incrementAndGet();
                                    return context -> bodies.incrementAndGet();
                                })
                        .build();
        var job = MerakJob.of("rejected-admission", graph);
        for (var control : List.of(configuration(4, 8), configuration(16, 1))) {
            RunStore store = mock(RunStore.class);
            var settings =
                    MerakConfigurator.builder()
                            .runtime(control)
                            .durability(DurabilityOptions.using(store, new GraphRegistry()))
                            .build();
            try (var engine = MerakEngine.createAndStart(settings)) {
                for (int iteration = 0; iteration < 20; iteration++) {
                    assertThrows(RejectedExecutionException.class, () -> engine.submit(job));
                    assertThrows(RejectedExecutionException.class, () -> engine.submitDurable(job));
                    assertThrows(
                            RejectedExecutionException.class,
                            () -> engine.resume(UUID.randomUUID()));
                    assertEquals(0, engine.activeJobCount());
                    assertEquals(0, engine.resourceStatistics().admittedNodes());
                    assertEquals(0, engine.resourceStatistics().reservedRunCells());
                }
            }
            verify(store, times(1)).initialize();
            verify(store, never()).load(any());
            verify(store, never()).create(any());
            verify(store, never()).claim(any(), anyLong(), anyLong());
        }
        assertEquals(0, factories.get());
        assertEquals(0, bodies.get());
    }
}

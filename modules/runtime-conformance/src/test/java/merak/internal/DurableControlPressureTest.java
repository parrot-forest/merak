package merak.internal;

import merak.MerakConfigurator;
import merak.api.AsyncTask;
import merak.api.AsyncTaskContext;
import merak.api.DurabilityException;
import merak.api.MerakJob;
import merak.api.MerakJobResult;
import merak.api.NodeState;
import merak.api.TaskOutcome;
import merak.api.TaskStateException;
import merak.api.Values;
import merak.graph.ActorAgentGraph;
import merak.graph.ConfigurationSchema;
import merak.graph.GraphRegistry;
import merak.graph.ResumableTaskFactory;
import merak.graph.TaskDescriptor;
import merak.graph.TaskReference;
import merak.graph.TaskRegistry;
import merak.runtime.BackendId;
import merak.runtime.RuntimeConfiguration;
import merak.runtime.akka.AkkaBackend;
import merak.runtime.control.ControlCells;
import merak.runtime.spi.CellHandler;
import merak.runtime.spi.CellNotification;
import merak.runtime.spi.CellRef;
import merak.store.DurabilityOptions;
import merak.store.JdbcRunStore;
import merak.store.RunStore;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

@Timeout(30)
class DurableControlPressureTest {
    @ParameterizedTest
    @ValueSource(strings = {"commit", "cancel", "suspend", "timeout"})
    void bufferedMessageKeepsCreditAndAcceptedStorageControlSettlesWhileFull(String mode)
            throws Exception {
        var context = new CompletableFuture<AsyncTaskContext>();
        var sdk = new CompletableFuture<TaskOutcome>();
        var blocked = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var blockNext = new AtomicBoolean();
        var address = new AtomicReference<CellRef<ExecutionProtocol.JobCommand>>();
        var reference = new TaskReference("pressure.sdk", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        reference,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.READ_ONLY,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                (ResumableTaskFactory)
                                        ignored ->
                                                (AsyncTask)
                                                        invocation -> {
                                                            context.complete(invocation);
                                                            return sdk;
                                                        });
        var graph =
                ActorAgentGraph.builder()
                        .node("sdk", List.of(), tasks.bind(reference, Values.empty()))
                        .build();
        var graphs = new GraphRegistry();
        var published = graphs.publish("pressure", "1", "handlers.1", graph, null);
        var source = new JdbcDataSource();
        source.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        try (var database = new JdbcRunStore(source)) {
            var store = mock(RunStore.class, delegatesTo(database));
            doAnswer(
                            invocation -> {
                                if (blockNext.compareAndSet(true, false)) {
                                    blocked.countDown();
                                    assertTrue(release.await(5, TimeUnit.SECONDS));
                                }
                                return database.commit(invocation.getArgument(0));
                            })
                    .when(store)
                    .commit(any());
            var configuration =
                    MerakConfigurator.builder()
                            .runtime(
                                    new RuntimeConfiguration(
                                            BackendId.AKKA, Set.of(BackendId.AKKA), 2, 64, 16, 4))
                            .workerThreads(2)
                            .durability(
                                    new DurabilityOptions(
                                            store, graphs, 2, 16, 16, 128, Duration.ofSeconds(2)))
                            .build();
            var fillers = new ArrayList<CellNotification<ExecutionProtocol.JobCommand>>();
            try (var runtime =
                    new RuntimeManager(
                            configuration,
                            (backend, workers, factory, name, controlCapacity) ->
                                    new AkkaBackend()
                                            .<ExecutionProtocol.Command>start(
                                                    owner -> {
                                                        var delegate = factory.create(owner);
                                                        return new CellHandler<>() {
                                                            @Override
                                                            public void onMessage(
                                                                    ExecutionProtocol.Command
                                                                            message)
                                                                    throws Exception {
                                                                if (message
                                                                        instanceof
                                                                        ExecutionProtocol.AdmitRun
                                                                                        admitted)
                                                                    address.set(
                                                                            admitted.admission()
                                                                                    .reference());
                                                                delegate.onMessage(message);
                                                            }

                                                            @Override
                                                            public void onStop() throws Exception {
                                                                delegate.onStop();
                                                            }
                                                        };
                                                    },
                                                    name,
                                                    configuration.runtime(),
                                                    controlCapacity))) {
                var handle =
                        runtime.submitDurable(
                                        MerakJob.of("pressure", published.graph()),
                                        merak.api.RunOptions.defaults())
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS);
                var task = context.get(5, TimeUnit.SECONDS);
                assertTimeoutPreemptively(
                        Duration.ofSeconds(5),
                        () -> {
                            while (handle.nodeSnapshots().get("sdk").state()
                                    != NodeState.ASYNC_WAIT) Thread.sleep(1);
                        });
                blockNext.set(true);
                var state =
                        task.state()
                                .compareAndSet("pressure.intent", 0, Values.of("value", 1))
                                .toCompletableFuture();
                assertTrue(blocked.await(5, TimeUnit.SECONDS));
                var cell = (ControlCells.Cell<?>) address.get();
                var checkpoint = new CompletableFuture<Values>();
                assertTimeoutPreemptively(
                        Duration.ofSeconds(1),
                        () -> {
                            while (cell.snapshot().queued() != 0
                                    || cell.snapshot().processing() != 0) Thread.sleep(1);
                        });
                int before = cell.snapshot().occupied();
                address.get().tell(new ExecutionProtocol.CaptureCheckpoint(checkpoint));
                assertTimeoutPreemptively(
                        Duration.ofSeconds(1),
                        () -> {
                            while (cell.snapshot().queued() != 0
                                    || cell.snapshot().processing() != 0) Thread.sleep(1);
                        });
                assertEquals(
                        before + 1,
                        cell.snapshot().occupied(),
                        "Buffered checkpoint must keep its original control credit");
                assertFalse(checkpoint.isDone());
                while (true) {
                    try {
                        fillers.add(address.get().reserve());
                    } catch (RejectedExecutionException full) {
                        break;
                    }
                }
                assertEquals(64, cell.snapshot().occupied());
                CompletableFuture<Void> suspended = null;
                if (mode.equals("cancel")) assertTrue(handle.cancel());
                if (mode.equals("suspend"))
                    suspended = runtime.suspend(handle.id()).toCompletableFuture();
                if (mode.equals("timeout")) {
                    var failure =
                            assertThrows(
                                    ExecutionException.class,
                                    () ->
                                            handle.completion()
                                                    .toCompletableFuture()
                                                    .get(5, TimeUnit.SECONDS));
                    assertInstanceOf(DurabilityException.class, failure.getCause());
                    assertEquals(
                            1,
                            runtime.asyncOperationStatistics().inFlight(),
                            "Storage failure cannot prove that the SDK has exited");
                    release.countDown();
                } else {
                    release.countDown();
                    if (mode.equals("commit")) assertTrue(state.get(5, TimeUnit.SECONDS).applied());
                    else {
                        var rejected =
                                assertThrows(
                                        ExecutionException.class,
                                        () -> state.get(5, TimeUnit.SECONDS));
                        assertEquals(
                                TaskStateException.Reason.CLOSED,
                                assertInstanceOf(TaskStateException.class, rejected.getCause())
                                        .reason());
                    }
                    if (suspended != null) suspended.get(5, TimeUnit.SECONDS);
                    if (mode.equals("cancel"))
                        assertEquals(
                                MerakJobResult.Status.CANCELLED,
                                handle.completion()
                                        .toCompletableFuture()
                                        .get(5, TimeUnit.SECONDS)
                                        .status());
                    if (mode.equals("commit")) checkpoint.get(5, TimeUnit.SECONDS);
                }
                assertTimeoutPreemptively(
                        Duration.ofSeconds(5),
                        () -> {
                            while (!checkpoint.isDone() || !state.isDone()) Thread.sleep(1);
                        });
                fillers.forEach(CellNotification::close);
                fillers.clear();
                if (mode.equals("commit")) {
                    assertTrue(handle.cancel());
                    assertEquals(
                            MerakJobResult.Status.CANCELLED,
                            handle.completion()
                                    .toCompletableFuture()
                                    .get(5, TimeUnit.SECONDS)
                                    .status());
                }
                assertTrue(task.control().acknowledgeCancellation());
                assertEquals(0, runtime.asyncOperationStatistics().inFlight());
            } finally {
                release.countDown();
                fillers.forEach(CellNotification::close);
                sdk.complete(TaskOutcome.empty());
            }
        }
    }
}

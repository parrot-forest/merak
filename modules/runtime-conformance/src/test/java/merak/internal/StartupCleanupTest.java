package merak.internal;

import merak.runtime.spi.CellSystem;
import merak.runtime.akka.AkkaBackend;
import merak.MerakConfigurator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

@Timeout(15)
class StartupCleanupTest {
    @Test
    void actorCreationFailureClosesAlreadyStartedWorkers() throws Exception {
        var workers = new AtomicReference<ThreadPoolExecutor>();
        var failure = new IllegalStateException("injected startup failure");
        assertSame(
                failure,
                assertThrows(
                        IllegalStateException.class,
                        () ->
                                new RuntimeManager(
                                        MerakConfigurator.builder()
                                                .workerThreads(2)
                                                .queueCapacity(4)
                                                .maxActiveJobs(2)
                                                .build(),
                                        (backend, pool, guardian, name, controlCapacity) -> {
                                            workers.set(pool);
                                            assertEquals(2, pool.prestartAllCoreThreads());
                                            throw failure;
                                        })));
        assertTrue(workers.get().isShutdown());
        assertTrue(workers.get().awaitTermination(5, TimeUnit.SECONDS));
    }

    @Test
    void failureAfterActorCreationTerminatesTheSystemAndKeepsCleanupFailuresSuppressed()
            throws Exception {
        var workers = new AtomicReference<ThreadPoolExecutor>();
        @SuppressWarnings("unchecked")
        CellSystem<ExecutionProtocol.Command> system = mock(CellSystem.class);
        var failure = new IllegalStateException("cannot observe termination");
        var cleanup = new IllegalStateException("terminate failure");
        when(system.reserve()).thenReturn(mock(merak.runtime.spi.CellNotification.class));
        when(system.termination()).thenThrow(failure);
        doThrow(cleanup).when(system).terminate();
        assertSame(
                failure,
                assertThrows(
                        IllegalStateException.class,
                        () ->
                                new RuntimeManager(
                                        MerakConfigurator.builder()
                                                .workerThreads(1)
                                                .queueCapacity(4)
                                                .maxActiveJobs(2)
                                                .build(),
                                        (backend, pool, guardian, name, controlCapacity) -> {
                                            workers.set(pool);
                                            pool.prestartAllCoreThreads();
                                            return system;
                                        })));
        verify(system).terminate();
        assertArrayEquals(new Throwable[] {cleanup}, failure.getSuppressed());
        assertTrue(workers.get().isShutdown());
        assertTrue(workers.get().awaitTermination(5, TimeUnit.SECONDS));
    }
}

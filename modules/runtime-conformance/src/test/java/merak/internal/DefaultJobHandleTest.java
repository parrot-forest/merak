package merak.internal;

import merak.api.*;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.*;

class DefaultJobHandleTest {
    private DefaultJobHandle handle(CompletableFuture<MerakJobResult> completion) {
        UUID id = UUID.randomUUID();
        return DefaultJobHandle.builder()
                .id(id)
                .executionDescriptor(
                        merak.runtime.ExecutionDescriptor.selected(
                                merak.runtime.BackendId.AKKA,
                                "platform",
                                merak.MerakConfigurator.defaultConf().executionProfileCatalog(),
                                merak.runtime.ExecutionDescriptor.SelectionReason.ENGINE_DEFAULT))
                .future(completion)
                .cancel(() -> false)
                .identitySnapshot(Optional::empty)
                .snapshot(Optional::empty)
                .nodeSnapshots(Map::of)
                .completionViews(completion::minimalCompletionStage)
                .events(() -> EventSnapshot.empty(id))
                .observe(
                        observer -> {
                            throw new AssertionError("Observation is outside this fixture");
                        })
                .plan(Optional::empty)
                .graphReference(Optional::empty)
                .cleanupDiagnostics(CleanupSnapshot::empty)
                .fanOutSnapshots(Map::of)
                .loopSnapshots(Map::of)
                .waitSnapshots(Map::of)
                .signal(
                        event ->
                                CompletableFuture.completedStage(
                                        new EventReceipt(
                                                event.eventId(), EventReceipt.Status.TERMINAL)))
                .taskDiagnostics(Map::of)
                .taskStateSnapshots(Map::of)
                .topologySnapshots(Map::of)
                .graphEvolutionUsage(Optional::empty)
                .graphEvolutions(
                        query ->
                                new GraphEvolutionPage(
                                        java.util.List.of(), query.cursor(), 0, false))
                .build();
    }

    @Test
    void exceptionalCompletionRetainsTheOriginalFailure() {
        CompletableFuture<MerakJobResult> completion = new CompletableFuture<>();
        JobHandle handle = handle(completion);
        IllegalArgumentException failure = new IllegalArgumentException("failed completion");
        completion.completeExceptionally(failure);
        assertSame(failure, assertThrows(IllegalStateException.class, handle::await).getCause());
    }

    @Test
    void publicCompletionViewCannotCompleteTheInternalResult() {
        CompletableFuture<MerakJobResult> completion = new CompletableFuture<>();
        JobHandle handle = handle(completion);
        handle.completion().toCompletableFuture().cancel(true);
        assertFalse(completion.isDone());
    }
}

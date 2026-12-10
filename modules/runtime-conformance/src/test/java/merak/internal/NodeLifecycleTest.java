package merak.internal;

import merak.api.*;
import org.junit.jupiter.api.Test;
import java.util.Optional;
import java.util.UUID;
import static org.junit.jupiter.api.Assertions.*;

class NodeLifecycleTest {
    private static NodeSnapshot pending() {
        return new NodeSnapshot(
                NodeIdentity.root(UUID.randomUUID(), "node"),
                NodeState.PENDING,
                0,
                Optional.empty());
    }

    private static AttemptIdentity attempt(NodeSnapshot node, long number) {
        return new AttemptIdentity(node.identity(), number, UUID.randomUUID(), 0, number);
    }

    @Test
    void failureRetryAndNewAttemptNeverRewriteEarlierSnapshots() {
        var pending = pending();
        var ready = NodeLifecycle.ready(pending);
        var first = attempt(ready, 1);
        var running = NodeLifecycle.start(ready, first);
        var retry = NodeLifecycle.retry(running);
        assertEquals(NodeState.RETRY_WAIT, retry.state());
        assertEquals(AttemptState.FAILED, retry.latestAttempt().orElseThrow().state());
        var nextReady = NodeLifecycle.ready(retry);
        var second = attempt(nextReady, 2);
        var nextRunning = NodeLifecycle.start(nextReady, second);
        assertNotEquals(first.id(), second.id());
        assertEquals(2, nextRunning.attemptsStarted());
        var success = NodeLifecycle.finish(nextRunning, NodeState.SUCCEEDED);
        assertEquals(AttemptState.SUCCEEDED, success.latestAttempt().orElseThrow().state());
        assertEquals(NodeState.PENDING, pending.state());
        assertEquals(NodeState.RUNNING, running.state());
        assertEquals(AttemptState.RUNNING, running.latestAttempt().orElseThrow().state());
        assertEquals(first, retry.latestAttempt().orElseThrow().identity());
        assertEquals(AttemptState.FAILED, retry.latestAttempt().orElseThrow().state());
        assertThrows(
                IllegalStateException.class,
                () -> NodeLifecycle.start(success, attempt(success, 3)));
        assertThrows(IllegalStateException.class, () -> NodeLifecycle.ready(success));
    }

    @Test
    void asynchronousAndEventWaitsKeepTheSameAttemptUntilCompletion() {
        var ready = NodeLifecycle.ready(pending());
        var running = NodeLifecycle.start(ready, attempt(ready, 1));
        var queued = NodeLifecycle.queued(ready, running.latestAttempt().orElseThrow().identity());
        assertEquals(NodeState.QUEUED, queued.state());
        assertEquals(AttemptState.QUEUED, queued.latestAttempt().orElseThrow().state());
        assertEquals(running, NodeLifecycle.waiting(queued, NodeState.RUNNING));
        for (var wait : new NodeState[] {NodeState.ASYNC_WAIT, NodeState.WAITING_EVENT}) {
            var waiting = NodeLifecycle.waiting(running, wait);
            assertFalse(waiting.state().terminal());
            assertEquals(
                    running.latestAttempt().orElseThrow().identity(),
                    waiting.latestAttempt().orElseThrow().identity());
            assertEquals(
                    AttemptState.valueOf(wait.name()),
                    waiting.latestAttempt().orElseThrow().state());
            assertEquals(running, NodeLifecycle.waiting(waiting, NodeState.RUNNING));
            for (var end :
                    new NodeState[] {
                        NodeState.SUCCEEDED,
                        NodeState.FAILED,
                        NodeState.CANCELLED,
                        NodeState.TIMED_OUT
                    }) {
                var ended = NodeLifecycle.finish(waiting, end);
                assertTrue(ended.state().terminal());
                assertEquals(
                        AttemptState.valueOf(end.name()),
                        ended.latestAttempt().orElseThrow().state());
                assertThrows(
                        IllegalStateException.class,
                        () -> NodeLifecycle.waiting(ended, NodeState.RUNNING));
            }
        }
    }

    @Test
    void skipAndCancellationWithoutAttemptAreValidButCannotInventSuccessfulWork() {
        var pending = pending();
        assertEquals(NodeState.SKIPPED, NodeLifecycle.finish(pending, NodeState.SKIPPED).state());
        assertTrue(NodeLifecycle.finish(pending, NodeState.TIMED_OUT).latestAttempt().isEmpty());
        assertTrue(NodeLifecycle.finish(pending, NodeState.CANCELLED).latestAttempt().isEmpty());
        assertThrows(
                IllegalStateException.class,
                () -> NodeLifecycle.finish(pending, NodeState.SUCCEEDED));
        assertThrows(
                IllegalStateException.class, () -> NodeLifecycle.finish(pending, NodeState.FAILED));
        assertThrows(
                IllegalStateException.class,
                () -> NodeLifecycle.start(pending, attempt(pending, 1)));
        assertThrows(IllegalStateException.class, () -> NodeLifecycle.retry(pending));
        var ready = NodeLifecycle.ready(pending);
        assertThrows(
                IllegalArgumentException.class,
                () -> NodeLifecycle.start(ready, attempt(ready, 2)));
        var running = NodeLifecycle.start(ready, attempt(ready, 1));
        assertThrows(
                IllegalStateException.class,
                () -> NodeLifecycle.finish(running, NodeState.SKIPPED));
        assertThrows(
                IllegalStateException.class,
                () -> NodeLifecycle.waiting(running, NodeState.RETRY_WAIT));
        var retry = NodeLifecycle.retry(running);
        var cancelled = NodeLifecycle.finish(retry, NodeState.CANCELLED);
        assertEquals(
                AttemptState.FAILED,
                cancelled.latestAttempt().orElseThrow().state(),
                "取消节点不得回写先前已失败尝试");
    }

    @Test
    void malformedIdentityAndCounterSnapshotsAreRejected() {
        var node = pending();
        var first = attempt(node, 1);
        assertThrows(
                NullPointerException.class, () -> new AttemptSnapshot(null, AttemptState.RUNNING));
        assertThrows(NullPointerException.class, () -> new AttemptSnapshot(first, null));
        assertThrows(
                NullPointerException.class,
                () -> new NodeSnapshot(null, NodeState.PENDING, 0, Optional.empty()));
        assertThrows(
                NullPointerException.class,
                () -> new NodeSnapshot(node.identity(), null, 0, Optional.empty()));
        assertThrows(
                NullPointerException.class,
                () -> new NodeSnapshot(node.identity(), NodeState.PENDING, 0, null));
        assertThrows(
                IllegalArgumentException.class,
                () -> new NodeSnapshot(node.identity(), NodeState.PENDING, -1, Optional.empty()));
        assertThrows(
                IllegalArgumentException.class,
                () -> new NodeSnapshot(node.identity(), NodeState.RUNNING, 1, Optional.empty()));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new NodeSnapshot(
                                node.identity(),
                                NodeState.READY,
                                0,
                                Optional.of(new AttemptSnapshot(first, AttemptState.RUNNING))));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new NodeSnapshot(
                                node.identity(),
                                NodeState.RUNNING,
                                2,
                                Optional.of(new AttemptSnapshot(first, AttemptState.RUNNING))));
        var wrong =
                new AttemptIdentity(
                        NodeIdentity.root(UUID.randomUUID(), "other"), 1, UUID.randomUUID(), 0, 1);
        var ready = NodeLifecycle.ready(node);
        assertThrows(IllegalArgumentException.class, () -> NodeLifecycle.start(ready, wrong));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new NodeSnapshot(
                                node.identity(),
                                NodeState.RUNNING,
                                1,
                                Optional.of(new AttemptSnapshot(wrong, AttemptState.RUNNING))));
    }
}

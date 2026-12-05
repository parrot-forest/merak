package merak.internal;

import merak.api.*;
import java.util.Optional;

/** 节点/尝试转换的纯合同，由同一协调owner使用。 */
final class NodeLifecycle {
    private NodeLifecycle() {}

    static NodeSnapshot inputTerminal(NodeSnapshot node, NodeState terminal) {
        require(
                node.state() == NodeState.PENDING
                        && node.latestAttempt().isEmpty()
                        && (terminal == NodeState.FAILED
                                || terminal == NodeState.SKIPPED
                                || terminal == NodeState.CANCELLED),
                node,
                terminal);
        return new NodeSnapshot(node.identity(), terminal, 0, Optional.empty());
    }

    static NodeSnapshot ready(NodeSnapshot node) {
        require(
                node.state() == NodeState.PENDING || node.state() == NodeState.RETRY_WAIT,
                node,
                NodeState.READY);
        return new NodeSnapshot(
                node.identity(), NodeState.READY, node.attemptsStarted(), node.latestAttempt());
    }

    static NodeSnapshot start(NodeSnapshot node, AttemptIdentity attempt) {
        require(node.state() == NodeState.READY, node, NodeState.RUNNING);
        if (!attempt.node().equals(node.identity())
                || attempt.number() != node.attemptsStarted() + 1)
            throw new IllegalArgumentException("Attempt must be the next instance of this node");
        return new NodeSnapshot(
                node.identity(),
                NodeState.RUNNING,
                attempt.number(),
                Optional.of(new AttemptSnapshot(attempt, AttemptState.RUNNING)));
    }

    static NodeSnapshot queued(NodeSnapshot node, AttemptIdentity attempt) {
        NodeSnapshot running = start(node, attempt);
        return new NodeSnapshot(
                node.identity(),
                NodeState.QUEUED,
                running.attemptsStarted(),
                Optional.of(new AttemptSnapshot(attempt, AttemptState.QUEUED)));
    }

    static NodeSnapshot waiting(NodeSnapshot node, NodeState next) {
        require(
                (node.state() == NodeState.RUNNING
                                && (next == NodeState.ASYNC_WAIT
                                        || next == NodeState.CHILD_WAIT
                                        || next == NodeState.WAITING_EVENT))
                        || ((node.state() == NodeState.QUEUED
                                        || node.state() == NodeState.ASYNC_WAIT
                                        || node.state() == NodeState.CHILD_WAIT
                                        || node.state() == NodeState.WAITING_EVENT)
                                && next == NodeState.RUNNING),
                node,
                next);
        return new NodeSnapshot(
                node.identity(),
                next,
                node.attemptsStarted(),
                Optional.of(
                        new AttemptSnapshot(
                                node.latestAttempt().orElseThrow().identity(),
                                AttemptState.valueOf(next.name()))));
    }

    static NodeSnapshot retry(NodeSnapshot node) {
        return retry(node, AttemptState.FAILED);
    }

    static NodeSnapshot retry(NodeSnapshot node, AttemptState failureState) {
        require(activeAttempt(node), node, NodeState.RETRY_WAIT);
        if (failureState != AttemptState.FAILED && failureState != AttemptState.TIMED_OUT)
            throw new IllegalArgumentException("Invalid retry outcome");
        return new NodeSnapshot(
                node.identity(),
                NodeState.RETRY_WAIT,
                node.attemptsStarted(),
                Optional.of(
                        new AttemptSnapshot(
                                node.latestAttempt().orElseThrow().identity(), failureState)));
    }

    static NodeSnapshot finish(NodeSnapshot node, NodeState terminal) {
        require(
                !node.state().terminal()
                        && terminal.terminal()
                        && (terminal != NodeState.SUCCEEDED || activeAttempt(node))
                        && (terminal != NodeState.FAILED
                                || activeAttempt(node)
                                || node.state() == NodeState.RETRY_WAIT
                                || node.state() == NodeState.READY
                                        && node.latestAttempt()
                                                .filter(attempt -> attempt.state().terminal())
                                                .isPresent())
                        && (terminal != NodeState.SKIPPED
                                || node.state() == NodeState.PENDING
                                || node.state() == NodeState.READY),
                node,
                terminal);
        Optional<AttemptSnapshot> latest = node.latestAttempt();
        if (latest.isPresent() && !latest.get().state().terminal())
            latest =
                    Optional.of(
                            new AttemptSnapshot(
                                    latest.get().identity(),
                                    AttemptState.valueOf(terminal.name())));
        return new NodeSnapshot(node.identity(), terminal, node.attemptsStarted(), latest);
    }

    private static boolean activeAttempt(NodeSnapshot node) {
        return node.state() == NodeState.QUEUED
                || node.state() == NodeState.RUNNING
                || node.state() == NodeState.ASYNC_WAIT
                || node.state() == NodeState.CHILD_WAIT
                || node.state() == NodeState.WAITING_EVENT;
    }

    private static void require(boolean condition, NodeSnapshot node, NodeState next) {
        if (!condition)
            throw new IllegalStateException(
                    "Invalid node transition: " + node.state() + " -> " + next);
    }
}

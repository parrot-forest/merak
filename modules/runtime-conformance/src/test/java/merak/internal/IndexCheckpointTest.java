package merak.internal;

import merak.api.*;
import org.junit.jupiter.api.Test;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class IndexCheckpointTest {
    private static NodeSnapshot completed(AttemptIdentity attempt) {
        return new NodeSnapshot(
                attempt.node(),
                NodeState.SUCCEEDED,
                attempt.number(),
                Optional.of(new AttemptSnapshot(attempt, AttemptState.SUCCEEDED)));
    }

    private static Values history(NodeSnapshot node, AttemptIdentity parent, boolean loop) {
        var fan =
                Map.of(
                        "parent",
                        CheckpointValues.attempt(parent),
                        "definition",
                        "items",
                        "expected",
                        0,
                        "sealed",
                        true,
                        "phase",
                        "COMPLETED",
                        "active",
                        0,
                        "completed",
                        0,
                        "failed",
                        0,
                        "failure",
                        List.of());
        var rounds =
                Map.of(
                        "parent",
                        CheckpointValues.attempt(parent),
                        "definition",
                        "rounds",
                        "phase",
                        "COMPLETED",
                        "started",
                        0,
                        "completed",
                        0,
                        "retained",
                        0,
                        "dropped",
                        0,
                        "consumed",
                        0,
                        "nodes",
                        0,
                        "failure",
                        List.of());
        return Values.copyOf(
                Map.of(
                        "nodes",
                        List.of(
                                Map.of(
                                        "identity",
                                        CheckpointValues.node(node.identity()),
                                        "snapshot",
                                        CheckpointValues.snapshot(node))),
                        "fanOuts",
                        List.of(fan),
                        "loops",
                        loop ? List.of(rounds) : List.of()));
    }

    @Test
    void anAttemptCannotAppearAsBothFanOutAndLoopEvenInLegacyHistory() {
        var id = UUID.randomUUID();
        var parent =
                new AttemptIdentity(NodeIdentity.root(id, "source"), 1, UUID.randomUUID(), 1, 1);
        assertThrows(
                InvalidCheckpointException.class,
                () ->
                        IndexCheckpoint.decode(
                                id,
                                1,
                                8,
                                2,
                                history(completed(parent), parent, true),
                                8,
                                8,
                                Map.of()));
    }

    @Test
    void completedControlResolvesExactRetiredGenerationAndRejectsUnknownGeneration() {
        var id = UUID.randomUUID();
        var old = new AttemptIdentity(NodeIdentity.root(id, "source"), 1, UUID.randomUUID(), 1, 1);
        var next =
                new AttemptIdentity(
                        new NodeIdentity(id, "/", "source", 0, 1), 1, UUID.randomUUID(), 1, 5);
        var data = history(completed(next), old, false);
        var decoded =
                IndexCheckpoint.decode(id, 1, 8, 2, data, 8, 8, Map.of(old.node(), completed(old)));
        assertEquals(old, decoded.fanOuts().get(0).parent());
        assertThrows(
                InvalidCheckpointException.class,
                () -> IndexCheckpoint.decode(id, 1, 8, 2, data, 8, 8, Map.of()));
    }

    @Test
    void skippedClaimEpochsDoNotPermitFutureControlFacts() {
        var id = UUID.randomUUID();
        var parent =
                new AttemptIdentity(NodeIdentity.root(id, "source"), 1, UUID.randomUUID(), 2, 1);
        assertThrows(
                InvalidCheckpointException.class,
                () ->
                        IndexCheckpoint.decode(
                                id,
                                1,
                                8,
                                4,
                                history(completed(parent), parent, false),
                                8,
                                8,
                                Map.of()));
    }

    @Test
    void oneTokenCannotBeReusedForDifferentRetryNumbersAcrossControlKinds() {
        var id = UUID.randomUUID();
        var parent =
                new AttemptIdentity(NodeIdentity.root(id, "source"), 2, UUID.randomUUID(), 1, 5);
        var data = history(completed(parent), parent, true);
        var fan = CheckpointValues.object(CheckpointValues.list(data, "fanOuts").get(0));
        var older = new AttemptIdentity(parent.node(), 1, parent.id(), 1, 1);
        var changedFan = new LinkedHashMap<>(fan.asMap());
        changedFan.put("parent", CheckpointValues.attempt(older));
        var changed = new LinkedHashMap<>(data.asMap());
        changed.put("fanOuts", List.of(changedFan));
        assertThrows(
                InvalidCheckpointException.class,
                () -> IndexCheckpoint.decode(id, 1, 8, 2, Values.copyOf(changed), 8, 8, Map.of()));
    }
}

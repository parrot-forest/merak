package merak.internal;

import merak.api.InvalidCheckpointException;
import merak.api.Values;
import merak.graph.GraphBindingManifest;
import merak.graph.GraphStructureCost;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class EvolutionControlCheckpointTest {
    private static Values replace(Values image, String key, Object value) {
        var data = new LinkedHashMap<>(image.asMap());
        data.put(key, value);
        return Values.copyOf(data);
    }

    @Test
    void compilingAndExecutingControlsRequireTheSameOptionalListsAndRetiredRegionField() {
        var manifest =
                new GraphBindingManifest(
                        "a".repeat(64),
                        "b".repeat(64),
                        "handlers.1",
                        "c".repeat(64),
                        List.of(),
                        List.of());
        var candidate =
                new EvolutionControlCheckpoint.Candidate(
                        manifest, new GraphStructureCost(1, 0, 1), Set.of());
        var compiling =
                new EvolutionControlCheckpoint.Image(
                        true,
                        0,
                        EvolutionControlCheckpoint.Phase.COMPILING,
                        Optional.empty(),
                        Optional.empty(),
                        Optional.empty(),
                        Optional.empty(),
                        Optional.empty(),
                        Optional.empty());
        var executing =
                new EvolutionControlCheckpoint.Image(
                        true,
                        0,
                        EvolutionControlCheckpoint.Phase.EXECUTING,
                        Optional.empty(),
                        Optional.empty(),
                        Optional.of(candidate),
                        Optional.empty(),
                        Optional.empty(),
                        Optional.empty());
        for (var control : List.of(compiling, executing)) {
            var image = control.checkpoint();
            assertEquals(7, CheckpointValues.number(image, "formatVersion"));
            assertEquals(control, EvolutionControlCheckpoint.decode(image));
            for (String field : List.of("holdIssue", "dispatch")) {
                assertTrue(CheckpointValues.list(image, field).isEmpty());
                var missing = new LinkedHashMap<>(image.asMap());
                missing.remove(field);
                assertThrows(
                        InvalidCheckpointException.class,
                        () -> EvolutionControlCheckpoint.decode(Values.copyOf(missing)));
            }
            for (int version : List.of(1, 2, 3, 4, 5, 6, 8)) {
                assertThrows(
                        InvalidCheckpointException.class,
                        () ->
                                EvolutionControlCheckpoint.decode(
                                        replace(image, "formatVersion", version)));
            }
        }
        var image = executing.checkpoint();
        var savedCandidate =
                CheckpointValues.object(CheckpointValues.list(image, "candidate").get(0));
        assertTrue(CheckpointValues.list(savedCandidate, "retiredRegions").isEmpty());
        var missing = new LinkedHashMap<>(savedCandidate.asMap());
        missing.remove("retiredRegions");
        assertThrows(
                InvalidCheckpointException.class,
                () ->
                        EvolutionControlCheckpoint.decode(
                                replace(image, "candidate", List.of(missing))));
    }
}

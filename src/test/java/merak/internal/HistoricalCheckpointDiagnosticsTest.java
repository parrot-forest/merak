package merak.internal;

import com.fasterxml.jackson.databind.ObjectMapper;
import merak.*;
import merak.api.*;
import merak.metrics.Metrics;
import merak.store.HistoricalCheckpointEncoding;
import org.junit.jupiter.api.Test;
import java.util.*;
import java.util.concurrent.atomic.AtomicReference;
import static org.junit.jupiter.api.Assertions.*;

class HistoricalCheckpointDiagnosticsTest {
    @Test
    void actualP9StaticOwnerPassesTheFullInternalRestorePreflight() throws Exception {
        var method = HistoricalCheckpointFixture.class.getDeclaredMethod("fixture", String.class);
        method.setAccessible(true);
        var fixture = method.invoke(null, "static");
        var jobMethod = fixture.getClass().getDeclaredMethod("job");
        jobMethod.setAccessible(true);
        var job = (MerakJob) jobMethod.invoke(fixture);
        var mapper = new ObjectMapper();
        var document =
                mapper.readTree(getClass().getResourceAsStream("/historical-p9/static.json"));
        var id = UUID.fromString(document.required("runId").asText());
        var encoded =
                HistoricalCheckpointEncoding.decode(
                        document.required("checkpointEncoding").asText());
        var owner = CheckpointValues.object(CheckpointValues.get(encoded, "owner"));
        var config = MerakConfigurator.builder().workerThreads(1).maxMaterializedNodes(1).build();
        var hub = new EventHub(1, 2, 32, "historical-diagnostic", Metrics.create());
        try (var global = new RuntimeResourceBudget(config);
                var resources = global.run(id)) {
            var identities = new AtomicReference<>(RunIdentitySnapshot.empty(id));
            var index =
                    new NodeSnapshotIndex(
                            new EventJournal(
                                    id, hub, config.eventHistoryCapacity(), job.graphReference()),
                            identities,
                            config.eventHistoryCapacity());
            var fresh =
                    new ExecutionActors.Submit(
                            id,
                            job,
                            System.nanoTime(),
                            identities,
                            new AtomicReference<>(RunSnapshot.accepted(id)),
                            index,
                            resources);
            assertDoesNotThrow(
                    () ->
                            ExecutionActors.restoreSubmission(
                                    fresh,
                                    owner,
                                    document.required("ownerEpoch").asLong() + 1,
                                    config));
        } finally {
            hub.close();
        }
    }
}

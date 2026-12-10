package merak.internal;

import merak.api.*;
import merak.graph.GraphPlan;
import java.util.*;

/** Read-only publication, never a scheduling state owner. */
final class CommittedRunView {
    record Frame(
            RunSnapshot run,
            RunIdentitySnapshot identity,
            Map<String, NodeSnapshot> nodes,
            Map<AttemptIdentity, FanOutSnapshot> fanOuts,
            Map<AttemptIdentity, LoopSnapshot> loops,
            Map<UUID, WaitSnapshot> waits,
            Optional<GraphPlan> plan,
            CleanupSnapshot cleanup,
            Map<String, TaskStateSnapshot> taskStates,
            Map<String, ScopeTopologySnapshot> topologies,
            Optional<GraphEvolutionUsage> evolutionUsage,
            Optional<EvolutionJournal.Image> evolutions) {
        Frame {
            nodes = CheckpointValues.ordered(nodes);
            fanOuts = CheckpointValues.ordered(fanOuts);
            loops = CheckpointValues.ordered(loops);
            waits = CheckpointValues.ordered(waits);
            taskStates = CheckpointValues.ordered(taskStates);
            topologies = CheckpointValues.ordered(topologies);
        }

        GraphEvolutionPage graphEvolutions(GraphEvolutionQuery query) {
            if (!query.cursor().runId().equals(run.runId()))
                throw new IllegalArgumentException("Graph evolution cursor belongs to another run");
            if (evolutions.isPresent()) return evolutions.orElseThrow().page(query);
            if (query.cursor().afterSequence() != 0)
                throw new IllegalArgumentException("Invalid graph evolution cursor");
            return new GraphEvolutionPage(List.of(), query.cursor(), 0, false);
        }
    }

    final EventJournal journal;
    private volatile Frame frame;

    CommittedRunView(UUID id, EventJournal journal) {
        this.journal = journal;
        frame =
                new Frame(
                        RunSnapshot.accepted(id),
                        RunIdentitySnapshot.empty(id),
                        Map.of(),
                        Map.of(),
                        Map.of(),
                        Map.of(),
                        Optional.empty(),
                        CleanupSnapshot.empty(),
                        Map.of(),
                        Map.of(),
                        Optional.empty(),
                        Optional.empty());
    }

    static Frame capture(ExecutionProtocol.Submit run) {
        return new Frame(
                run.snapshot().get(),
                run.identities().get(),
                run.nodes().snapshots(),
                run.nodes().fanOutSnapshots(),
                run.nodes().loopSnapshots(),
                run.nodes().waitSnapshots(),
                run.nodes().plan(),
                run.nodes().cleanupDiagnostics(),
                run.nodes().taskStateSnapshots(),
                run.nodes().topologySnapshots(),
                run.resources().evolutionUsageView().get(),
                run.nodes().evolutionSnapshot());
    }

    Frame get() {
        return frame;
    }

    void publish(Frame next, List<RunEvent> events) {
        frame = next;
        journal.publishCommitted(events);
    }
}

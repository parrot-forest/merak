package merak.api;

import java.util.*;
import java.util.concurrent.*;

/** Asynchronous requests to the original owner; no worker or node actor is acquired by a hold. */
public interface GraphEvolutionAccess {
    CompletionStage<ScopeTopologySnapshot> snapshot();

    CompletionStage<PreparedEvolution> prepareEvolution(PrepareEvolutionRequest request);

    CompletionStage<Boolean> release(UUID leaseId);

    static GraphEvolutionAccess unavailable() {
        return Unavailable.INSTANCE;
    }

    enum Unavailable implements GraphEvolutionAccess {
        INSTANCE;

        private static <T> CompletionStage<T> disabled() {
            return CompletableFuture.failedStage(
                    new GraphEvolutionException(GraphEvolutionException.Reason.DISABLED));
        }

        @Override
        public CompletionStage<ScopeTopologySnapshot> snapshot() {
            return disabled();
        }

        @Override
        public CompletionStage<PreparedEvolution> prepareEvolution(
                PrepareEvolutionRequest request) {
            Objects.requireNonNull(request);
            return disabled();
        }

        @Override
        public CompletionStage<Boolean> release(UUID leaseId) {
            Objects.requireNonNull(leaseId);
            return disabled();
        }
    }
}

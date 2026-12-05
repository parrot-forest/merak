package merak.internal;

import merak.api.*;
import java.util.*;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;

/** Owner batches serialize per run; workers lock only their own lease. No business callback runs here. */
final class DispatchGate {
    enum State {
        ISSUED,
        CLAIMED,
        FINISHED,
        REVOKED
    }

    record Effects(State state, Values local) {}

    final class Lease {
        private final AttemptIdentity attempt;
        private final ReentrantLock lock = new ReentrantLock();
        private State state = State.ISSUED;
        private final AttemptStopProof stopProof = new AttemptStopProof();

        private Lease(AttemptIdentity attempt) {
            this.attempt = Objects.requireNonNull(attempt);
        }

        AttemptIdentity attempt() {
            return attempt;
        }

        boolean claim() {
            lock.lock();
            try {
                if (state != State.ISSUED) return false;
                state = State.CLAIMED;
                return true;
            } finally {
                lock.unlock();
            }
        }

        boolean revoke() {
            lock.lock();
            try {
                if (state != State.ISSUED) return false;
                state = State.REVOKED;
                return true;
            } finally {
                lock.unlock();
            }
        }

        void finish() {
            lock.lock();
            try {
                if (state == State.CLAIMED) state = State.FINISHED;
            } finally {
                lock.unlock();
            }
            stopProof.ended();
        }

        AttemptStopProof stopProof() {
            return stopProof;
        }

        State state() {
            lock.lock();
            try {
                return state;
            } finally {
                lock.unlock();
            }
        }

        Effects effectsCheckpoint() {
            lock.lock();
            try {
                return new Effects(state, stopProof.effectsCheckpoint());
            } finally {
                lock.unlock();
            }
        }

        private DispatchGate gate() {
            return DispatchGate.this;
        }
    }

    Lease issue(AttemptIdentity attempt) {
        return new Lease(attempt);
    }

    synchronized <T> T revokeAtomically(
            Collection<Lease> leases, Runnable admission, Supplier<T> commit) {
        var targets = List.copyOf(leases);
        var unique = Collections.newSetFromMap(new IdentityHashMap<Lease, Boolean>());
        for (var lease : targets)
            if (lease.gate() != this || !unique.add(lease))
                throw new GraphEvolutionException(GraphEvolutionException.Reason.TARGET_STARTED);
        // Only batches acquire multiple locks, and they share this owner monitor.
        int acquired = 0;
        try {
            for (var lease : targets) {
                lease.lock.lock();
                acquired++;
            }
            for (var lease : targets)
                if (lease.state != State.ISSUED)
                    throw new GraphEvolutionException(
                            GraphEvolutionException.Reason.TARGET_STARTED);
            admission.run();
            targets.forEach(lease -> lease.state = State.REVOKED);
            return commit.get();
        } finally {
            for (int index = acquired - 1; index >= 0; index--) targets.get(index).lock.unlock();
        }
    }
}

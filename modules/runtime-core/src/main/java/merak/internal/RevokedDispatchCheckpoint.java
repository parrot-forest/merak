package merak.internal;

import merak.api.*;
import java.util.*;
import static merak.internal.CheckpointValues.*;

/** 未领取的不可逆执行门；保留原本地退出事实，不伪造Actor或SDK停止。 */
final class RevokedDispatchCheckpoint {
    record Target(AttemptIdentity attempt, Values local) {
        Target {
            Objects.requireNonNull(attempt);
            local = JsonConfiguration.freeze(local);
            fields(
                    local,
                    "ended",
                    "actorStopped",
                    "workers",
                    "unprovenWrites",
                    "completedWrite",
                    "operations");
            if (flag(local, "ended") != flag(local, "actorStopped")
                    || number(local, "workers") != 0
                    || number(local, "unprovenWrites") != 0
                    || flag(local, "completedWrite")
                    || !list(local, "operations").isEmpty())
                throw invalid(InvalidCheckpointException.Reason.STATE);
        }
    }

    private RevokedDispatchCheckpoint() {}

    static Target capture(DispatchGate.Lease lease) {
        var snapshot = lease.effectsCheckpoint();
        if (snapshot.state() != DispatchGate.State.REVOKED)
            throw invalid(InvalidCheckpointException.Reason.STATE);
        return new Target(lease.attempt(), snapshot.local());
    }

    static Values encode(Target target) {
        return Values.copyOf(
                Map.of(
                        "attempt",
                        attempt(target.attempt()),
                        "dispatchState",
                        "REVOKED",
                        "local",
                        target.local().asMap()));
    }

    static Target decode(Object raw) {
        var row = object(raw);
        fields(row, "attempt", "dispatchState", "local");
        if (!text(row, "dispatchState").equals("REVOKED"))
            throw invalid(InvalidCheckpointException.Reason.STATE);
        return new Target(attempt(get(row, "attempt")), object(get(row, "local")));
    }

    static HoldCheckpoint.StopProof resolved(Target target, long ownerEpoch) {
        return new HoldCheckpoint.StopProof(
                target.attempt(),
                "REVOKED",
                Values.copyOf(
                        Map.of(
                                "formatVersion",
                                2,
                                "kind",
                                "UNCLAIMED_REVOCATION",
                                "ownerEpoch",
                                ownerEpoch,
                                "local",
                                target.local().asMap())));
    }

    static boolean recovered(Values data) {
        return data.get("formatVersion").isPresent() && number(data, "formatVersion") == 2;
    }

    static Target validateResolved(Values data, AttemptIdentity source, String dispatchState) {
        fields(data, "formatVersion", "kind", "ownerEpoch", "local");
        if (number(data, "formatVersion") != 2
                || !text(data, "kind").equals("UNCLAIMED_REVOCATION")
                || !dispatchState.equals("REVOKED")
                || number(data, "ownerEpoch") <= source.ownerEpoch())
            throw invalid(InvalidCheckpointException.Reason.STATE);
        return new Target(source, object(get(data, "local")));
    }

    static void validateEffect(Target target, AttemptEffectCheckpoint.Entry entry) {
        if (entry == null
                || !entry.attempt().equals(target.attempt())
                || !entry.dispatchState().equals("REVOKED"))
            throw invalid(InvalidCheckpointException.Reason.IDENTITY);
        new Target(entry.attempt(), entry.local());
        if (flag(target.local(), "actorStopped") && !flag(entry.local(), "actorStopped"))
            throw invalid(InvalidCheckpointException.Reason.STATE);
    }
}

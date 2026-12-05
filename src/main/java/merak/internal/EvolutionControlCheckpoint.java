package merak.internal;

import merak.api.*;
import merak.graph.*;
import java.util.*;
import static merak.internal.CheckpointValues.*;

/** 活动演进控制的纯数据阶段；运行中的Future、Actor和编译器对象不进入正文。 */
final class EvolutionControlCheckpoint {
    enum Phase {
        FOLLOWING,
        COMPILING,
        AUTHORIZING,
        AWAITING_APPROVAL,
        EXECUTING,
        REAUTHORIZING,
        REVOKING
    }

    record Candidate(
            GraphBindingManifest manifest, GraphStructureCost cost, Set<String> retiredRegions) {
        Candidate(GraphBindingManifest manifest, GraphStructureCost cost) {
            this(manifest, cost, Set.of());
        }

        Candidate {
            Objects.requireNonNull(manifest);
            Objects.requireNonNull(cost);
            retiredRegions = EvolutionOperations.freezeRegions(retiredRegions);
        }

        Map<String, Object> checkpoint() {
            var data =
                    new LinkedHashMap<String, Object>(
                            Map.of(
                                    "manifest",
                                    manifest.toValues().asMap(),
                                    "nodes",
                                    cost.nodes(),
                                    "edges",
                                    cost.edges(),
                                    "templateDepth",
                                    cost.templateDepth()));
            if (!retiredRegions.isEmpty()) data.put("retiredRegions", List.copyOf(retiredRegions));
            return data;
        }
    }

    record Approval(WaitSnapshot binding) {
        Approval {
            Objects.requireNonNull(binding);
            if (binding.phase() != WaitSnapshot.Phase.WAITING
                    && binding.phase() != WaitSnapshot.Phase.RESUMED)
                throw invalid(InvalidCheckpointException.Reason.STATE);
        }
    }

    record Dispatch(UUID issueId, int reservedNodes) {
        Dispatch {
            Objects.requireNonNull(issueId);
            if (reservedNodes < 0) throw invalid(InvalidCheckpointException.Reason.STATE);
        }
    }

    record Image(
            boolean leader,
            long sourceRevision,
            Phase phase,
            Optional<GraphEvolutionAuthorization.Stage> authorization,
            Optional<Values> authorizationDeadline,
            Optional<Candidate> candidate,
            Optional<Approval> approval,
            Optional<UUID> holdIssue,
            Optional<Dispatch> dispatch) {
        Image(
                boolean leader,
                long sourceRevision,
                Phase phase,
                Optional<GraphEvolutionAuthorization.Stage> authorization,
                Optional<Values> authorizationDeadline,
                Optional<Candidate> candidate,
                Optional<Approval> approval,
                Optional<UUID> holdIssue) {
            this(
                    leader,
                    sourceRevision,
                    phase,
                    authorization,
                    authorizationDeadline,
                    candidate,
                    approval,
                    holdIssue,
                    Optional.empty());
        }

        Image {
            Objects.requireNonNull(phase);
            Objects.requireNonNull(authorization);
            Objects.requireNonNull(authorizationDeadline);
            Objects.requireNonNull(candidate);
            Objects.requireNonNull(approval);
            Objects.requireNonNull(holdIssue);
            boolean authorizing = phase == Phase.AUTHORIZING;
            boolean reauthorizing = phase == Phase.REAUTHORIZING;
            boolean compiled =
                    phase == Phase.EXECUTING
                            || reauthorizing
                            || phase == Phase.REVOKING
                            || authorization
                                    .filter(
                                            stage ->
                                                    stage
                                                                    == GraphEvolutionAuthorization
                                                                            .Stage.BEFORE_APPLY
                                                            || stage
                                                                    == GraphEvolutionAuthorization
                                                                            .Stage.BEFORE_COMMIT)
                                    .isPresent();
            if (authorization
                            .filter(
                                    stage ->
                                            stage
                                                    == GraphEvolutionAuthorization.Stage
                                                            .BEFORE_RECOVERY)
                            .isPresent()
                    || sourceRevision < 0
                    || leader == (phase == Phase.FOLLOWING)
                    || authorizing && authorization.isEmpty()
                    || !authorizing && !reauthorizing && authorization.isPresent()
                    || authorization.isPresent() != authorizationDeadline.isPresent()
                    || reauthorizing
                            && authorization
                                    .filter(
                                            stage ->
                                                    stage
                                                            != GraphEvolutionAuthorization.Stage
                                                                    .BEFORE_APPLY)
                                    .isPresent()
                    || compiled != candidate.isPresent()
                    || phase == Phase.AWAITING_APPROVAL && approval.isEmpty()
                    || authorization
                                    .filter(
                                            stage ->
                                                    stage
                                                            == GraphEvolutionAuthorization.Stage
                                                                    .AFTER_APPROVAL)
                                    .isPresent()
                            && approval.isEmpty()
                    || !leader && (approval.isPresent() || holdIssue.isPresent())
                    || approval.isPresent()
                            && (phase == Phase.AWAITING_APPROVAL)
                                    != (approval.orElseThrow().binding().phase()
                                            == WaitSnapshot.Phase.WAITING))
                throw invalid(InvalidCheckpointException.Reason.STATE);
            authorizationDeadline = authorizationDeadline.map(JsonConfiguration::freeze);
            Objects.requireNonNull(dispatch);
            if (phase == Phase.REVOKING && dispatch.isEmpty()
                    || dispatch.isPresent()
                            && (!leader
                                    || phase != Phase.REVOKING
                                            && (phase != Phase.AUTHORIZING
                                                    || !authorization.equals(
                                                            Optional.of(
                                                                    GraphEvolutionAuthorization
                                                                            .Stage.BEFORE_COMMIT)))
                                    || holdIssue.isPresent()))
                throw invalid(InvalidCheckpointException.Reason.STATE);
        }

        Values checkpoint() {
            var data =
                    new LinkedHashMap<String, Object>(
                            Map.of(
                                    "formatVersion",
                                    candidate
                                                    .filter(
                                                            value ->
                                                                    !value.retiredRegions()
                                                                            .isEmpty())
                                                    .isPresent()
                                            ? 6
                                            : phase == Phase.REVOKING
                                                    ? 5
                                                    : dispatch.isPresent()
                                                            ? 4
                                                            : holdIssue.isPresent()
                                                                    ? 3
                                                                    : phase == Phase.REAUTHORIZING
                                                                            ? 2
                                                                            : 1,
                                    "leader",
                                    leader,
                                    "sourceRevision",
                                    sourceRevision,
                                    "phase",
                                    phase.name(),
                                    "authorization",
                                    authorization.map(Enum::name).stream().toList(),
                                    "authorizationDeadline",
                                    authorizationDeadline.map(Values::asMap).stream().toList(),
                                    "candidate",
                                    candidate.map(Candidate::checkpoint).stream().toList(),
                                    "approval",
                                    approval.map(value -> waitSnapshot(value.binding())).stream()
                                            .toList()));
            holdIssue.ifPresent(value -> data.put("holdIssue", value.toString()));
            dispatch.ifPresent(
                    value ->
                            data.put(
                                    "dispatch",
                                    Map.of(
                                            "issueId",
                                            value.issueId().toString(),
                                            "reservedNodes",
                                            value.reservedNodes())));
            return JsonConfiguration.freeze(Values.copyOf(data));
        }
    }

    private EvolutionControlCheckpoint() {}

    static Image decode(Values raw) {
        try {
            var data = JsonConfiguration.freeze(raw);
            var fields = new LinkedHashMap<>(data.asMap());
            fields.remove("holdIssue");
            fields.remove("dispatch");
            fields(
                    Values.copyOf(fields),
                    "formatVersion",
                    "leader",
                    "sourceRevision",
                    "phase",
                    "authorization",
                    "authorizationDeadline",
                    "candidate",
                    "approval");
            var phase = Phase.valueOf(text(data, "phase"));
            var holdIssue = data.get("holdIssue").map(value -> UUID.fromString((String) value));
            var dispatch =
                    data.get("dispatch")
                            .map(
                                    value -> {
                                        var row = object(value);
                                        fields(row, "issueId", "reservedNodes");
                                        return new Dispatch(
                                                UUID.fromString(text(row, "issueId")),
                                                count(row, "reservedNodes"));
                                    });
            long format = number(data, "formatVersion");
            var authorization =
                    one(data, "authorization")
                            .map(
                                    value ->
                                            GraphEvolutionAuthorization.Stage.valueOf(
                                                    (String) value));
            var deadline = one(data, "authorizationDeadline").map(CheckpointValues::object);
            var candidate =
                    one(data, "candidate")
                            .map(
                                    value -> {
                                        var row = object(value);
                                        var base = new LinkedHashMap<>(row.asMap());
                                        if (format == 6) base.remove("retiredRegions");
                                        fields(
                                                Values.copyOf(base),
                                                "manifest",
                                                "nodes",
                                                "edges",
                                                "templateDepth");
                                        return new Candidate(
                                                GraphBindingManifest.fromValues(
                                                        object(get(row, "manifest"))),
                                                new GraphStructureCost(
                                                        number(row, "nodes"),
                                                        number(row, "edges"),
                                                        count(row, "templateDepth")),
                                                format == 6
                                                        ? EvolutionOperations.regions(row)
                                                        : Set.of());
                                    });
            if (format
                    != (candidate.filter(value -> !value.retiredRegions().isEmpty()).isPresent()
                            ? 6
                            : phase == Phase.REVOKING
                                    ? 5
                                    : dispatch.isPresent()
                                            ? 4
                                            : holdIssue.isPresent()
                                                    ? 3
                                                    : phase == Phase.REAUTHORIZING ? 2 : 1))
                throw invalid(InvalidCheckpointException.Reason.DATA);
            var approval = one(data, "approval").map(value -> new Approval(waitSnapshot(value)));
            return new Image(
                    flag(data, "leader"),
                    number(data, "sourceRevision"),
                    phase,
                    authorization,
                    deadline,
                    candidate,
                    approval,
                    holdIssue,
                    dispatch);
        } catch (InvalidCheckpointException failure) {
            throw failure;
        } catch (RuntimeException failure) {
            throw invalid(InvalidCheckpointException.Reason.DATA);
        }
    }

    private static Optional<Object> one(Values data, String key) {
        var values = list(data, key);
        if (values.size() > 1) throw invalid(InvalidCheckpointException.Reason.DATA);
        return values.isEmpty() ? Optional.empty() : Optional.of(values.get(0));
    }
}

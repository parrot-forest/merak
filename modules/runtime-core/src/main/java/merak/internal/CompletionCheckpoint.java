package merak.internal;

import merak.api.*;
import merak.graph.RetryPolicy;
import java.util.*;
import static merak.internal.CheckpointValues.*;

/** 原完成消息的纯数据快照；控制请求沿用同一类型及正文codec。 */
final class CompletionCheckpoint {
    private CompletionCheckpoint() {}

    static Map<String, Object> encode(
            ExecutionProtocol.NodeCompleted message, RetryPolicy.FailureKind kind) {
        var data =
                new LinkedHashMap<String, Object>(
                        Map.of(
                                "eventId",
                                message.eventId().toString(),
                                "attempt",
                                attempt(message.attempt()),
                                "output",
                                ExpansionValues.document(message.output()),
                                "result",
                                ExpansionValues.document(message.result()),
                                "failure",
                                CheckpointFailure.encode(message.failure(), kind),
                                "retryEligible",
                                message.retryEligible(),
                                "selection",
                                message.selection().map(List::copyOf).stream().toList()));
        message.evolution()
                .ifPresent(
                        request -> {
                            if (message.failure() != null
                                    || message.selection().isPresent()
                                    || message.fanOut().isPresent()
                                    || message.loop().isPresent()
                                    || message.waitForEvent().isPresent())
                                throw invalid(InvalidCheckpointException.Reason.STATE);
                            data.put("evolution", EvolutionRequestCheckpoint.encode(request));
                        });
        return JsonConfiguration.freeze(Values.copyOf(data)).asMap();
    }

    static ExecutionProtocol.NodeCompleted decode(
            Object raw, long savedOwnerEpoch, long nextEpoch) {
        try {
            var row = JsonConfiguration.freeze(object(raw));
            var fields = new LinkedHashMap<>(row.asMap());
            fields.remove("evolution");
            CheckpointValues.fields(
                    Values.copyOf(fields),
                    "eventId",
                    "attempt",
                    "output",
                    "result",
                    "failure",
                    "retryEligible",
                    "selection");
            var previous = attempt(get(row, "attempt"));
            if (savedOwnerEpoch < 0
                    || nextEpoch <= savedOwnerEpoch
                    || previous.ownerEpoch() > savedOwnerEpoch)
                throw invalid(InvalidCheckpointException.Reason.IDENTITY);
            var selections = list(row, "selection");
            if (selections.size() > 1) throw invalid(InvalidCheckpointException.Reason.DATA);
            Optional<Set<String>> selection = Optional.empty();
            if (!selections.isEmpty()) {
                if (!(selections.get(0) instanceof List<?> items))
                    throw invalid(InvalidCheckpointException.Reason.DATA);
                var ports = new LinkedHashSet<String>();
                for (var item : items)
                    if (!(item instanceof String name) || !ports.add(name))
                        throw invalid(InvalidCheckpointException.Reason.DATA);
                selection = Optional.of(Collections.unmodifiableSet(ports));
            }
            var failure = CheckpointFailure.decode(list(row, "failure"));
            var request = row.get("evolution").map(EvolutionRequestCheckpoint::decode);
            if (request.isPresent() && (failure != null || selection.isPresent()))
                throw invalid(InvalidCheckpointException.Reason.STATE);
            return new ExecutionProtocol.NodeCompleted(
                    UUID.fromString(text(row, "eventId")),
                    owned(previous, nextEpoch),
                    ExpansionValues.fromDocument(get(row, "output")),
                    ExpansionValues.fromDocument(get(row, "result")),
                    failure,
                    flag(row, "retryEligible"),
                    selection,
                    Optional.empty(),
                    Optional.empty(),
                    Optional.empty(),
                    request);
        } catch (InvalidCheckpointException failure) {
            throw failure;
        } catch (RuntimeException failure) {
            throw invalid(InvalidCheckpointException.Reason.DATA);
        }
    }
}

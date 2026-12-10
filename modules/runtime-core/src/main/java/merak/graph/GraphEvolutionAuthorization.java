package merak.graph;

import merak.api.*;
import java.time.Duration;
import java.util.*;

/** 每个结构操作的宿主授权合同；回调由原有界worker执行，不能扩大静态能力。 */
public record GraphEvolutionAuthorization(
        TaskReference reference,
        Duration timeout,
        Optional<Approval> approval,
        Authorizer authorizer) {
    public enum Stage {
        BEFORE_COMPILE,
        AFTER_APPROVAL,
        BEFORE_APPLY,
        BEFORE_COMMIT,
        BEFORE_RECOVERY
    }

    @FunctionalInterface
    public interface Authorizer {
        boolean authorize(Request request) throws Exception;
    }

    public record Approval(Duration timeout, int maxEventBytes) {
        public Approval {
            if (merak.internal.Durations.checkedNanos(timeout) == 0
                    || maxEventBytes < 1024
                    || maxEventBytes > 1_048_576)
                throw new IllegalArgumentException("Invalid evolution approval limits");
        }
    }

    public record Request(
            AttemptIdentity attempt,
            GraphEvolutionRequest proposal,
            String policyHash,
            long topologyRevision,
            Stage stage) {
        public Request {
            Objects.requireNonNull(attempt);
            Objects.requireNonNull(proposal);
            Objects.requireNonNull(stage);
            if (policyHash == null || !policyHash.matches("[a-f0-9]{64}") || topologyRevision < 0)
                throw new IllegalArgumentException("Invalid evolution authorization identity");
        }

        @Override
        public String toString() {
            return "GraphEvolutionAuthorization.Request{stage="
                    + stage
                    + ", proposalHash="
                    + proposal.proposalHash()
                    + '}';
        }
    }

    public GraphEvolutionAuthorization {
        Objects.requireNonNull(reference);
        Objects.requireNonNull(approval);
        Objects.requireNonNull(authorizer);
        if (merak.internal.Durations.checkedNanos(timeout) == 0)
            throw new IllegalArgumentException("Evolution authorization requires a finite timeout");
    }

    public Values contract() {
        var row = new LinkedHashMap<String, Object>();
        row.put("type", reference.type());
        row.put("version", reference.version());
        row.put("timeoutNanos", timeout.toNanos());
        approval.ifPresent(
                value -> {
                    var bounds = new LinkedHashMap<String, Object>();
                    bounds.put("timeoutNanos", value.timeout().toNanos());
                    bounds.put("maxEventBytes", value.maxEventBytes());
                    row.put("approval", bounds);
                });
        return merak.internal.JsonConfiguration.freeze(Values.copyOf(row));
    }

    @Override
    public String toString() {
        return "GraphEvolutionAuthorization{reference="
                + reference
                + ", approval="
                + approval.isPresent()
                + '}';
    }
}

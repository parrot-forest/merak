package merak.core.dag;

import merak.graph.NodeControls;
import java.util.Objects;

/** 旧扩展的显式迁移合同；就绪替换不会调用原检测器或onReady。 */
public record StrategyControlDeclaration(
        NodeControls controls, Routing routing, Readiness readiness) {
    public enum Routing {
        STATIC,
        FILTER_DECLARED_OUTPUTS
    }

    public enum Readiness {
        LEGACY_CALLBACK,
        DECLARED_JOIN
    }

    private static final StrategyControlDeclaration DEFAULT =
            new StrategyControlDeclaration(
                    NodeControls.defaults(), Routing.STATIC, Readiness.LEGACY_CALLBACK);

    public StrategyControlDeclaration {
        Objects.requireNonNull(controls, "controls");
        Objects.requireNonNull(routing, "routing");
        Objects.requireNonNull(readiness, "readiness");
        if (routing == Routing.FILTER_DECLARED_OUTPUTS && controls.ports().isEmpty())
            throw new IllegalArgumentException(
                    "Legacy output filtering requires declared branch ports");
        if (readiness == Readiness.LEGACY_CALLBACK
                && controls.join() != merak.graph.JoinPolicy.ALL_SUCCESS)
            throw new IllegalArgumentException(
                    "Non-default joins require explicit replacement of legacy readiness");
    }

    public static StrategyControlDeclaration defaults() {
        return DEFAULT;
    }
}

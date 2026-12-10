package merak.core.dsl;

import merak.api.MerakJobDSL;
import merak.core.dag.Dag;

public class MerakDSLParser implements DSLParser {
    @Override
    public Dag parse(MerakJobDSL jobDSL, merak.ExtensionRegistry extensions) {
        if (jobDSL == null || jobDSL.getDag() == null) {
            throw new IllegalArgumentException("A Dag or a registered DSL parser is required");
        }
        return jobDSL.getDag();
    }
}

package merak.core.dsl;

import merak.api.MerakJobDSL;
import merak.core.dag.Dag;

public interface DSLParser {
    Dag parse(MerakJobDSL jobDSL, merak.ExtensionRegistry extensions);
}

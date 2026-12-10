package merak.api;

/** A structural control action within the original run, never a separate execution engine. */
public enum GraphEvolutionMode {
    EXECUTE_SUBGRAPH,
    PATCH_SCOPE,
    CONTINUE_WITH_GRAPH,
    REWRITE_SELF
}

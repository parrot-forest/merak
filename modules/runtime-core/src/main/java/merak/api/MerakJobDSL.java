package merak.api;

import com.fasterxml.jackson.databind.JsonNode;
import merak.core.dag.Dag;

public class MerakJobDSL {
    private JsonNode jobDSL;
    private Dag dag;

    public MerakJobDSL() {}

    public MerakJobDSL(Dag dag) {
        this.dag = java.util.Objects.requireNonNull(dag, "dag");
    }

    public JsonNode getJobDSL() {
        return jobDSL;
    }

    public void setJobDSL(JsonNode jobDSL) {
        this.jobDSL = jobDSL;
    }

    public Dag getDag() {
        return dag;
    }

    public void setDag(Dag dag) {
        this.dag = dag;
    }
}

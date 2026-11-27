package merak.core.dsl;

import merak.api.MerakJob;
import merak.core.dag.DAGScheduler;

import java.util.HashMap;
import java.util.Map;

public class DSLParserCreate {
    private static final Map<String, DSLParser> dslParserMap = new java.util.concurrent.ConcurrentHashMap<>();
    static { dslParserMap.put("default_dsl_parser", new MerakDSLParser()); }
    public static void registerDSLParser(String dslParserType, DSLParser dslParser) {
        dslParserMap.put(dslParserType, dslParser);
    }
    public static DSLParser create(MerakJob job) {
        DSLParser parser = dslParserMap.get(job.getDslParserType());
        if (parser == null) throw new IllegalArgumentException("Unknown DSL parser: " + job.getDslParserType());
        return parser;
    }
}

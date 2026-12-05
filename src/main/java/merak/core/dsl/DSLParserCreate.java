package merak.core.dsl;

import merak.api.MerakJob;
import java.util.Map;
import merak.internal.CompilationExtension;

public class DSLParserCreate {
    private static final Map<String, CompilationExtension<DSLParser>> dslParserMap =
            new java.util.concurrent.ConcurrentHashMap<>();

    static {
        dslParserMap.put("default_dsl_parser", CompilationExtension.factory(MerakDSLParser::new));
    }

    public static void registerDSLParser(String dslParserType, DSLParser dslParser) {
        merak.internal.ExtensionScope.requireGlobalMutation();
        dslParserMap.put(
                merak.internal.TaskMetadata.requireName(dslParserType),
                CompilationExtension.singleton(dslParser));
    }

    public static void registerFactory(
            String name, java.util.function.Supplier<? extends DSLParser> factory) {
        merak.internal.ExtensionScope.requireGlobalMutation();
        dslParserMap.put(
                merak.internal.TaskMetadata.requireName(name),
                CompilationExtension.factory(factory));
    }

    public static Map<String, CompilationExtension<DSLParser>> snapshot() {
        return Map.copyOf(dslParserMap);
    }

    public static boolean isRegistered(String name) {
        var registry = merak.internal.ExtensionScope.current();
        return registry == null
                ? name != null && dslParserMap.containsKey(name)
                : registry.hasParser(name);
    }

    public static DSLParser create(MerakJob job) {
        var registry = merak.internal.ExtensionScope.current();
        if (registry != null) return registry.parser(job.getDslParserType());
        var parser = dslParserMap.get(job.getDslParserType());
        if (parser == null)
            throw new IllegalArgumentException("Unknown DSL parser: " + job.getDslParserType());
        return parser.instance();
    }
}

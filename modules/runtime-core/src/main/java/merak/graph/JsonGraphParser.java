package merak.graph;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.core.util.JsonParserDelegate;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Objects;
import merak.api.Values;

/**
 * Strict JSON frontend for {@link GraphDocumentCompiler}. Only decodes JSON text under strict
 * Jackson token/number/duplicate-key constraints and delegates all graph IR compilation to the
 * format-neutral {@link GraphDocumentCompiler}.
 */
public final class JsonGraphParser implements GraphDocumentCodec {
    private static final GraphDocumentCodec CODEC = new Codec();

    private final ObjectMapper mapper;
    private final Limits limits;
    private final GraphDocumentCompiler compiler;

    @lombok.Builder(toBuilder = true)
    public record Limits(
            int maxDocumentBytes,
            int maxNodes,
            int maxEdges,
            int maxTasks,
            int maxTasksPerNode,
            int maxDepth,
            int maxStringLength,
            int maxNumberLength,
            int maxIdentifierLength,
            int maxBindings) {

        public static class LimitsBuilder {
            private int maxBindings = 100_000;
        }

        public Limits {
            if (maxDocumentBytes < 1
                    || maxNodes < 1
                    || maxEdges < 0
                    || maxTasks < 1
                    || maxTasksPerNode < 1
                    || maxDepth < 1
                    || maxStringLength < 1
                    || maxNumberLength < 1
                    || maxIdentifierLength < 1
                    || maxBindings < 0) {
                throw new IllegalArgumentException(
                        "JSON limits must be positive (edge limit may be zero)");
            }
        }

        public static Limits defaults() {
            return from(GraphCompilerLimits.defaults());
        }

        public GraphCompilerLimits toCompilerLimits() {
            return new GraphCompilerLimits(
                    maxDocumentBytes,
                    maxNodes,
                    maxEdges,
                    maxTasks,
                    maxTasksPerNode,
                    maxDepth,
                    maxStringLength,
                    maxNumberLength,
                    maxIdentifierLength,
                    maxBindings);
        }

        public static Limits from(GraphCompilerLimits limits) {
            Objects.requireNonNull(limits, "limits");
            return new Limits(
                    limits.maxDocumentBytes(),
                    limits.maxNodes(),
                    limits.maxEdges(),
                    limits.maxTasks(),
                    limits.maxTasksPerNode(),
                    limits.maxDepth(),
                    limits.maxStringLength(),
                    limits.maxNumberLength(),
                    limits.maxIdentifierLength(),
                    limits.maxBindings());
        }
    }

    /** Returns a stateless JSON {@link GraphDocumentCodec} for use with {@link GraphDocumentCompiler}, {@link GraphDocument}, and {@link GraphPatch}. */
    public static GraphDocumentCodec codec() {
        return CODEC;
    }

    public JsonGraphParser(TaskRegistry registry) {
        this(registry, Limits.defaults());
    }

    public JsonGraphParser(TaskRegistry registry, Limits limits) {
        this(registry, limits, null);
    }

    public JsonGraphParser(TaskRegistry registry, Limits limits, GraphRegistry graphRegistry) {
        this(registry, limits, graphRegistry, null);
    }

    JsonGraphParser(
            TaskRegistry registry,
            Limits limits,
            GraphRegistry graphRegistry,
            GraphEvolutionPolicy inheritedEvolution) {
        Objects.requireNonNull(registry, "registry");
        this.limits = Objects.requireNonNull(limits, "limits");
        this.compiler =
                new GraphDocumentCompiler(
                        registry, limits.toCompilerLimits(), graphRegistry, inheritedEvolution);
        this.mapper = createMapper(limits.toCompilerLimits());
    }

    private static ObjectMapper createMapper(GraphCompilerLimits limits) {
        var constraints =
                StreamReadConstraints.builder()
                        .maxDocumentLength(limits.maxDocumentBytes())
                        .maxNestingDepth(limits.maxDepth())
                        .maxStringLength(limits.maxStringLength())
                        .maxNameLength(limits.maxStringLength())
                        .maxNumberLength(limits.maxNumberLength())
                        .build();
        var factory = JsonFactory.builder().streamReadConstraints(constraints).build();
        return JsonMapper.builder(factory)
                .enable(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
                .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                .build();
    }

    private static final class NumericParser extends JsonParserDelegate {
        NumericParser(JsonParser parser) {
            super(parser);
        }

        @Override
        public double getDoubleValue() throws java.io.IOException {
            double number = super.getDoubleValue();
            if (!Double.isFinite(number)
                    || (number == 0 && super.getDecimalValue().signum() != 0)) {
                throw GraphDocumentCompiler.error(
                        JsonPointer.forPath(getParsingContext(), false),
                        "Floating value is outside the finite Double range");
            }
            return number;
        }
    }

    @Override
    public String formatName() {
        return "json";
    }

    @Override
    public Values decodeGraphValues(String source, GraphCompilerLimits codecLimits) {
        Objects.requireNonNull(codecLimits, "limits");
        return readValues(source, createMapper(codecLimits), codecLimits);
    }

    public ActorAgentGraph parse(String json) {
        return compiler.compileParsedTree(readJson(json, mapper, limits.toCompilerLimits()));
    }

    /** Compiles an already frozen data document without converting configuration number types. */
    public ActorAgentGraph parseDocument(Values definition) {
        return compiler.compile(definition);
    }

    Values readValues(String json) {
        return readValues(json, mapper, limits.toCompilerLimits());
    }

    private static Values readValues(String json, ObjectMapper mapper, GraphCompilerLimits limits) {
        var root = readJson(json, mapper, limits);
        if (!root.isObject())
            throw GraphDocumentCompiler.error(JsonPointer.empty(), "Expected an object");
        return merak.internal.JsonConfiguration.freeze(
                Values.copyOf(
                        mapper.convertValue(root, new TypeReference<Map<String, Object>>() {})));
    }

    private static JsonNode readJson(String json, ObjectMapper mapper, GraphCompilerLimits limits) {
        Objects.requireNonNull(json, "json");
        if (json.length() > limits.maxDocumentBytes()
                || json.getBytes(StandardCharsets.UTF_8).length > limits.maxDocumentBytes()) {
            throw GraphDocumentCompiler.limit(
                    JsonPointer.empty(), "Document exceeds UTF-8 byte limit");
        }
        try (var stream = new NumericParser(mapper.getFactory().createParser(json))) {
            JsonNode root = mapper.readTree(stream);
            if (root == null)
                throw GraphDocumentCompiler.error(JsonPointer.empty(), "Expected a JSON document");
            return root;
        } catch (JsonProcessingException failure) {
            var location = failure.getLocation();
            String position =
                    location == null
                            ? ""
                            : " at line "
                                    + location.getLineNr()
                                    + ", column "
                                    + location.getColumnNr();
            if (failure instanceof com.fasterxml.jackson.core.exc.StreamConstraintsException)
                throw GraphDocumentCompiler.limit(
                        JsonPointer.empty(), "Parser limit exceeded" + position);
            throw GraphDocumentCompiler.error(
                    JsonPointer.empty(), "Invalid JSON or parser limit exceeded" + position);
        } catch (java.io.IOException failure) {
            throw GraphDocumentCompiler.error(JsonPointer.empty(), "Cannot read JSON document");
        }
    }

    private static final class Codec implements GraphDocumentCodec {
        @Override
        public String formatName() {
            return "json";
        }

        @Override
        public Values decodeGraphValues(String source, GraphCompilerLimits limits) {
            Objects.requireNonNull(limits, "limits");
            return readValues(source, createMapper(limits), limits);
        }

        @Override
        public GraphDocument decodeDocument(String source, GraphCompilerLimits limits) {
            return GraphDocument.fromValues(decodeEnvelopeValues(source, limits));
        }
    }
}

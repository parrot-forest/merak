package merak.graph;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.OutputFormat;
import com.networknt.schema.SchemaLocation;
import com.networknt.schema.SchemaValidatorsConfig;
import com.networknt.schema.SpecVersion;
import merak.api.Values;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Objects;

/** 冻结的JSON Schema 2020-12配置合同；外部schema加载明确禁用。 */
public final class ConfigurationSchema {
    private static final String DIALECT = "https://json-schema.org/draft/2020-12/schema";
    private static final ObjectMapper MAPPER =
            JsonMapper.builder(
                            JsonFactory.builder()
                                    .streamReadConstraints(
                                            StreamReadConstraints.builder()
                                                    .maxDocumentLength(65_536)
                                                    .maxNestingDepth(64)
                                                    .maxStringLength(65_536)
                                                    .maxNumberLength(128)
                                                    .build())
                                    .build())
                    .enable(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
                    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .build();
    private static final SchemaValidatorsConfig OPTIONS =
            SchemaValidatorsConfig.builder().formatAssertionsEnabled(true).build();
    private static final JsonSchemaFactory FACTORY =
            JsonSchemaFactory.getInstance(
                    SpecVersion.VersionFlag.V202012,
                    builder ->
                            builder.metaSchemas(
                                            schemas ->
                                                    schemas.replaceAll(
                                                            (iri, schema) ->
                                                                    merak.internal
                                                                            .SchemaReferenceGuard
                                                                            .metaSchema(schema)))
                                    .enableSchemaCache(false)
                                    .schemaLoaders(
                                            loaders ->
                                                    loaders.add(
                                                            iri -> {
                                                                String location = iri.toString();
                                                                if (location.startsWith(
                                                                        "classpath:draft/2020-12/"))
                                                                    return new com.networknt.schema
                                                                                    .resource
                                                                                    .ClasspathSchemaLoader()
                                                                            .getSchema(iri);
                                                                throw new IllegalArgumentException(
                                                                        "External schema loading is disabled");
                                                            })));
    private static final com.networknt.schema.JsonSchema META =
            FACTORY.getSchema(SchemaLocation.of(DIALECT), OPTIONS);
    private static final ConfigurationSchema ANY_OBJECT = of("{\"type\":\"object\"}");
    private final String json, sha256;
    private final com.networknt.schema.JsonSchema compiled;

    private ConfigurationSchema(JsonNode definition) {
        compiled = FACTORY.getSchema(definition, OPTIONS);
        compiled.initializeValidators();
        json = canonical(definition).toString();
        try {
            sha256 =
                    HexFormat.of()
                            .formatHex(
                                    MessageDigest.getInstance("SHA-256")
                                            .digest(json.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException failure) {
            throw new IllegalStateException(failure);
        }
    }

    public static ConfigurationSchema anyObject() {
        return ANY_OBJECT;
    }

    public static ConfigurationSchema of(String json) {
        Objects.requireNonNull(json, "schema");
        if (json.length() > 65_536 || json.getBytes(StandardCharsets.UTF_8).length > 65_536)
            throw new IllegalArgumentException("Schema byte limit exceeded");
        try {
            JsonNode definition = MAPPER.readTree(json);
            if (definition == null || (!definition.isObject() && !definition.isBoolean()))
                throw new IllegalArgumentException("Expected an object or boolean schema");
            if (!META.validate(definition, OutputFormat.BOOLEAN))
                throw new IllegalArgumentException("Invalid configuration schema");
            validateDialect(definition);
            return new ConfigurationSchema(definition);
        } catch (java.io.IOException | RuntimeException | StackOverflowError failure) {
            throw new IllegalArgumentException("Invalid or unsupported configuration schema");
        }
    }

    private static void validateDialect(JsonNode node) {
        if (node.isObject()) {
            var dialect = node.get("$schema");
            if (dialect != null && (!dialect.isTextual() || !DIALECT.equals(dialect.textValue())))
                throw new IllegalArgumentException("Only JSON Schema 2020-12 is supported");
        }
    }

    private static JsonNode canonical(JsonNode node) {
        if (node.isObject()) {
            var result = MAPPER.createObjectNode();
            var names = new java.util.TreeSet<String>();
            node.fieldNames().forEachRemaining(names::add);
            names.forEach(name -> result.set(name, canonical(node.get(name))));
            return result;
        }
        if (node.isArray()) {
            var result = MAPPER.createArrayNode();
            node.forEach(child -> result.add(canonical(child)));
            return result;
        }
        return node;
    }

    public Values validateAndFreeze(Values configuration) {
        Values frozen = merak.internal.JsonConfiguration.freeze(configuration);
        JsonNode data = MAPPER.valueToTree(frozen.asMap());
        try {
            if (!compiled.validate(data, OutputFormat.BOOLEAN))
                throw new IllegalArgumentException("Task configuration does not match schema");
        } catch (StackOverflowError failure) {
            throw new IllegalArgumentException("Schema evaluation depth limit exceeded");
        }
        return frozen;
    }

    public String json() {
        return json;
    }

    public String sha256() {
        return sha256;
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof ConfigurationSchema schema && json.equals(schema.json);
    }

    @Override
    public int hashCode() {
        return json.hashCode();
    }

    @Override
    public String toString() {
        return "ConfigurationSchema{sha256=" + sha256 + '}';
    }
}

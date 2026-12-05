package merak.internal;

import com.fasterxml.jackson.databind.JsonNode;
import com.networknt.schema.ExecutionContext;
import com.networknt.schema.JsonMetaSchema;
import com.networknt.schema.JsonNodePath;
import com.networknt.schema.JsonSchema;
import com.networknt.schema.JsonValidator;
import com.networknt.schema.Keyword;
import com.networknt.schema.SchemaLocation;
import com.networknt.schema.ValidationContext;
import com.networknt.schema.ValidationMessage;
import com.networknt.schema.Vocabularies;
import com.networknt.schema.Vocabulary;
import java.util.HashSet;
import java.util.Set;
import java.util.function.Supplier;

/** 只为库的引用求值增加每次校验的有界栈，所有schema语义仍委托原校验器。 */
public final class SchemaReferenceGuard {
    private static final String KEY = SchemaReferenceGuard.class.getName();

    private record Frame(SchemaLocation schema, JsonNodePath instance) {}

    private SchemaReferenceGuard() {}

    public static JsonMetaSchema metaSchema(JsonMetaSchema original) {
        return JsonMetaSchema.builder(original)
                .vocabularyFactory(
                        iri -> {
                            Vocabulary vocabulary = Vocabularies.getVocabulary(iri);
                            if (vocabulary == null) return null;
                            Keyword[] keywords =
                                    vocabulary.getKeywords().stream()
                                            .map(
                                                    keyword ->
                                                            keyword.getValue().equals("$ref")
                                                                            || keyword.getValue()
                                                                                    .equals(
                                                                                            "$dynamicRef")
                                                                    ? guarded(keyword)
                                                                    : keyword)
                                            .toArray(Keyword[]::new);
                            return new Vocabulary(iri, keywords);
                        })
                .build();
    }

    private static Keyword guarded(Keyword original) {
        return new Keyword() {
            @Override
            public String getValue() {
                return original.getValue();
            }

            @Override
            public JsonValidator newValidator(
                    SchemaLocation location,
                    JsonNodePath path,
                    JsonNode node,
                    JsonSchema parent,
                    ValidationContext context)
                    throws Exception {
                return new Guarded(original.newValidator(location, path, node, parent, context));
            }
        };
    }

    private record Guarded(JsonValidator delegate) implements JsonValidator {
        private Set<ValidationMessage> evaluate(
                ExecutionContext context,
                JsonNodePath path,
                Supplier<Set<ValidationMessage>> action) {
            @SuppressWarnings("unchecked")
            Set<Frame> active =
                    (Set<Frame>)
                            context.getCollectorContext()
                                    .getCollectorMap()
                                    .computeIfAbsent(KEY, key -> new HashSet<Frame>());
            Frame frame = new Frame(delegate.getSchemaLocation(), path);
            if (active.size() >= 64 || !active.add(frame))
                throw new IllegalArgumentException(
                        "Non-productive or excessively deep schema reference");
            try {
                return action.get();
            } finally {
                active.remove(frame);
            }
        }

        @Override
        public Set<ValidationMessage> validate(
                ExecutionContext context, JsonNode node, JsonNode root, JsonNodePath path) {
            return evaluate(context, path, () -> delegate.validate(context, node, root, path));
        }

        @Override
        public Set<ValidationMessage> walk(
                ExecutionContext context,
                JsonNode node,
                JsonNode root,
                JsonNodePath path,
                boolean validate) {
            return evaluate(
                    context, path, () -> delegate.walk(context, node, root, path, validate));
        }

        @Override
        public void preloadJsonSchema() {
            delegate.preloadJsonSchema();
        }

        @Override
        public SchemaLocation getSchemaLocation() {
            return delegate.getSchemaLocation();
        }

        @Override
        public JsonNodePath getEvaluationPath() {
            return delegate.getEvaluationPath();
        }

        @Override
        public String getKeyword() {
            return delegate.getKeyword();
        }
    }
}

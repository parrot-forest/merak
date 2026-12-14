package merak.scheme;

import java.util.Objects;
import merak.graph.ConfigurationSchema;
import merak.graph.TaskDescriptor;
import merak.graph.TaskReference;
import merak.graph.TaskRegistry;

/**
 * Registers the versioned {@code scheme.eval} v{@code 1} task into a {@link TaskRegistry} so
 * Scheme-defined {@link merak.graph.GraphDocument}, {@link merak.graph.GraphPatch}, and durable
 * {@link merak.store.JdbcRunStore} graphs can embed inline Scheme source or {@code scheme-ast}
 * tasks alongside ordinary Java versioned tasks.
 */
public final class SchemeTaskRegistry {
  public static final String SCHEME_EVAL_TYPE = "scheme.eval";
  public static final String SCHEME_EVAL_VERSION = "1";
  public static final TaskReference SCHEME_EVAL_REF =
      new TaskReference(SCHEME_EVAL_TYPE, SCHEME_EVAL_VERSION);

  private static final String CONFIG_SCHEMA_JSON =
      """
      {
        "type": "object",
        "properties": {
          "source": { "type": "string", "minLength": 1 },
          "name": { "type": "string", "minLength": 1 }
        },
        "required": ["source"],
        "additionalProperties": false
      }
      """;

  public static final TaskDescriptor SCHEME_EVAL_DESCRIPTOR =
      new TaskDescriptor(
          SCHEME_EVAL_REF,
          ConfigurationSchema.of(CONFIG_SCHEMA_JSON),
          TaskDescriptor.Effect.PURE,
          TaskDescriptor.Recovery.REPLAY_SAFE,
          TaskDescriptor.StopContract.NONE);

  private SchemeTaskRegistry() {}

  /** Registers {@code scheme.eval} v{@code 1} into {@code registry} backed by {@code pool}. */
  public static TaskRegistry registerSchemeEval(TaskRegistry registry, SchemeExecutionPool pool) {
    Objects.requireNonNull(registry, "registry");
    Objects.requireNonNull(pool, "pool");
    return registry.registerVersion(
        SCHEME_EVAL_DESCRIPTOR,
        config -> {
          String source = config.require("source", String.class);
          String name = config.get("name", String.class).orElse("inline.ss");
          return new SchemeTask(name, source, pool);
        });
  }
}

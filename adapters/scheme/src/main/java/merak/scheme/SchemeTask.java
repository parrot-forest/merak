package merak.scheme;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import merak.api.CancellationRegistration;
import merak.api.FanOutItem;
import merak.api.FanOutRequest;
import merak.api.LoopRequest;
import merak.api.MerakTaskContext;
import merak.api.Task;
import merak.api.Values;
import merak.api.WaitRequest;
import merak.graph.ConfigurationSchema;
import parrot.lang.scheme.Value;

/**
 * Merak {@link Task} executing a Scheme node script via {@code (execute-node ctx inputs)}.
 *
 * <p>Supports structured control directives in the returned Scheme alist in addition to standard
 * node outputs:
 * <ul>
 *   <li>{@code __result__}: alist written via {@link MerakTaskContext#setResult(String, Object)}</li>
 *   <li>{@code __branches__}: list of branch port names passed to {@link MerakTaskContext#selectBranches}</li>
 *   <li>{@code __fanOut__}: {@code ((definition . "name") (items . (((key . "k") (input . (...))) ...)))}</li>
 *   <li>{@code __loop__}: {@code ((definition . "name") (initialState . (...)))}</li>
 *   <li>{@code __eventWait__}: {@code ((key . "k") (timeoutMs . 5000) (metadata . (...)))}</li>
 * </ul>
 */
public final class SchemeTask implements Task {
  public static final String ENTRY_FUNCTION = "execute-node";
  public static final String DEPTH_PARAM = "_merakSchemeDepth";

  public static final String KEY_RESULT = "__result__";
  public static final String KEY_BRANCHES = "__branches__";
  public static final String KEY_FAN_OUT = "__fanOut__";
  public static final String KEY_LOOP = "__loop__";
  public static final String KEY_EVENT_WAIT = "__eventWait__";

  private final String sourceName;
  private final String source;
  private final SchemeExecutionPool pool;
  private final Duration timeout;

  public SchemeTask(String sourceName, String source, SchemeExecutionPool pool) {
    this(sourceName, source, pool, Duration.ofSeconds(10));
  }

  public SchemeTask(String sourceName, String source, SchemeExecutionPool pool, Duration timeout) {
    this.sourceName = Objects.requireNonNull(sourceName, "sourceName");
    this.source = Objects.requireNonNull(source, "source");
    this.pool = Objects.requireNonNull(pool, "pool");
    this.timeout = Objects.requireNonNull(timeout, "timeout");
  }

  @Override
  public void execute(MerakTaskContext context) throws Exception {
    context.checkCancelled();
    Map<String, Object> params = context.parameters().asMap();
    int depth = 1;
    Object rawDepth = params.get(DEPTH_PARAM);
    if (rawDepth instanceof Number n) depth = n.intValue() + 1;

    Map<String, Object> ctxMap = new LinkedHashMap<>();
    ctxMap.put("node-id", context.nodeId());
    ctxMap.put("depth", depth);
    ctxMap.put(DEPTH_PARAM, depth);
    ctxMap.put("parameters", params);

    Map<String, Object> inputsMap = new LinkedHashMap<>(params);
    Map<String, Object> byPred = new LinkedHashMap<>();
    for (Map.Entry<String, Values> entry : context.inputs().entrySet()) {
      Map<String, Object> predMap = entry.getValue().asMap();
      byPred.put(entry.getKey(), predMap);
      inputsMap.putAll(predMap);
    }
    Map<String, Object> boundMap = context.boundInputs().asMap();
    if (!boundMap.isEmpty()) {
      inputsMap.putAll(boundMap);
      inputsMap.put("bound", boundMap);
    }
    inputsMap.put("predecessors", byPred);
    inputsMap.put(DEPTH_PARAM, depth);

    AtomicBoolean cancelled = new AtomicBoolean(context.isCancelled());
    CancellationRegistration registration = null;
    try {
      registration = context.onCancellation(() -> cancelled.set(true));
    } catch (UnsupportedOperationException ignored) {
    }

    Value result;
    try {
      result =
          pool.invoke(
              sourceName,
              source,
              ENTRY_FUNCTION,
              List.of(SchemeValueCodec.toScheme(ctxMap), SchemeValueCodec.toScheme(inputsMap)),
              depth,
              timeout,
              cancelled);
    } finally {
      if (registration != null) {
        registration.close();
      }
    }

    if (result != null && result != Value.UNSPECIFIED && result != Value.NIL) {
      Map<String, Object> outputMap = SchemeValueCodec.toMap(result);
      applyOutputsAndControls(context, outputMap);
    }
  }

  @SuppressWarnings("unchecked")
  private static void applyOutputsAndControls(
      MerakTaskContext context, Map<String, Object> outputMap) {
    for (Map.Entry<String, Object> entry : outputMap.entrySet()) {
      String key = entry.getKey();
      Object val = entry.getValue();
      if (val == null) continue;
      switch (key) {
        case KEY_RESULT -> {
          if (!(val instanceof Map<?, ?> resMap)) {
            throw new IllegalArgumentException(KEY_RESULT + " must be an alist");
          }
          resMap.forEach(
              (rk, rv) -> {
                if (rk != null && rv != null) {
                  context.setResult(String.valueOf(rk), rv);
                }
              });
        }
        case KEY_BRANCHES -> {
          if (!(val instanceof List<?> branchList)) {
            throw new IllegalArgumentException(KEY_BRANCHES + " must be a list of branch names");
          }
          Set<String> branches = new LinkedHashSet<>();
          for (Object b : branchList) {
            if (b != null) branches.add(String.valueOf(b));
          }
          context.selectBranches(branches);
        }
        case KEY_FAN_OUT -> {
          if (!(val instanceof Map<?, ?> foMap)) {
            throw new IllegalArgumentException(KEY_FAN_OUT + " must be an alist");
          }
          String defName = String.valueOf(Objects.requireNonNull(foMap.get("definition"), "fanOut.definition"));
          Object rawItems = foMap.get("items");
          if (!(rawItems instanceof List<?> itemList)) {
            throw new IllegalArgumentException("fanOut.items must be a list");
          }
          List<FanOutItem> items = new ArrayList<>(itemList.size());
          int idx = 0;
          for (Object itemObj : itemList) {
            idx++;
            if (!(itemObj instanceof Map<?, ?> im)) {
              throw new IllegalArgumentException("Each fanOut item must be an alist");
            }
            String itemKey = im.get("key") != null ? String.valueOf(im.get("key")) : "item_" + idx;
            Map<String, Object> itemInput =
                im.get("input") instanceof Map<?, ?> inMap
                    ? stripNulls((Map<String, Object>) inMap)
                    : Map.of();
            items.add(new FanOutItem(itemKey, Values.copyOf(itemInput)));
          }
          context.requestFanOut(new FanOutRequest(defName, items));
        }
        case KEY_LOOP -> {
          if (!(val instanceof Map<?, ?> loopMap)) {
            throw new IllegalArgumentException(KEY_LOOP + " must be an alist");
          }
          String defName = String.valueOf(Objects.requireNonNull(loopMap.get("definition"), "loop.definition"));
          Map<String, Object> initState =
              loopMap.get("initialState") instanceof Map<?, ?> sm
                  ? stripNulls((Map<String, Object>) sm)
                  : Map.of();
          Optional<Values> completed =
              loopMap.get("completedOutput") instanceof Map<?, ?> cm
                  ? Optional.of(Values.copyOf(stripNulls((Map<String, Object>) cm)))
                  : Optional.empty();
          context.requestLoop(new LoopRequest(defName, Values.copyOf(initState), completed));
        }
        case KEY_EVENT_WAIT -> {
          if (!(val instanceof Map<?, ?> waitMap)) {
            throw new IllegalArgumentException(KEY_EVENT_WAIT + " must be an alist");
          }
          String waitKey = String.valueOf(Objects.requireNonNull(waitMap.get("key"), "eventWait.key"));
          long timeoutMs =
              waitMap.get("timeoutMs") instanceof Number n ? n.longValue() : 30_000L;
          int maxBytes =
              waitMap.get("maxEventBytes") instanceof Number n ? n.intValue() : 65_536;
          Map<String, Object> meta =
              waitMap.get("metadata") instanceof Map<?, ?> mm
                  ? stripNulls((Map<String, Object>) mm)
                  : Map.of();
          context.requestEventWait(
              new WaitRequest(
                  waitKey,
                  Values.copyOf(meta),
                  ConfigurationSchema.anyObject(),
                  Duration.ofMillis(Math.max(1L, timeoutMs)),
                  maxBytes));
        }
        default -> context.setOutput(key, val);
      }
    }
  }

  private static Map<String, Object> stripNulls(Map<String, Object> raw) {
    Map<String, Object> out = new LinkedHashMap<>();
    raw.forEach(
        (k, v) -> {
          if (k != null && v != null) out.put(k, v);
        });
    return out;
  }
}

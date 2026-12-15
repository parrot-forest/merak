package merak.parrot;

import akka.actor.typed.Behavior;
import akka.actor.typed.PostStop;
import akka.actor.typed.javadsl.Behaviors;
import com.fasterxml.jackson.databind.JsonNode;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.EnumSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import merak.scheme.SchemeGraphConfigLoader;
import merak.scheme.SchemeValueCodec;
import parrot.lang.scheme.Engine;
import parrot.lang.scheme.EngineSecurityPolicy;
import parrot.lang.scheme.Printer;
import parrot.lang.scheme.Reader;
import parrot.lang.scheme.ResourceLimits;
import parrot.lang.scheme.Source;
import parrot.lang.scheme.Value;
import parrot.protocol.jvm.BridgeActor;
import parrot.protocol.jvm.ComponentContext;
import parrot.protocol.jvm.ComponentSpi;

/**
 * Parrot JVM {@link ComponentSpi} ({@code /user/merak-eval}) for safe remote execution of
 * transmitted Scheme programs under configurable {@link EngineSecurityPolicy} whitelists.
 *
 * <p>Supports both JSON ({@code bin:merak.eval.Run#v1}) and S-Expr Datum
 * ({@code bin:merak.eval.Run#v1+datum}), enforces strict intersection ceiling clamping, Fail-Closed
 * SHA-256 program hash allowlisting, direct entry procedure application (zero source-string
 * concatenation), bounded worker queueing, {@link PostStop} cleanup, and graceful {@link
 * #parrotDrain()}.
 */
public final class MerakEvalComponent implements ComponentSpi {
  public static final int DEFAULT_QUEUE_CAPACITY = 256;

  private final ThreadPoolExecutor executor;
  private final EngineSecurityPolicy ceilingPolicy;
  private final Optional<Set<String>> allowedHashes;
  private final AtomicInteger inFlight = new AtomicInteger(0);
  private final Object drainLock = new Object();
  private volatile boolean draining = false;
  private CompletableFuture<Void> drainFuture;

  public MerakEvalComponent() {
    this(EngineSecurityPolicy.restrictedPure(), Set.of(), 8);
  }

  public MerakEvalComponent(EngineSecurityPolicy ceilingPolicy, Set<String> allowedHashes, int workerThreads) {
    this(
        ceilingPolicy,
        (allowedHashes == null || allowedHashes.isEmpty())
            ? Optional.empty()
            : Optional.of(Set.copyOf(allowedHashes)),
        workerThreads,
        DEFAULT_QUEUE_CAPACITY);
  }

  public MerakEvalComponent(
      EngineSecurityPolicy ceilingPolicy,
      Optional<Set<String>> allowedHashes,
      int workerThreads,
      int queueCapacity) {
    this.ceilingPolicy = ceilingPolicy == null ? EngineSecurityPolicy.restrictedPure() : ceilingPolicy;
    this.allowedHashes = allowedHashes == null ? Optional.empty() : allowedHashes.map(Set::copyOf);
    int maxWorkers = Math.max(1, workerThreads);
    int cap = Math.max(1, queueCapacity);
    AtomicInteger seq = new AtomicInteger(1);
    this.executor =
        new ThreadPoolExecutor(
            maxWorkers,
            maxWorkers,
            60L,
            TimeUnit.SECONDS,
            new ArrayBlockingQueue<>(cap),
            r -> {
              Thread t = new Thread(r, "merak-eval-worker-" + seq.getAndIncrement());
              t.setDaemon(true);
              return t;
            },
            new ThreadPoolExecutor.AbortPolicy());
    this.executor.allowCoreThreadTimeOut(true);
  }

  @Override
  public Behavior<Object> behavior(ComponentContext ctx) {
    Optional<Set<String>> cfgHashes =
        MerakWireCodec.parseOptionalAllowList(ctx.configJava().orElse(null), "allowedProgramHashes");
    Optional<Set<String>> effectiveHashes = cfgHashes.isPresent() ? cfgHashes : allowedHashes;

    return Behaviors.setup(
        actorCtx ->
            Behaviors.receive(Object.class)
                .onMessage(
                    Object.class,
                    msg -> {
                      if (msg instanceof BridgeActor.BridgeAsk ask) {
                        submitEval(effectiveHashes, ask.typeKey(), ask.payload())
                            .whenComplete(
                                (reply, err) -> {
                                  if (err == null) {
                                    ask.replyTo()
                                        .tell(new BridgeActor.BridgeReplyOk(reply.typeKey(), reply.payload()));
                                  } else {
                                    MerakWireCodec.WireError wire = mapEvalError(err);
                                    ask.replyTo()
                                        .tell(new BridgeActor.BridgeReplyErr(wire.code(), wire.detailJson()));
                                  }
                                });
                      }
                      return Behaviors.same();
                    })
                .onSignal(
                    PostStop.class,
                    sig -> {
                      executor.shutdownNow();
                      return Behaviors.same();
                    })
                .build());
  }

  private record EvalReply(String typeKey, byte[] payload) {}

  private CompletableFuture<EvalReply> submitEval(
      Optional<Set<String>> hashWhitelist, String typeKey, byte[] payload) {
    boolean isDatum = MerakWireCodec.isDatumTypeKey(typeKey);
    String baseType = MerakWireCodec.stripDatumSuffix(typeKey);
    if (!MerakWireCodec.TYPE_EVAL_RUN.equals(baseType)) {
      return CompletableFuture.failedFuture(
          new MerakWireCodec.WireError(
              MerakWireCodec.CODE_BAD_REQUEST, "merak.bad-request", false, "Unsupported typeKey: " + typeKey));
    }
    synchronized (drainLock) {
      if (draining) {
        return CompletableFuture.failedFuture(
            new MerakWireCodec.WireError(
                MerakWireCodec.CODE_INTERNAL, "merak.draining", true, "MerakEvalComponent is draining"));
      }
      inFlight.incrementAndGet();
    }
    try {
      return CompletableFuture.supplyAsync(() -> executeEval(hashWhitelist, isDatum, payload), executor)
          .whenComplete((ok, err) -> onComplete());
    } catch (RejectedExecutionException full) {
      onComplete();
      return CompletableFuture.failedFuture(
          new MerakWireCodec.WireError(
              MerakWireCodec.CODE_BUDGET, "merak.eval.overloaded", true, "Eval worker queue is full"));
    } catch (Throwable err) {
      onComplete();
      return CompletableFuture.failedFuture(err);
    }
  }

  private EvalReply executeEval(Optional<Set<String>> hashWhitelist, boolean isDatum, byte[] payload) {
    if (payload == null || payload.length > MerakWireCodec.MAX_PAYLOAD_BYTES) {
      throw new MerakWireCodec.WireError(
          MerakWireCodec.CODE_BAD_REQUEST, "merak.bad-request", false, "Payload missing or exceeds 1 MiB");
    }

    String requestedProfile;
    String programSource;
    String entryFn;
    Value inputValue;
    Long requestedTimeoutMs;

    if (isDatum) {
      String text = new String(payload, StandardCharsets.UTF_8);
      Value datum = Reader.readDatum("merak-eval", text, EngineSecurityPolicy.dataOnly().resourceLimits());
      Map<String, Value> raw = toRawAlist(datum);
      requestedProfile = raw.containsKey("profile") ? SchemeValueCodec.asKey(raw.get("profile")) : "L1-COMPUTE";
      Value progVal = raw.get("program");
      if (progVal instanceof Value.Str s) programSource = s.text();
      else if (progVal instanceof Value.Pair) programSource = SchemeGraphConfigLoader.renderAstForms(progVal);
      else throw new MerakWireCodec.WireError(MerakWireCodec.CODE_BAD_REQUEST, "merak.bad-request", false, "Missing program");
      entryFn = raw.containsKey("entry") ? SchemeValueCodec.asKey(raw.get("entry")) : null;
      inputValue = raw.get("input");
      requestedTimeoutMs = raw.get("timeoutMs") instanceof Value.Int i ? i.value.longValue() : null;
    } else {
      MerakWireCodec.RequestEnvelope env = MerakWireCodec.parseEnvelope(false, payload);
      JsonNode body = env.body();
      requestedProfile = MerakWireCodec.textOrNull(body, "profile");
      if (requestedProfile == null) requestedProfile = "L1-COMPUTE";
      programSource = MerakWireCodec.requireText(body, "program");
      entryFn = MerakWireCodec.textOrNull(body, "entry");
      inputValue = body.has("input")
          ? SchemeValueCodec.toScheme(MerakWireCodec.MAPPER.convertValue(body.get("input"), Object.class))
          : null;
      requestedTimeoutMs = body.hasNonNull("timeoutMs") ? body.get("timeoutMs").asLong() : null;
    }

    EngineSecurityPolicy effectivePolicy = clampPolicy(requestedProfile, requestedTimeoutMs);

    if (hashWhitelist.isPresent()) {
      String hash = sha256Hex(programSource);
      if (!hashWhitelist.get().contains(hash)) {
        throw new MerakWireCodec.WireError(
            MerakWireCodec.CODE_FORBIDDEN, "merak.eval.hash-denied", false, "Program hash not in allowlist: " + hash);
      }
    }

    long t0 = System.nanoTime();
    Engine.Result res;
    if (entryFn != null && !entryFn.isBlank()) {
      if (!isSafeIdentifier(entryFn)) {
        throw new MerakWireCodec.WireError(
            MerakWireCodec.CODE_BAD_REQUEST, "merak.bad-request", false, "Invalid entry identifier: " + entryFn);
      }
      Value arg = inputValue == null ? Value.NIL : inputValue;
      res =
          Engine.evaluateAndApplyRestricted(
              "remote-eval.ss", programSource, entryFn, List.of(arg), effectivePolicy, List.of());
    } else {
      res = Engine.evaluateRestricted("remote-eval.ss", programSource, effectivePolicy);
    }
    long elapsedMs = (System.nanoTime() - t0) / 1_000_000L;

    if (isDatum) {
      Map<String, Object> resp = new LinkedHashMap<>();
      resp.put("ok", true);
      resp.put("result", res.value);
      resp.put("metrics", Map.of(
          "instructions", res.instructions,
          "allocBytes", res.resources.allocationBytes,
          "elapsedMs", elapsedMs));
      byte[] out = Printer.render(SchemeValueCodec.toScheme(resp), false).getBytes(StandardCharsets.UTF_8);
      return new EvalReply(MerakWireCodec.TYPE_EVAL_RESULT + MerakWireCodec.DATUM_SUFFIX, out);
    } else {
      Map<String, Object> resp = new LinkedHashMap<>();
      resp.put("ok", true);
      resp.put("result", SchemeValueCodec.toJava(res.value));
      resp.put("metrics", Map.of(
          "instructions", res.instructions,
          "allocBytes", res.resources.allocationBytes,
          "elapsedMs", elapsedMs));
      return new EvalReply(MerakWireCodec.TYPE_EVAL_RESULT, MerakWireCodec.encodeJson(resp));
    }
  }

  /**
   * Computes the strict intersection / minimum of {@code requestedProfile} and {@code ceilingPolicy}
   * so requesting a lower-rank profile can never relax a stricter custom ceiling's limits, opcodes,
   * libraries, bindings, or wall-clock cap.
   */
  EngineSecurityPolicy clampPolicy(String requestedProfile, Long requestedTimeoutMs) {
    EngineSecurityPolicy requested = switch (requestedProfile.toUpperCase()) {
      case "L1-EXPR" -> EngineSecurityPolicy.restrictedExpr();
      case "L1-COMPUTE", "L1", "RESTRICTED_PURE" -> EngineSecurityPolicy.restrictedPure();
      case "L2", "CAPABILITY_SANDBOX" -> EngineSecurityPolicy.capabilitySandbox(Set.of());
      case "L3", "TRUSTED_HOST" -> EngineSecurityPolicy.trustedHost();
      default -> throw new MerakWireCodec.WireError(
          MerakWireCodec.CODE_BAD_REQUEST, "merak.bad-request", false, "Unknown profile: " + requestedProfile);
    };
    if (rank(requested) > rank(ceilingPolicy)) {
      throw new MerakWireCodec.WireError(
          MerakWireCodec.CODE_FORBIDDEN,
          "merak.eval.profile-denied",
          false,
          "Requested profile " + requestedProfile + " exceeds server ceiling " + ceilingPolicy.mode());
    }
    EngineSecurityPolicy.Mode effectiveMode =
        rank(requested) <= rank(ceilingPolicy) ? requested.mode() : ceilingPolicy.mode();
    EngineSecurityPolicy.Builder builder = EngineSecurityPolicy.builder(effectiveMode);

    // Intersect opcodes
    Set<EngineSecurityPolicy.Opcode> ops = intersectSets(requested.allowedOpcodes(), ceilingPolicy.allowedOpcodes());
    if (ops != null) {
      builder.allowedOpcodes(ops.isEmpty() ? EnumSet.noneOf(EngineSecurityPolicy.Opcode.class) : EnumSet.copyOf(ops));
    } else {
      builder.allowedOpcodes(null);
    }

    // Intersect libraries
    Set<List<String>> libs = intersectSets(requested.allowedLibraries(), ceilingPolicy.allowedLibraries());
    builder.allowedLibraries(libs);

    // Union forbidden bindings
    Set<List<String>> allForbLibs = new LinkedHashSet<>();
    allForbLibs.addAll(requested.forbiddenBindings().keySet());
    allForbLibs.addAll(ceilingPolicy.forbiddenBindings().keySet());
    for (List<String> lib : allForbLibs) {
      Set<String> merged = new LinkedHashSet<>();
      merged.addAll(requested.forbiddenBindings().getOrDefault(lib, Set.of()));
      merged.addAll(ceilingPolicy.forbiddenBindings().getOrDefault(lib, Set.of()));
      builder.forbiddenBindings(lib, merged);
    }

    // Intersect allowed bindings per library
    Set<List<String>> allAllowLibs = new LinkedHashSet<>();
    allAllowLibs.addAll(requested.allowedBindings().keySet());
    allAllowLibs.addAll(ceilingPolicy.allowedBindings().keySet());
    for (List<String> lib : allAllowLibs) {
      Set<String> merged =
          intersectSets(requested.allowedBindings().get(lib), ceilingPolicy.allowedBindings().get(lib));
      if (merged != null) builder.allowedBindings(lib, merged);
    }

    // Strict boolean intersection (AND for permissions, OR for restrictions)
    builder
        .allowDynamicEval(requested.allowDynamicEval() && ceilingPolicy.allowDynamicEval())
        .allowCallCC(requested.allowCallCC() && ceilingPolicy.allowCallCC())
        .allowTopLevelMutation(requested.allowTopLevelMutation() && ceilingPolicy.allowTopLevelMutation())
        .allowUserLibraries(requested.allowUserLibraries() && ceilingPolicy.allowUserLibraries())
        .allowHostIO(requested.allowHostIO() && ceilingPolicy.allowHostIO())
        .requirePureDataResult(requested.requirePureDataResult() || ceilingPolicy.requirePureDataResult());

    // Component-wise min of resource limits & budgets
    ResourceLimits r1 = requested.resourceLimits();
    ResourceLimits r2 = ceilingPolicy.resourceLimits();
    long minAlloc = Math.min(r1.allocationBytes, r2.allocationBytes);
    builder.resourceLimits(
        new ResourceLimits(
            minAlloc,
            Math.min(minAlloc, Math.min(r1.sourceBytes, r2.sourceBytes)),
            Math.min(minAlloc, Math.min(r1.snapshotBytes, r2.snapshotBytes)),
            Math.min(r1.workUnits, r2.workUnits)));

    builder.maxInstructionBudget(
        Math.min(requested.maxInstructionBudget(), ceilingPolicy.maxInstructionBudget()));
    builder.maxAstDepth(Math.min(requested.maxAstDepth(), ceilingPolicy.maxAstDepth()));
    builder.maxCallDepth(Math.min(requested.maxCallDepth(), ceilingPolicy.maxCallDepth()));

    Duration wall =
        requested.maxWallTime().compareTo(ceilingPolicy.maxWallTime()) <= 0
            ? requested.maxWallTime()
            : ceilingPolicy.maxWallTime();
    if (requestedTimeoutMs != null && requestedTimeoutMs > 0) {
      Duration reqTimeout = Duration.ofMillis(requestedTimeoutMs);
      if (reqTimeout.compareTo(wall) < 0) wall = reqTimeout;
    }
    builder.maxWallTime(wall);
    return builder.build();
  }

  private static <T> Set<T> intersectSets(Set<T> a, Set<T> b) {
    if (a == null && b == null) return null;
    if (a == null) return new LinkedHashSet<>(b);
    if (b == null) return new LinkedHashSet<>(a);
    Set<T> out = new LinkedHashSet<>(a);
    out.retainAll(b);
    return out;
  }

  private static int rank(EngineSecurityPolicy policy) {
    if (policy.mode() == EngineSecurityPolicy.Mode.DATA_ONLY) return 0;
    if (policy.mode() == EngineSecurityPolicy.Mode.RESTRICTED_PURE) {
      boolean hasClosure = policy.allowedOpcodes() != null
          && policy.allowedOpcodes().contains(EngineSecurityPolicy.Opcode.CLOSURE);
      return hasClosure ? 2 : 1;
    }
    if (policy.mode() == EngineSecurityPolicy.Mode.CAPABILITY_SANDBOX) return 3;
    return 4;
  }

  private static MerakWireCodec.WireError mapEvalError(Throwable err) {
    Throwable cause = err.getCause() != null ? err.getCause() : err;
    if (cause instanceof MerakWireCodec.WireError wire) return wire;
    if (cause instanceof Source.Error se) {
      return switch (se.code) {
        case "security:opcode-denied" -> new MerakWireCodec.WireError(
            MerakWireCodec.CODE_FORBIDDEN, "merak.eval.opcode-denied", false, se.getMessage());
        case "security:library-denied", "security:eval-denied" -> new MerakWireCodec.WireError(
            MerakWireCodec.CODE_FORBIDDEN, "merak.eval.library-denied", false, se.getMessage());
        case "security:non-data-result" -> new MerakWireCodec.WireError(
            MerakWireCodec.CODE_BAD_REQUEST, "merak.eval.non-data-result", false, se.getMessage());
        case "cancelled" -> new MerakWireCodec.WireError(
            MerakWireCodec.CODE_TIMEOUT, "merak.eval.timeout", true, se.getMessage());
        case "resource", "budget", "restriction" -> new MerakWireCodec.WireError(
            MerakWireCodec.CODE_BUDGET, "merak.eval.budget-exceeded", false, se.getMessage());
        default -> new MerakWireCodec.WireError(
            MerakWireCodec.CODE_BAD_REQUEST, "merak.eval.runtime-error", false, se.getMessage());
      };
    }
    return MerakWireCodec.mapThrowable(err);
  }

  private static Map<String, Value> toRawAlist(Value value) {
    if (value != Value.NIL && !(value instanceof Value.Pair)) {
      throw new MerakWireCodec.WireError(MerakWireCodec.CODE_BAD_REQUEST, "merak.bad-request", false, "Expected alist");
    }
    Map<String, Value> map = new LinkedHashMap<>();
    Value cursor = value;
    while (cursor instanceof Value.Pair pair) {
      if (!(pair.car() instanceof Value.Pair entry)) {
        throw new MerakWireCodec.WireError(MerakWireCodec.CODE_BAD_REQUEST, "merak.bad-request", false, "Expected alist");
      }
      map.put(SchemeValueCodec.asKey(entry.car()), entry.cdr());
      cursor = pair.cdr();
    }
    if (cursor != Value.NIL) {
      throw new MerakWireCodec.WireError(MerakWireCodec.CODE_BAD_REQUEST, "merak.bad-request", false, "Improper alist tail");
    }
    return map;
  }

  private static boolean isSafeIdentifier(String name) {
    if (name.isEmpty() || name.length() > 128) return false;
    if (".".equals(name)) return false;
    for (int i = 0; i < name.length(); i++) {
      char c = name.charAt(i);
      if (Character.isWhitespace(c) || Character.isISOControl(c)
          || c == '(' || c == ')' || c == '[' || c == ']' || c == '{' || c == '}'
          || c == '"' || c == '\'' || c == '`' || c == ',' || c == ';' || c == '#'
          || c == '|' || c == '\\') {
        return false;
      }
    }
    return true;
  }

  private static String sha256Hex(String text) {
    try {
      MessageDigest md = MessageDigest.getInstance("SHA-256");
      return HexFormat.of().formatHex(md.digest(text.getBytes(StandardCharsets.UTF_8)));
    } catch (Exception err) {
      throw new IllegalStateException(err);
    }
  }

  private void onComplete() {
    if (inFlight.decrementAndGet() == 0) {
      CompletableFuture<Void> done;
      synchronized (drainLock) {
        done = draining ? drainFuture : null;
      }
      if (done != null) done.complete(null);
    }
  }

  @Override
  public CompletableFuture<?> parrotDrain() {
    synchronized (drainLock) {
      draining = true;
      if (drainFuture == null) drainFuture = new CompletableFuture<>();
      if (inFlight.get() == 0) drainFuture.complete(null);
      return drainFuture;
    }
  }
}

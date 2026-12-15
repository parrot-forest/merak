package merak.agent;

import merak.api.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.Function;

/** 在原状态通道计算并提交候选；转换函数须无副作用且可重算，只在调用方执行。 */
final class AgentSessionAccess {
    static final String KEY = "merak.agent.session.v1";
    static final String META_PREFIX = "merak.agent.session.meta.v1.";
    static final String WINDOW_PREFIX = "merak.agent.session.window.v1.";

    record Committed<T>(T value, AgentUsage usage, long revision) {}

    record NamedInitOutcome(Committed<Values> committed, Optional<Values> restoredWindow, int epoch) {}

    private final TaskStateAccess access;
    private final String contract;
    private final AgentLimits limits;
    private final List<ToolDescriptor> tools;
    private final String key;
    private final String sessionName;

    AgentSessionAccess(
            TaskStateAccess access,
            String contract,
            AgentLimits limits,
            Collection<ToolDescriptor> tools) {
        this(access, contract, limits, tools, KEY, null);
    }

    AgentSessionAccess(
            TaskStateAccess access,
            String contract,
            AgentLimits limits,
            Collection<ToolDescriptor> tools,
            String key) {
        this(access, contract, limits, tools, key, extractName(key));
    }

    private AgentSessionAccess(
            TaskStateAccess access,
            String contract,
            AgentLimits limits,
            Collection<ToolDescriptor> tools,
            String key,
            String sessionName) {
        this.access = Objects.requireNonNull(access);
        this.contract = contract;
        this.limits = limits;
        this.tools = List.copyOf(tools);
        this.key = Objects.requireNonNull(key);
        this.sessionName = sessionName;
    }

    private static String extractName(String key) {
        return key.startsWith(KEY + ".") ? key.substring(KEY.length() + 1) : null;
    }

    static String namedKey(String name) {
        if (name == null || !name.matches("[A-Za-z0-9][A-Za-z0-9_.-]{0,63}"))
            throw new IllegalArgumentException(
                    "Agent session name must contain 1-64 identifier characters");
        return KEY + "." + name;
    }

    static String metaKey(String name) {
        namedKey(name);
        return META_PREFIX + name;
    }

    static String windowKey(String name) {
        namedKey(name);
        return WINDOW_PREFIX + name;
    }

    CompletionStage<NamedInitOutcome> initializeNamedDurable(
            String ownerNodePath, boolean allowResume) {
        Objects.requireNonNull(ownerNodePath, "ownerNodePath");
        if (sessionName == null) {
            return CompletableFuture.failedStage(
                    new IllegalStateException("Durable named init requires a named session"));
        }
        String mKey = metaKey(sessionName);
        String wKey = windowKey(sessionName);
        return access.read(mKey)
                .thenCompose(
                        metaSnap -> {
                            if (metaSnap.revision() == 0) {
                                // First-ever creation of this durable named session
                                Values meta =
                                        Values.copyOf(
                                                Map.of(
                                                        "formatVersion",
                                                        1,
                                                        "ownerNodePath",
                                                        ownerNodePath,
                                                        "contractHash",
                                                        contract,
                                                        "epoch",
                                                        1,
                                                        "status",
                                                        "ACTIVE",
                                                        "cumulativeTokens",
                                                        0L,
                                                        "cumulativeCostMicros",
                                                        0L));
                                return access.compareAndSet(mKey, 0, meta)
                                        .thenCompose(
                                                receipt -> {
                                                    if (!receipt.applied()) {
                                                        return CompletableFuture.failedStage(
                                                                new IllegalStateException(
                                                                        "Agent session name has already been used in this run"));
                                                    }
                                                    return ensureSessionStateInitialized(
                                                            1, Optional.empty(), 16);
                                                });
                            }
                            Values existing = metaSnap.data();
                            String prevOwner = existing.require("ownerNodePath", String.class);
                            String prevContract = existing.require("contractHash", String.class);
                            int prevEpoch =
                                    AgentDocuments.integer(existing.get("epoch").orElseThrow())
                                            .intValueExact();
                            String status = existing.require("status", String.class);
                            long cumTokens =
                                    AgentDocuments.integer(
                                                    existing.get("cumulativeTokens").orElseThrow())
                                            .longValueExact();
                            long cumCost =
                                    AgentDocuments.integer(
                                                    existing.get("cumulativeCostMicros")
                                                            .orElseThrow())
                                            .longValueExact();

                            if (!contract.equals(prevContract)) {
                                return CompletableFuture.failedStage(
                                        new IllegalStateException(
                                                "Durable named session contract mismatch for: "
                                                        + sessionName));
                            }
                            // Case A: Same ownerNodePath -> Idempotent crash recovery re-entry
                            if (ownerNodePath.equals(prevOwner)) {
                                CompletionStage<Optional<Values>> winStage =
                                        prevEpoch > 1
                                                ? access.read(wKey)
                                                        .thenApply(
                                                                s ->
                                                                        s.revision() == 0
                                                                                ? Optional.empty()
                                                                                : Optional.of(s.data()))
                                                : CompletableFuture.completedStage(Optional.empty());
                                return winStage.thenCompose(
                                        win -> ensureSessionStateInitialized(prevEpoch, win, 16));
                            }
                            // Case B: Different ownerNodePath requesting RESUME on a FINISHED session
                            if (allowResume && "FINISHED".equals(status)) {
                                int nextEpoch = Math.incrementExact(prevEpoch);
                                Values nextMeta =
                                        Values.copyOf(
                                                Map.of(
                                                        "formatVersion",
                                                        1,
                                                        "ownerNodePath",
                                                        ownerNodePath,
                                                        "contractHash",
                                                        contract,
                                                        "epoch",
                                                        nextEpoch,
                                                        "status",
                                                        "ACTIVE",
                                                        "cumulativeTokens",
                                                        cumTokens,
                                                        "cumulativeCostMicros",
                                                        cumCost));
                                return access.compareAndSet(mKey, metaSnap.revision(), nextMeta)
                                        .thenCompose(
                                                receipt -> {
                                                    if (!receipt.applied()) {
                                                        return CompletableFuture.failedStage(
                                                                new IllegalStateException(
                                                                        "Concurrent resume conflict on session: "
                                                                                + sessionName));
                                                    }
                                                    return access.read(wKey)
                                                            .thenCompose(
                                                                    winSnap -> {
                                                                        Optional<Values> priorWin =
                                                                                winSnap.revision() == 0
                                                                                        ? Optional.empty()
                                                                                        : Optional.of(
                                                                                                winSnap.data());
                                                                        return resetSessionForNewEpoch(
                                                                                nextEpoch, priorWin, 16);
                                                                    });
                                                });
                            }
                            return CompletableFuture.failedStage(
                                    new IllegalStateException(
                                            "Agent session name has already been used in this run"));
                        });
    }

    private CompletionStage<NamedInitOutcome> ensureSessionStateInitialized(
            int epoch, Optional<Values> restoredWindow, int remaining) {
        if (remaining <= 0) {
            return CompletableFuture.failedStage(
                    new RejectedExecutionException("Named session init contention limit reached"));
        }
        return access.read(key)
                .thenCompose(
                        snap -> {
                            if (snap.revision() > 0) {
                                var restored =
                                        AgentSessionState.restore(
                                                contract, limits, tools, snap.data());
                                // Crash recovery across dual-CAS: metaKey advanced to epoch > restored.sessionEpoch()
                                // before sessionKey was reset -> idempotently finish resetting sessionKey for epoch!
                                if (restored.sessionEpoch() < epoch) {
                                    return resetSessionForNewEpoch(epoch, restoredWindow, remaining - 1);
                                }
                                return CompletableFuture.completedStage(
                                        new NamedInitOutcome(
                                                new Committed<>(
                                                        Values.empty(),
                                                        restored.usage(),
                                                        snap.revision()),
                                                restoredWindow,
                                                epoch));
                            }
                            var session = new AgentSessionState(contract, limits, tools).withSessionEpoch(epoch);
                            return access.compareAndSet(key, 0, session.checkpoint())
                                    .thenCompose(
                                            receipt ->
                                                    receipt.applied()
                                                            ? CompletableFuture.completedStage(
                                                                    new NamedInitOutcome(
                                                                            new Committed<>(
                                                                                    Values.empty(),
                                                                                    session.usage(),
                                                                                    receipt.current()
                                                                                            .revision()),
                                                                            restoredWindow,
                                                                            epoch))
                                                            : ensureSessionStateInitialized(
                                                                    epoch, restoredWindow, remaining - 1));
                        });
    }

    private CompletionStage<NamedInitOutcome> resetSessionForNewEpoch(
            int nextEpoch, Optional<Values> priorWindow, int remaining) {
        if (remaining <= 0) {
            return CompletableFuture.failedStage(
                    new RejectedExecutionException("Named session epoch reset contention limit reached"));
        }
        return access.read(key)
                .thenCompose(
                        snap -> {
                            if (snap.revision() > 0) {
                                var current =
                                        AgentSessionState.restore(
                                                contract, limits, tools, snap.data());
                                if (current.sessionEpoch() >= nextEpoch) {
                                    return CompletableFuture.completedStage(
                                            new NamedInitOutcome(
                                                    new Committed<>(
                                                            Values.empty(),
                                                            current.usage(),
                                                            snap.revision()),
                                                    priorWindow,
                                                    nextEpoch));
                                }
                            }
                            var fresh = new AgentSessionState(contract, limits, tools).withSessionEpoch(nextEpoch);
                            return access.compareAndSet(key, snap.revision(), fresh.checkpoint())
                                    .thenCompose(
                                            receipt ->
                                                    receipt.applied()
                                                            ? CompletableFuture.completedStage(
                                                                    new NamedInitOutcome(
                                                                            new Committed<>(
                                                                                    Values.empty(),
                                                                                    fresh.usage(),
                                                                                    receipt.current()
                                                                                            .revision()),
                                                                            priorWindow,
                                                                            nextEpoch))
                                                            : resetSessionForNewEpoch(
                                                                    nextEpoch, priorWindow, remaining - 1));
                        });
    }

    CompletionStage<Void> markNamedFinished(Values finalWindow, AgentUsage epochUsage) {
        if (sessionName == null) return CompletableFuture.completedStage(null);
        String mKey = metaKey(sessionName);
        String wKey = windowKey(sessionName);
        return saveWindow(wKey, finalWindow, 16)
                .thenCompose(ignored -> finishMetadata(mKey, epochUsage, 16));
    }

    private CompletionStage<Void> saveWindow(String wKey, Values finalWindow, int remaining) {
        if (remaining == 0) {
            return CompletableFuture.failedStage(
                    new RejectedExecutionException("Window persistence contention limit reached"));
        }
        return access.read(wKey)
                .thenCompose(
                        snap ->
                                access.compareAndSet(wKey, snap.revision(), finalWindow)
                                        .thenCompose(
                                                receipt ->
                                                        receipt.applied()
                                                                ? CompletableFuture.completedStage(
                                                                        null)
                                                                : saveWindow(
                                                                        wKey,
                                                                        finalWindow,
                                                                        remaining - 1)));
    }

    private CompletionStage<Void> finishMetadata(
            String mKey, AgentUsage epochUsage, int remaining) {
        if (remaining == 0) {
            return CompletableFuture.failedStage(
                    new RejectedExecutionException("Metadata persistence contention limit reached"));
        }
        return access.read(mKey)
                .thenCompose(
                        snap -> {
                            if (snap.revision() == 0) return CompletableFuture.completedStage(null);
                            Values cur = snap.data();
                            if ("FINISHED".equals(cur.require("status", String.class))) {
                                return CompletableFuture.completedStage(null);
                            }
                            long cumTokens =
                                    AgentDocuments.integer(
                                                    cur.get("cumulativeTokens").orElseThrow())
                                            .longValueExact()
                                            + epochUsage.spentTokens().longValueExact();
                            long cumCost =
                                    AgentDocuments.integer(
                                                    cur.get("cumulativeCostMicros").orElseThrow())
                                            .longValueExact()
                                            + epochUsage.spentEstimatedCostMicros()
                                                    .longValueExact();
                            Values next =
                                    Values.copyOf(
                                            Map.of(
                                                    "formatVersion",
                                                    1,
                                                    "ownerNodePath",
                                                    cur.require("ownerNodePath", String.class),
                                                    "contractHash",
                                                    cur.require("contractHash", String.class),
                                                    "epoch",
                                                    AgentDocuments.integer(
                                                                    cur.get("epoch").orElseThrow())
                                                            .intValueExact(),
                                                    "status",
                                                    "FINISHED",
                                                    "cumulativeTokens",
                                                    cumTokens,
                                                    "cumulativeCostMicros",
                                                    cumCost));
                            return access.compareAndSet(mKey, snap.revision(), next)
                                    .thenCompose(
                                            receipt ->
                                                    receipt.applied()
                                                            ? CompletableFuture.completedStage(null)
                                                            : finishMetadata(
                                                                    mKey,
                                                                    epochUsage,
                                                                    remaining - 1));
                        });
    }

    CompletionStage<Committed<Values>> initializeNamed() {
        return access.read(key)
                .thenCompose(
                        previous -> {
                            if (previous.revision() != 0)
                                return CompletableFuture.failedStage(
                                        new IllegalStateException(
                                                "Agent session name has already been used in this run"));
                            var session = new AgentSessionState(contract, limits, tools);
                            return access.compareAndSet(key, 0, session.checkpoint())
                                    .thenCompose(
                                            receipt ->
                                                    receipt.applied()
                                                            ? CompletableFuture.completedStage(
                                                                    new Committed<>(
                                                                            Values.empty(),
                                                                            session.usage(),
                                                                            receipt.current()
                                                                                    .revision()))
                                                            : CompletableFuture.failedStage(
                                                                    new IllegalStateException(
                                                                            "Agent session name has already been used in this run")));
                        });
    }

    <T> CompletionStage<Committed<T>> update(Function<AgentSessionState, T> transition) {
        try {
            return access.read(key).thenCompose(snapshot -> update(snapshot, transition, 128));
        } catch (RuntimeException | Error failure) {
            return CompletableFuture.failedStage(failure);
        }
    }

    <T> CompletionStage<Committed<T>> view(Function<AgentSessionState, T> projection) {
        try {
            return access.read(key)
                    .thenApply(
                            snapshot -> {
                                if (snapshot.revision() == 0)
                                    throw new IllegalStateException(
                                            "Agent session has not been initialized");
                                var session =
                                        AgentSessionState.restore(
                                                contract, limits, tools, snapshot.data());
                                return new Committed<>(
                                        projection.apply(session),
                                        session.usage(),
                                        snapshot.revision());
                            });
        } catch (RuntimeException | Error failure) {
            return CompletableFuture.failedStage(failure);
        }
    }

    private <T> CompletionStage<Committed<T>> update(
            TaskStateSnapshot snapshot, Function<AgentSessionState, T> transition, int remaining) {
        if (remaining == 0)
            return CompletableFuture.failedStage(
                    new RejectedExecutionException("Agent state contention limit reached"));
        var session =
                snapshot.revision() == 0
                        ? new AgentSessionState(contract, limits, tools)
                        : AgentSessionState.restore(contract, limits, tools, snapshot.data());
        boolean terminal = access.isTerminalReconciliation();
        if (access.isSettlementOnly()) session.restrictToSettlement();
        if (terminal) session.close();
        var result = transition.apply(session);
        var next = session.checkpoint();
        var usage = session.usage();
        // 终态只允许结算；重复清理使用已确认读取，不为同一封闭状态追加无变化写入。
        if (terminal && next.equals(snapshot.data()))
            return CompletableFuture.completedStage(
                    new Committed<>(result, usage, snapshot.revision()));
        // 即使转换为重复操作，也核对修订并等提交确认，不能以候选read授权SDK。
        return access.compareAndSet(key, snapshot.revision(), next)
                .thenCompose(
                        receipt ->
                                receipt.applied() && terminal == access.isTerminalReconciliation()
                                        ? CompletableFuture.completedStage(
                                                new Committed<>(
                                                        result,
                                                        usage,
                                                        receipt.current().revision()))
                                        : update(receipt.current(), transition, remaining - 1));
    }
}

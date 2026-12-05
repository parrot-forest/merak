package merak.agent;

import merak.api.*;
import merak.graph.TaskReference;
import merak.internal.JsonConfiguration;
import java.util.*;

/** 原owner状态中的候选数据；只计算转换，不发起SDK、审批、计时器或调度。 */
final class AgentSessionState {
    enum Phase {
        PLANNED,
        STARTED,
        UNKNOWN,
        STOPPED,
        SUCCEEDED,
        CANCELLED,
        NOT_STARTED
    }

    record Operation(
            String key,
            String requestHash,
            long reservationId,
            Optional<ToolCall> call,
            Phase phase,
            Values result,
            Optional<ModelResponse.Usage> reported,
            boolean budgetExceeded) {
        Operation {
            AgentData.identifier(key, "operation key");
            if (requestHash == null || !requestHash.matches("[a-f0-9]{64}") || reservationId < 1)
                throw invalid();
            Objects.requireNonNull(call);
            Objects.requireNonNull(phase);
            result = JsonConfiguration.freeze(result);
            Objects.requireNonNull(reported);
            if ((phase == Phase.SUCCEEDED) != reported.isPresent()
                    || phase != Phase.SUCCEEDED && (result.size() != 0 || budgetExceeded))
                throw invalid();
        }

        private Operation phase(Phase next) {
            return new Operation(
                    key,
                    requestHash,
                    reservationId,
                    call,
                    next,
                    Values.empty(),
                    Optional.empty(),
                    false);
        }
    }

    private final String contract;
    private final AgentLimits limits;
    private final Map<TaskReference, ToolDescriptor> descriptors;
    private final AgentBudget budget;
    private final Map<String, Operation> operations;
    private final Map<String, AttemptIdentity> intents = new LinkedHashMap<>();
    private final Set<String> queryIntents = new HashSet<>();
    private boolean settlementOnly;

    private record Batch(String hash, List<String> keys) {
        Batch {
            keys = List.copyOf(keys);
        }
    }

    private final Map<String, Batch> batches = new LinkedHashMap<>();
    private final Map<String, String> batchTurns = new LinkedHashMap<>();

    private record PlanFeedback(String hash, boolean repair) {}

    private final Map<String, PlanFeedback> planFeedback = new LinkedHashMap<>();

    int planRepairs() {
        return (int) planFeedback.values().stream().filter(PlanFeedback::repair).count();
    }

    Set<String> planFeedbackKeys() {
        return Set.copyOf(planFeedback.keySet());
    }

    void recordPlanFeedback(String key, String hash, boolean repair, int maximumRepairs) {
        AgentData.identifier(key, "plan feedback key");
        if (hash == null || !hash.matches("[a-f0-9]{64}") || maximumRepairs < 0) throw invalid();
        var previous = planFeedback.get(key);
        if (previous != null) {
            if (!previous.equals(new PlanFeedback(hash, repair))) throw invalid();
            return;
        }
        if (settlementOnly || usage().sealed())
            throw new IllegalStateException("Agent session cannot accept new plan feedback");
        if (planFeedback.size() >= limits.maxTurns() || repair && planRepairs() >= maximumRepairs)
            throw new AgentBudgetExceededException("Graph plan repair budget exhausted");
        planFeedback.put(key, new PlanFeedback(hash, repair));
    }

    AgentSessionState(String contract, AgentLimits limits, Collection<ToolDescriptor> tools) {
        this(contract, limits, tools, new AgentBudget(limits), new LinkedHashMap<>());
    }

    private AgentSessionState(
            String contract,
            AgentLimits limits,
            Collection<ToolDescriptor> tools,
            AgentBudget budget,
            Map<String, Operation> operations) {
        if (contract == null || !contract.matches("[a-f0-9]{64}")) throw invalid();
        this.contract = contract;
        this.limits = Objects.requireNonNull(limits);
        this.budget = budget;
        this.operations = operations;
        var indexed = new LinkedHashMap<TaskReference, ToolDescriptor>();
        for (var tool : tools) if (indexed.put(tool.reference(), tool) != null) throw invalid();
        descriptors = Collections.unmodifiableMap(indexed);
    }

    AgentUsage usage() {
        return budget.snapshot();
    }

    void restrictToSettlement() {
        settlementOnly = true;
    }

    Optional<Operation> operation(String key) {
        return Optional.ofNullable(operations.get(key));
    }

    Optional<AttemptIdentity> intent(String key) {
        return Optional.ofNullable(intents.get(key));
    }

    boolean queryIntent(String key) {
        return queryIntents.contains(key);
    }

    List<Operation> operations() {
        return List.copyOf(operations.values());
    }

    List<String> batchKeys() {
        return List.copyOf(batches.keySet());
    }

    Map<String, String> batchTurns() {
        return Map.copyOf(batchTurns);
    }

    private void capacity(int count) {
        if ((long) operations.size() + count > (long) limits.maxTurns() + limits.maxToolCalls())
            throw new AgentBudgetExceededException("Agent operation capacity exhausted");
    }

    Operation reserveModel(String key, String requestHash) {
        var previous = operations.get(key);
        if (previous != null) {
            matches(previous, requestHash, Optional.empty());
            return previous;
        }
        if (settlementOnly)
            throw new IllegalStateException("Settlement cannot reserve a new Agent operation");
        capacity(1);
        new Operation(
                key,
                requestHash,
                1,
                Optional.empty(),
                Phase.PLANNED,
                Values.empty(),
                Optional.empty(),
                false);
        var lease = budget.reserveModel();
        var next =
                new Operation(
                        key,
                        requestHash,
                        lease.id(),
                        Optional.empty(),
                        Phase.PLANNED,
                        Values.empty(),
                        Optional.empty(),
                        false);
        operations.put(key, next);
        return next;
    }

    List<Operation> reserveTools(String batchKey, List<ToolCall> calls) {
        return reserveTools(batchKey, calls, false);
    }

    List<Operation> reserveToolsInTurn(String batchKey, List<ToolCall> calls) {
        return reserveTools(batchKey, calls, true);
    }

    private List<Operation> reserveTools(String batchKey, List<ToolCall> calls, boolean inTurn) {
        AgentData.identifier(batchKey, "batch key");
        calls = List.copyOf(calls);
        if (calls.size() > limits.maxCallsPerTurn())
            throw new AgentBudgetExceededException("Agent tool batch capacity exhausted");
        var keys = new ArrayList<String>();
        var tools = new ArrayList<ToolDescriptor>();
        for (int i = 0; i < calls.size(); i++) {
            var call = calls.get(i);
            var descriptor = descriptors.get(call.tool());
            if (descriptor == null) throw invalid();
            descriptor.inputSchema().validateAndFreeze(call.arguments());
            tools.add(descriptor);
            keys.add(toolKey(batchKey, i));
        }
        // 批次形状属于身份；摘要登记与全部预留在同一CAS帧。
        String shape = AgentData.hash(AgentActionCodec.toValues(new AgentAction.CallTools(calls)));
        var recorded = batches.get(batchKey);
        if (recorded != null) {
            if (!recorded.hash().equals(shape) || !recorded.keys().equals(keys)) throw invalid();
            if (inTurn != batchTurns.containsKey(batchKey)) throw invalid();
            return keys.stream().map(key -> Objects.requireNonNull(operations.get(key))).toList();
        }
        if (settlementOnly)
            throw new IllegalStateException("Settlement cannot reserve a new Agent batch");
        String modelKey = null;
        if (inTurn) {
            if (batchTurns.size() != batches.size()) throw invalid();
            var model =
                    operations.values().stream()
                            .filter(operation -> operation.call().isEmpty())
                            .max(Comparator.comparingLong(Operation::reservationId))
                            .orElseThrow(AgentSessionState::invalid);
            if (model.phase() != Phase.SUCCEEDED) throw invalid();
            modelKey = model.key();
            int used = 0;
            for (var entry : batchTurns.entrySet())
                if (entry.getValue().equals(modelKey))
                    used = Math.addExact(used, batches.get(entry.getKey()).keys().size());
            if ((long) used + calls.size() > limits.maxCallsPerTurn())
                throw new AgentBudgetExceededException("Agent model turn tool budget exhausted");
        } else if (!batchTurns.isEmpty()) throw invalid();
        if (batches.size() >= (inTurn ? limits.maxToolCalls() : limits.maxTurns()))
            throw new AgentBudgetExceededException("Agent batch capacity exhausted");
        capacity(calls.size());
        for (var key : keys) if (operations.containsKey(key)) throw invalid();
        var leases = budget.reserveTools(tools);
        var result = new ArrayList<Operation>();
        for (int i = 0; i < calls.size(); i++) {
            var next =
                    new Operation(
                            keys.get(i),
                            calls.get(i).contentHash(),
                            leases.get(i).id(),
                            Optional.of(calls.get(i)),
                            Phase.PLANNED,
                            Values.empty(),
                            Optional.empty(),
                            false);
            operations.put(next.key(), next);
            result.add(next);
        }
        batches.put(batchKey, new Batch(shape, keys));
        if (modelKey != null) batchTurns.put(batchKey, modelKey);
        return List.copyOf(result);
    }

    static String toolKey(String batchKey, int slot) {
        AgentData.identifier(batchKey, "batch key");
        if (slot < 0) throw invalid();
        return "tool."
                + AgentData.hash(Values.of("batch", batchKey).mergedWith(Values.of("slot", slot)));
    }

    private static void matches(Operation previous, String hash, Optional<ToolCall> call) {
        if (!previous.requestHash().equals(hash) || !previous.call().equals(call)) throw invalid();
    }

    Operation start(String key) {
        if (settlementOnly)
            throw new IllegalStateException("Settlement cannot start an Agent operation");
        var operation = require(key);
        if ((operation.phase() != Phase.PLANNED && operation.phase() != Phase.NOT_STARTED)
                || usage().sealed())
            throw new IllegalStateException("Agent operation is not available to start");
        if (operation.call().isPresent()) lease(operation).startTool();
        var next = operation.phase(Phase.STARTED);
        operations.put(key, next);
        return next;
    }

    Operation start(String key, AttemptIdentity attempt) {
        Objects.requireNonNull(attempt);
        var previous = intents.get(key);
        if (previous != null
                        && (require(key).phase() != Phase.NOT_STARTED
                                || !previous.node().equals(attempt.node())
                                || previous.ownerEpoch() > attempt.ownerEpoch())
                || intents.values().stream()
                        .anyMatch(
                                existing ->
                                        !existing.node().runId().equals(attempt.node().runId())))
            throw invalid();
        if (require(key).call().isEmpty()
                && !key.equals(AgentCallContext.operationKey(attempt.node()))) throw invalid();
        var operation = start(key);
        intents.put(key, attempt);
        queryIntents.remove(key);
        return operation;
    }

    Operation recover(String key, AttemptIdentity attempt) {
        if (settlementOnly || usage().sealed())
            throw new IllegalStateException("Agent session cannot recover work");
        var previous = intents.get(key);
        var operation = require(key);
        if (previous == null
                || !previous.node().equals(attempt.node())
                || !previous.id().equals(attempt.id())
                || previous.number() != attempt.number()
                || previous.ownerEpoch() >= attempt.ownerEpoch()
                || operation.phase() != Phase.STARTED
                        && operation.phase() != Phase.UNKNOWN
                        && operation.phase() != Phase.STOPPED) throw invalid();
        intents.put(key, attempt);
        queryIntents.add(key);
        return operation.phase() == Phase.STOPPED ? operation : unknown(key, false);
    }

    Operation confirmedNotStarted(String key) {
        var operation = require(key);
        if (operation.phase() != Phase.STARTED
                && operation.phase() != Phase.UNKNOWN
                && operation.phase() != Phase.STOPPED) throw invalid();
        queryIntents.remove(key);
        if (usage().sealed()) return notInvoked(key);
        lease(operation).confirmedNotStarted();
        var next = operation.phase(Phase.NOT_STARTED);
        operations.put(key, next);
        return next;
    }

    Operation unknown(String key, boolean stopped) {
        var operation = require(key);
        if (operation.phase() == Phase.SUCCEEDED || operation.phase() == Phase.CANCELLED)
            return operation;
        if (operation.phase() == Phase.PLANNED || operation.phase() == Phase.NOT_STARTED)
            throw new IllegalStateException(
                    "Unstarted Agent operation cannot have an external effect");
        if (stopped) lease(operation).confirmStopped();
        else lease(operation).uncertainStart();
        var next =
                operation.phase(
                        operation.phase() == Phase.STOPPED || stopped
                                ? Phase.STOPPED
                                : Phase.UNKNOWN);
        operations.put(key, next);
        return next;
    }

    Operation complete(String key, ModelResponse.Usage usage, Values result) {
        Objects.requireNonNull(usage);
        result = JsonConfiguration.freeze(result);
        var operation = require(key);
        if (operation.phase() == Phase.SUCCEEDED) {
            if (!operation.reported().orElseThrow().equals(usage)
                    || !operation.result().equals(result)) throw invalid();
            return operation;
        }
        if (operation.phase() == Phase.PLANNED
                || operation.phase() == Phase.NOT_STARTED
                || operation.phase() == Phase.CANCELLED)
            throw new IllegalStateException("Agent operation was not started");
        boolean exceeded = false;
        try {
            lease(operation).settle(usage);
        } catch (AgentBudgetExceededException failure) {
            exceeded = true;
        }
        var next =
                new Operation(
                        key,
                        operation.requestHash(),
                        operation.reservationId(),
                        operation.call(),
                        Phase.SUCCEEDED,
                        result,
                        Optional.of(usage),
                        exceeded);
        operations.put(key, next);
        if (exceeded) close();
        return next;
    }

    Operation notInvoked(String key) {
        var operation = require(key);
        if (operation.phase() == Phase.CANCELLED) return operation;
        if (operation.phase() == Phase.SUCCEEDED)
            throw new IllegalStateException("Completed Agent operation cannot be refunded");
        var lease = lease(operation);
        if (operation.call().isPresent()
                && (operation.phase() == Phase.PLANNED || operation.phase() == Phase.NOT_STARTED))
            lease.cancelUnstarted();
        else
            try {
                lease.settle(new ModelResponse.Usage(0, 0, 0));
            } catch (AgentBudgetExceededException alreadyExceeded) {
                /* 保留其它操作的超报；本次零用量已提交。 */
            }
        var next = operation.phase(Phase.CANCELLED);
        operations.put(key, next);
        return next;
    }

    void close() {
        // 未发起的模型预留为ACTIVE，需先按确定的零用量结算；已发起请求继续保留未知额度。
        for (var operation : List.copyOf(operations.values()))
            if (operation.phase() == Phase.PLANNED || operation.phase() == Phase.NOT_STARTED) {
                if (operation.call().isEmpty()) {
                    try {
                        lease(operation).settle(new ModelResponse.Usage(0, 0, 0));
                    } catch (AgentBudgetExceededException alreadyExceeded) {
                        /* 原账本已完成零用量结算，保留既有超报与sealed。 */
                    }
                } else
                    budget.reservation(operation.reservationId())
                            .ifPresent(AgentBudget.Reservation::cancelUnstarted);
                operations.put(operation.key(), operation.phase(Phase.CANCELLED));
            }
        budget.close();
        for (var operation : List.copyOf(operations.values()))
            if (operation.phase() == Phase.STARTED)
                operations.put(operation.key(), operation.phase(Phase.UNKNOWN));
    }

    private Operation require(String key) {
        var operation = operations.get(key);
        if (operation == null) throw invalid();
        return operation;
    }

    private AgentBudget.Reservation lease(Operation operation) {
        return budget.reservation(operation.reservationId())
                .orElseThrow(AgentSessionState::invalid);
    }

    Values checkpoint() {
        var rows =
                operations.values().stream()
                        .map(
                                operation ->
                                        Map.<String, Object>of(
                                                "key",
                                                operation.key(),
                                                "requestHash",
                                                operation.requestHash(),
                                                "reservationId",
                                                operation.reservationId(),
                                                "call",
                                                operation
                                                        .call()
                                                        .map(
                                                                call ->
                                                                        List.of(
                                                                                AgentActionCodec
                                                                                        .toValues(
                                                                                                new AgentAction
                                                                                                        .CallTools(
                                                                                                        List
                                                                                                                .of(
                                                                                                                        call)))
                                                                                        .asMap()))
                                                        .orElse(List.of()),
                                                "phase",
                                                operation.phase().name(),
                                                "result",
                                                operation.result().asMap(),
                                                "reported",
                                                operation
                                                        .reported()
                                                        .map(
                                                                usage ->
                                                                        List.of(
                                                                                Map.of(
                                                                                        "inputTokens",
                                                                                        usage
                                                                                                .inputTokens(),
                                                                                        "outputTokens",
                                                                                        usage
                                                                                                .outputTokens(),
                                                                                        "cost",
                                                                                        usage
                                                                                                .estimatedCostMicros())))
                                                        .orElse(List.of()),
                                                "budgetExceeded",
                                                operation.budgetExceeded()))
                        .toList();
        var batchRows = new LinkedHashMap<String, Object>();
        batches.forEach(
                (key, batch) ->
                        batchRows.put(key, Map.of("hash", batch.hash(), "keys", batch.keys())));
        var intentRows = new LinkedHashMap<String, Object>();
        intents.forEach(
                (key, attempt) -> {
                    var row =
                            new LinkedHashMap<String, Object>(
                                    Map.of(
                                            "run",
                                            attempt.node().runId().toString(),
                                            "path",
                                            attempt.node().path(),
                                            "node",
                                            attempt.node().nodeId(),
                                            "iteration",
                                            attempt.node().iteration(),
                                            "number",
                                            attempt.number(),
                                            "id",
                                            attempt.id().toString(),
                                            "epoch",
                                            attempt.ownerEpoch(),
                                            "revision",
                                            attempt.createdRevision(),
                                            "query",
                                            queryIntents.contains(key)));
                    if (attempt.node().generation() != 0)
                        row.put("generation", attempt.node().generation());
                    intentRows.put(key, row);
                });
        var data =
                new LinkedHashMap<String, Object>(
                        Map.of(
                                "formatVersion",
                                3,
                                "contract",
                                contract,
                                "budget",
                                budget.checkpoint().asMap(),
                                "operations",
                                rows,
                                "batches",
                                batchRows,
                                "intents",
                                intentRows));
        if (!planFeedback.isEmpty()) {
            data.put("formatVersion", 4);
            var feedback = new LinkedHashMap<String, Object>();
            planFeedback.forEach(
                    (key, value) ->
                            feedback.put(
                                    key, Map.of("hash", value.hash(), "repair", value.repair())));
            data.put("planFeedback", feedback);
        }
        if (!batchTurns.isEmpty()) {
            data.put("formatVersion", 5);
            data.put("batchTurns", new LinkedHashMap<>(batchTurns));
            data.putIfAbsent("planFeedback", Map.of());
        }
        return JsonConfiguration.freeze(Values.copyOf(data));
    }

    static AgentSessionState restore(
            String contract, AgentLimits limits, Collection<ToolDescriptor> tools, Values data) {
        try {
            data = JsonConfiguration.freeze(data);
            int format =
                    AgentDocuments.integer(data.get("formatVersion").orElseThrow()).intValueExact();
            if (format == 1)
                AgentDocuments.fields(
                        data, "formatVersion", "contract", "budget", "operations", "batches");
            else if (format == 2 || format == 3)
                AgentDocuments.fields(
                        data,
                        "formatVersion",
                        "contract",
                        "budget",
                        "operations",
                        "batches",
                        "intents");
            else if (format == 4)
                AgentDocuments.fields(
                        data,
                        "formatVersion",
                        "contract",
                        "budget",
                        "operations",
                        "batches",
                        "intents",
                        "planFeedback");
            else if (format == 5)
                AgentDocuments.fields(
                        data,
                        "formatVersion",
                        "contract",
                        "budget",
                        "operations",
                        "batches",
                        "intents",
                        "planFeedback",
                        "batchTurns");
            else throw invalid();
            if (!contract.equals(data.require("contract", String.class))) throw invalid();
            var budgetData = AgentDocuments.object(data.get("budget").orElseThrow());
            var budget = AgentBudget.restore(limits, tools, budgetData);
            var session =
                    new AgentSessionState(contract, limits, tools, budget, new LinkedHashMap<>());
            var ids = new HashSet<Long>();
            int models = 0, toolCount = 0;
            for (var raw : data.require("operations", List.class)) {
                session.capacity(1);
                var row = AgentDocuments.object(raw);
                AgentDocuments.fields(
                        row,
                        "key",
                        "requestHash",
                        "reservationId",
                        "call",
                        "phase",
                        "result",
                        "reported",
                        "budgetExceeded");
                var calls = row.require("call", List.class);
                Optional<ToolCall> call = Optional.empty();
                if (calls.size() == 1) {
                    var action =
                            (AgentAction.CallTools)
                                    AgentActionCodec.fromValues(
                                            AgentDocuments.object(calls.get(0)));
                    if (action.calls().size() != 1) throw invalid();
                    call = Optional.of(action.calls().get(0));
                    var descriptor = session.descriptors.get(call.get().tool());
                    if (descriptor == null) throw invalid();
                    descriptor.inputSchema().validateAndFreeze(call.get().arguments());
                    toolCount++;
                } else if (!calls.isEmpty()) throw invalid();
                else models++;
                var reported = row.require("reported", List.class);
                Optional<ModelResponse.Usage> usage = Optional.empty();
                if (reported.size() == 1) {
                    var value = AgentDocuments.object(reported.get(0));
                    AgentDocuments.fields(value, "inputTokens", "outputTokens", "cost");
                    usage =
                            Optional.of(
                                    new ModelResponse.Usage(
                                            number(value, "inputTokens"),
                                            number(value, "outputTokens"),
                                            number(value, "cost")));
                } else if (!reported.isEmpty()) throw invalid();
                var operation =
                        new Operation(
                                row.require("key", String.class),
                                row.require("requestHash", String.class),
                                number(row, "reservationId"),
                                call,
                                Phase.valueOf(row.require("phase", String.class)),
                                AgentDocuments.object(row.get("result").orElseThrow()),
                                usage,
                                row.require("budgetExceeded", Boolean.class));
                if (!ids.add(operation.reservationId())
                        || session.operations.put(operation.key(), operation) != null
                        || call.isPresent()
                                && !operation.requestHash().equals(call.get().contentHash()))
                    throw invalid();
                session.validateLease(operation, budgetData);
            }
            long high = number(budgetData, "lastReservationId");
            if (models != session.usage().modelCalls()
                    || toolCount != session.usage().toolCalls()
                    || ids.size() != high
                    || ids.stream().anyMatch(id -> id > high)) throw invalid();
            var batches = AgentDocuments.object(data.get("batches").orElseThrow());
            if (batches.size() > (format == 5 ? limits.maxToolCalls() : limits.maxTurns()))
                throw invalid();
            var batched = new HashSet<String>();
            for (var entry : batches.asMap().entrySet()) {
                AgentData.identifier(entry.getKey(), "batch key");
                var row = AgentDocuments.object(entry.getValue());
                AgentDocuments.fields(row, "hash", "keys");
                var keys = row.require("keys", List.class);
                var ordered = new ArrayList<String>();
                var calls = new ArrayList<ToolCall>();
                if (keys.isEmpty() || keys.size() > limits.maxCallsPerTurn()) throw invalid();
                for (int i = 0; i < keys.size(); i++) {
                    if (!(keys.get(i) instanceof String key)
                            || !key.equals(toolKey(entry.getKey(), i))
                            || !batched.add(key)) throw invalid();
                    ordered.add(key);
                    calls.add(session.require(key).call().orElseThrow(AgentSessionState::invalid));
                }
                String hash = row.require("hash", String.class);
                if (!hash.equals(
                        AgentData.hash(
                                AgentActionCodec.toValues(new AgentAction.CallTools(calls)))))
                    throw invalid();
                session.batches.put(entry.getKey(), new Batch(hash, ordered));
            }
            if (batched.size() != toolCount) throw invalid();
            if (format == 5) {
                var turns = AgentDocuments.object(data.get("batchTurns").orElseThrow());
                if (turns.size() == 0 || !turns.asMap().keySet().equals(session.batches.keySet()))
                    throw invalid();
                var turnCalls = new HashMap<String, Integer>();
                for (var entry : turns.asMap().entrySet()) {
                    if (!(entry.getValue() instanceof String modelKey)) throw invalid();
                    var model = session.require(modelKey);
                    if (model.call().isPresent() || model.phase() != Phase.SUCCEEDED)
                        throw invalid();
                    var batch = session.batches.get(entry.getKey());
                    if (turnCalls.merge(modelKey, batch.keys().size(), Math::addExact)
                            > limits.maxCallsPerTurn()) throw invalid();
                    long nextModel =
                            session.operations.values().stream()
                                    .filter(
                                            operation ->
                                                    operation.call().isEmpty()
                                                            && operation.reservationId()
                                                                    > model.reservationId())
                                    .mapToLong(Operation::reservationId)
                                    .min()
                                    .orElse(Long.MAX_VALUE);
                    for (var key : batch.keys()) {
                        long id = session.require(key).reservationId();
                        if (id <= model.reservationId() || id >= nextModel) throw invalid();
                    }
                    session.batchTurns.put(entry.getKey(), modelKey);
                }
            }
            if (format >= 2)
                for (var entry :
                        AgentDocuments.object(data.get("intents").orElseThrow())
                                .asMap()
                                .entrySet()) {
                    var operation = session.require(entry.getKey());
                    var row = AgentDocuments.object(entry.getValue());
                    if (format == 2)
                        AgentDocuments.fields(
                                row,
                                "run",
                                "path",
                                "node",
                                "iteration",
                                "number",
                                "id",
                                "epoch",
                                "revision");
                    else if (row.get("generation").isPresent())
                        AgentDocuments.fields(
                                row,
                                "run",
                                "path",
                                "node",
                                "iteration",
                                "number",
                                "id",
                                "epoch",
                                "revision",
                                "query",
                                "generation");
                    else
                        AgentDocuments.fields(
                                row,
                                "run",
                                "path",
                                "node",
                                "iteration",
                                "number",
                                "id",
                                "epoch",
                                "revision",
                                "query");
                    var node =
                            new NodeIdentity(
                                    UUID.fromString(row.require("run", String.class)),
                                    row.require("path", String.class),
                                    row.require("node", String.class),
                                    number(row, "iteration"),
                                    row.get("generation").isPresent()
                                            ? number(row, "generation")
                                            : 0);
                    var attempt =
                            new AttemptIdentity(
                                    node,
                                    number(row, "number"),
                                    UUID.fromString(row.require("id", String.class)),
                                    number(row, "epoch"),
                                    number(row, "revision"));
                    if (operation.phase() == Phase.PLANNED
                            || operation.call().isEmpty()
                                    && !entry.getKey().equals(AgentCallContext.operationKey(node))
                            || session.intents.values().stream()
                                    .anyMatch(
                                            previous ->
                                                    !previous.node().runId().equals(node.runId())))
                        throw invalid();
                    session.intents.put(entry.getKey(), attempt);
                    if (format >= 3 && row.require("query", Boolean.class)) {
                        if (operation.phase() == Phase.PLANNED
                                || operation.phase() == Phase.NOT_STARTED
                                || operation.phase() == Phase.CANCELLED) throw invalid();
                        session.queryIntents.add(entry.getKey());
                    }
                }
            var tokens = java.math.BigInteger.ZERO;
            var cost = java.math.BigInteger.ZERO;
            for (var operation : session.operations.values())
                if (operation.reported().isPresent()) {
                    var usage = operation.reported().get();
                    tokens =
                            tokens.add(java.math.BigInteger.valueOf(usage.inputTokens()))
                                    .add(java.math.BigInteger.valueOf(usage.outputTokens()));
                    cost = cost.add(java.math.BigInteger.valueOf(usage.estimatedCostMicros()));
                }
            if (!tokens.equals(session.usage().spentTokens())
                    || !cost.equals(session.usage().spentEstimatedCostMicros())) throw invalid();
            if (format >= 4) {
                var feedback = AgentDocuments.object(data.get("planFeedback").orElseThrow());
                if (format == 4 && feedback.size() == 0 || feedback.size() > limits.maxTurns())
                    throw invalid();
                for (var entry : feedback.asMap().entrySet()) {
                    AgentData.identifier(entry.getKey(), "plan feedback key");
                    var row = AgentDocuments.object(entry.getValue());
                    AgentDocuments.fields(row, "hash", "repair");
                    String hash = row.require("hash", String.class);
                    if (!hash.matches("[a-f0-9]{64}")) throw invalid();
                    session.planFeedback.put(
                            entry.getKey(),
                            new PlanFeedback(hash, row.require("repair", Boolean.class)));
                }
            }
            return session;
        } catch (RuntimeException failure) {
            throw invalid();
        }
    }

    private void validateLease(Operation operation, Values budgetData) {
        var lease =
                ((List<?>) budgetData.require("reservations", List.class))
                        .stream()
                                .map(AgentDocuments::object)
                                .filter(row -> number(row, "id") == operation.reservationId())
                                .findFirst();
        boolean terminal =
                operation.phase() == Phase.SUCCEEDED || operation.phase() == Phase.CANCELLED;
        if (terminal != lease.isEmpty()
                || operation.budgetExceeded() && !usage().sealed()
                || usage().sealed()
                        && (operation.phase() == Phase.PLANNED
                                || operation.phase() == Phase.NOT_STARTED
                                || operation.phase() == Phase.STARTED)) throw invalid();
        if (lease.isPresent()) {
            var row = lease.get();
            var refs = row.require("tool", List.class);
            if (operation.call().isEmpty() != refs.isEmpty()) throw invalid();
            if (operation.call().isPresent()) {
                var ref = AgentDocuments.object(refs.get(0));
                if (!new TaskReference(
                                ref.require("type", String.class),
                                ref.require("version", String.class))
                        .equals(operation.call().get().tool())) throw invalid();
            }
            String expected =
                    (operation.phase() == Phase.PLANNED || operation.phase() == Phase.NOT_STARTED)
                                    && operation.call().isPresent()
                            ? "PLANNED"
                            : operation.phase() == Phase.STOPPED ? "ACKNOWLEDGED" : "ACTIVE";
            if (!expected.equals(row.require("state", String.class))
                    || (operation.phase() == Phase.UNKNOWN || operation.phase() == Phase.STOPPED)
                            != row.require("uncertain", Boolean.class)) throw invalid();
        }
    }

    private static long number(Values values, String key) {
        return AgentDocuments.integer(values.get(key).orElseThrow()).longValueExact();
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid Agent session state");
    }
}

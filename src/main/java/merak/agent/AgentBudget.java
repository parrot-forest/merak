package merak.agent;

import merak.graph.TaskReference;
import java.math.BigInteger;
import java.util.*;

/** 每运行独立、原子批量预留的业务账本；不调度工作、不持有请求载荷或客户端。 */
final class AgentBudget implements AutoCloseable {
    private enum State {
        PLANNED,
        ACTIVE,
        ACKNOWLEDGED,
        SETTLED
    }

    private final AgentLimits limits;
    private final Map<Long, Reservation> reservations = new LinkedHashMap<>();
    private final Map<TaskReference, Integer> activeTools = new HashMap<>();
    private int models, tools, active;
    private BigInteger spentTokens = BigInteger.ZERO,
            spentCost = BigInteger.ZERO,
            reservedTokens = BigInteger.ZERO,
            reservedCost = BigInteger.ZERO;
    private boolean sealed;
    private int uncertainCount;
    private long lastReservationId;
    private final merak.api.TaskDiagnostic diagnostic;

    AgentBudget(AgentLimits limits) {
        this.limits = Objects.requireNonNull(limits);
        diagnostic =
                new merak.api.TaskDiagnostic(
                        "agent", merak.api.Values.of("usage", AgentDocuments.usage(snapshot())));
    }

    merak.api.TaskDiagnostic diagnostic() {
        return diagnostic;
    }

    private void refresh() {
        diagnostic.update(merak.api.Values.of("usage", AgentDocuments.usage(snapshot())));
    }

    private void uncertain(Reservation lease) {
        if (!lease.uncertain) {
            lease.uncertain = true;
            uncertainCount++;
        }
    }

    private void available(BigInteger tokens, BigInteger cost) {
        if (sealed
                || spentTokens
                                .add(reservedTokens)
                                .add(tokens)
                                .compareTo(BigInteger.valueOf(limits.maxTokens()))
                        > 0
                || spentCost
                                .add(reservedCost)
                                .add(cost)
                                .compareTo(BigInteger.valueOf(limits.maxEstimatedCostMicros()))
                        > 0)
            throw new AgentBudgetExceededException(
                    "Agent token or estimated cost budget exhausted");
    }

    synchronized Reservation reserveModel() {
        available(
                BigInteger.valueOf(limits.modelTokenReservation()),
                BigInteger.valueOf(limits.modelCostReservationMicros()));
        if (models >= limits.maxTurns() || active >= limits.maxInFlightRequests())
            throw new AgentBudgetExceededException("Agent model or in-flight budget exhausted");
        var lease =
                new Reservation(
                        null,
                        0,
                        limits.modelTokenReservation(),
                        limits.modelCostReservationMicros(),
                        State.ACTIVE);
        models++;
        active++;
        add(lease);
        refresh();
        return lease;
    }

    synchronized List<Reservation> reserveTools(List<ToolDescriptor> batch) {
        batch = List.copyOf(batch);
        if ((long) tools + batch.size() > limits.maxToolCalls()
                || batch.size() > limits.maxCallsPerTurn())
            throw new AgentBudgetExceededException("Agent tool call budget exhausted");
        var cost = BigInteger.ZERO;
        for (var descriptor : batch)
            cost =
                    cost.add(
                            BigInteger.valueOf(
                                    Objects.requireNonNull(descriptor)
                                            .estimatedCostReservationMicros()));
        available(BigInteger.ZERO, cost);
        var leases = new ArrayList<Reservation>();
        for (var descriptor : batch) {
            var lease =
                    new Reservation(
                            descriptor.reference(),
                            descriptor.maxConcurrency(),
                            0,
                            descriptor.estimatedCostReservationMicros(),
                            State.PLANNED);
            add(lease);
            leases.add(lease);
        }
        tools += batch.size();
        refresh();
        return List.copyOf(leases);
    }

    private void add(Reservation lease) {
        reservations.put(lease.id, lease);
        reservedTokens = reservedTokens.add(lease.tokens);
        reservedCost = reservedCost.add(lease.cost);
    }

    private void releaseActive(Reservation lease) {
        if (lease.state != State.ACTIVE) return;
        active--;
        if (lease.tool != null)
            activeTools.compute(lease.tool, (key, count) -> count == 1 ? null : count - 1);
    }

    synchronized AgentUsage snapshot() {
        return new AgentUsage(
                models,
                tools,
                active,
                uncertainCount,
                spentTokens,
                spentCost,
                reservedTokens,
                reservedCost,
                sealed);
    }

    @Override
    public synchronized void close() {
        sealed = true;
        for (var lease : List.copyOf(reservations.values())) {
            cancelPlanned(lease);
            if (lease.state == State.ACTIVE) uncertain(lease);
        }
        refresh();
    }

    private boolean cancelPlanned(Reservation lease) {
        if (lease.state != State.PLANNED) return false;
        lease.state = State.SETTLED;
        reservations.remove(lease.id);
        reservedTokens = reservedTokens.subtract(lease.tokens);
        reservedCost = reservedCost.subtract(lease.cost);
        return true;
    }

    synchronized Optional<Reservation> reservation(long id) {
        return Optional.ofNullable(reservations.get(id));
    }

    synchronized merak.api.Values checkpoint() {
        var rows =
                reservations.values().stream()
                        .map(
                                lease ->
                                        Map.<String, Object>of(
                                                "id",
                                                lease.id,
                                                "tool",
                                                lease.tool == null
                                                        ? List.of()
                                                        : List.of(
                                                                Map.of(
                                                                        "type",
                                                                        lease.tool.type(),
                                                                        "version",
                                                                        lease.tool.version())),
                                                "concurrency",
                                                lease.concurrency,
                                                "tokens",
                                                lease.tokens,
                                                "cost",
                                                lease.cost,
                                                "state",
                                                lease.state.name(),
                                                "uncertain",
                                                lease.uncertain))
                        .toList();
        return merak.internal.JsonConfiguration.freeze(
                merak.api.Values.copyOf(
                        Map.of(
                                "formatVersion",
                                1,
                                "contract",
                                contract(limits),
                                "lastReservationId",
                                lastReservationId,
                                "usage",
                                AgentDocuments.usage(snapshot()),
                                "reservations",
                                rows)));
    }

    private static String contract(AgentLimits limits) {
        return AgentData.hash(
                merak.api.Values.copyOf(
                        Map.of(
                                "turns",
                                limits.maxTurns(),
                                "tools",
                                limits.maxToolCalls(),
                                "batch",
                                limits.maxCallsPerTurn(),
                                "inFlight",
                                limits.maxInFlightRequests(),
                                "tokens",
                                limits.maxTokens(),
                                "cost",
                                limits.maxEstimatedCostMicros(),
                                "modelTokens",
                                limits.modelTokenReservation(),
                                "modelCost",
                                limits.modelCostReservationMicros())));
    }

    static AgentBudget restore(
            AgentLimits limits, Collection<ToolDescriptor> tools, merak.api.Values checkpoint) {
        try {
            var data = merak.internal.JsonConfiguration.freeze(checkpoint);
            AgentDocuments.fields(
                    data,
                    "formatVersion",
                    "contract",
                    "lastReservationId",
                    "usage",
                    "reservations");
            if (AgentDocuments.integer(data.get("formatVersion").orElseThrow()).intValueExact() != 1
                    || !contract(limits).equals(data.require("contract", String.class)))
                throw new IllegalArgumentException();
            var descriptors = new HashMap<TaskReference, ToolDescriptor>();
            for (var descriptor : tools)
                if (descriptors.put(descriptor.reference(), descriptor) != null)
                    throw new IllegalArgumentException();
            var usage = AgentDocuments.usage(data.get("usage").orElseThrow());
            var budget = new AgentBudget(limits);
            budget.models = usage.modelCalls();
            budget.tools = usage.toolCalls();
            budget.spentTokens = usage.spentTokens();
            budget.spentCost = usage.spentEstimatedCostMicros();
            budget.sealed = usage.sealed();
            budget.lastReservationId =
                    AgentDocuments.integer(data.get("lastReservationId").orElseThrow())
                            .longValueExact();
            if (budget.models > limits.maxTurns()
                    || budget.tools > limits.maxToolCalls()
                    || budget.lastReservationId != (long) budget.models + budget.tools)
                throw new IllegalArgumentException();
            int liveModels = 0, liveTools = 0;
            for (var raw : data.require("reservations", List.class)) {
                var row = AgentDocuments.object(raw);
                AgentDocuments.fields(
                        row, "id", "tool", "concurrency", "tokens", "cost", "state", "uncertain");
                long id = AgentDocuments.integer(row.get("id").orElseThrow()).longValueExact();
                int concurrency =
                        AgentDocuments.integer(row.get("concurrency").orElseThrow())
                                .intValueExact();
                var tokens = AgentDocuments.integer(row.get("tokens").orElseThrow());
                var cost = AgentDocuments.integer(row.get("cost").orElseThrow());
                var state = State.valueOf(row.require("state", String.class));
                boolean uncertain = row.require("uncertain", Boolean.class);
                var reference = row.require("tool", List.class);
                TaskReference tool = null;
                if (reference.size() == 1) {
                    var value = AgentDocuments.object(reference.get(0));
                    AgentDocuments.fields(value, "type", "version");
                    tool =
                            new TaskReference(
                                    value.require("type", String.class),
                                    value.require("version", String.class));
                } else if (!reference.isEmpty()) throw new IllegalArgumentException();
                if (id < 1
                        || id > budget.lastReservationId
                        || budget.reservations.containsKey(id)
                        || tokens.signum() < 0
                        || cost.signum() < 0
                        || state == State.SETTLED
                        || state == State.PLANNED && uncertain
                        || state == State.ACKNOWLEDGED && !uncertain
                        || budget.sealed
                                && (state == State.PLANNED || state == State.ACTIVE && !uncertain))
                    throw new IllegalArgumentException();
                if (tool == null) {
                    liveModels++;
                    if (concurrency != 0
                            || !tokens.equals(BigInteger.valueOf(limits.modelTokenReservation()))
                            || !cost.equals(BigInteger.valueOf(limits.modelCostReservationMicros()))
                            || state == State.PLANNED) throw new IllegalArgumentException();
                } else {
                    liveTools++;
                    var descriptor = descriptors.get(tool);
                    if (descriptor == null
                            || concurrency != descriptor.maxConcurrency()
                            || tokens.signum() != 0
                            || !cost.equals(
                                    BigInteger.valueOf(
                                            descriptor.estimatedCostReservationMicros())))
                        throw new IllegalArgumentException();
                }
                var lease =
                        budget
                        .new Reservation(
                                id,
                                tool,
                                concurrency,
                                tokens.longValueExact(),
                                cost.longValueExact(),
                                state);
                lease.uncertain = uncertain;
                budget.add(lease);
                if (state == State.ACTIVE) {
                    budget.active++;
                    if (tool != null) budget.activeTools.merge(tool, 1, Math::addExact);
                }
                if (uncertain) budget.uncertainCount++;
            }
            if (liveModels > budget.models
                    || liveTools > budget.tools
                    || budget.active > limits.maxInFlightRequests()
                    || !budget.snapshot().equals(usage)) throw new IllegalArgumentException();
            for (var entry : budget.activeTools.entrySet())
                if (entry.getValue() > descriptors.get(entry.getKey()).maxConcurrency())
                    throw new IllegalArgumentException();
            if (budget.activeTools.values().stream().mapToInt(Integer::intValue).sum()
                    > limits.maxParallelTools()) throw new IllegalArgumentException();
            if (!budget.sealed) budget.available(BigInteger.ZERO, BigInteger.ZERO);
            budget.refresh();
            return budget;
        } catch (RuntimeException failure) {
            throw new IllegalArgumentException("Invalid Agent budget checkpoint");
        }
    }

    final class Reservation {
        private final long id;
        private final TaskReference tool;
        private final int concurrency;
        private final BigInteger tokens, cost;
        private State state;
        private boolean uncertain;

        private Reservation(
                TaskReference tool, int concurrency, long tokens, long cost, State state) {
            this(Math.incrementExact(lastReservationId), tool, concurrency, tokens, cost, state);
            lastReservationId = id;
        }

        private Reservation(
                long id, TaskReference tool, int concurrency, long tokens, long cost, State state) {
            this.id = id;
            this.tool = tool;
            this.concurrency = concurrency;
            this.tokens = BigInteger.valueOf(tokens);
            this.cost = BigInteger.valueOf(cost);
            this.state = state;
        }

        long id() {
            return id;
        }

        void startTool() {
            synchronized (AgentBudget.this) {
                if (sealed || state != State.PLANNED)
                    throw new AgentBudgetExceededException("Tool reservation cannot start");
                int count = activeTools.getOrDefault(tool, 0);
                if (active >= limits.maxInFlightRequests()
                        || count >= concurrency
                        || activeTools.values().stream().mapToInt(Integer::intValue).sum()
                                >= limits.maxParallelTools())
                    throw new AgentBudgetExceededException("Agent tool in-flight limit reached");
                state = State.ACTIVE;
                active++;
                activeTools.put(tool, count + 1);
                refresh();
            }
        }

        boolean cancelUnstarted() {
            synchronized (AgentBudget.this) {
                boolean changed = cancelPlanned(this);
                if (changed) refresh();
                return changed;
            }
        }

        void confirmedNotStarted() {
            synchronized (AgentBudget.this) {
                if (state == State.SETTLED)
                    throw new IllegalStateException("Settled operation cannot be restarted");
                if (tool == null
                        && state == State.ACKNOWLEDGED
                        && active >= limits.maxInFlightRequests())
                    throw new AgentBudgetExceededException("Agent model in-flight limit reached");
                if (uncertain) {
                    uncertain = false;
                    uncertainCount--;
                }
                if (tool != null) {
                    releaseActive(this);
                    state = State.PLANNED;
                } else if (state == State.ACKNOWLEDGED) {
                    state = State.ACTIVE;
                    active++;
                }
                refresh();
            }
        }

        void uncertainStart() {
            synchronized (AgentBudget.this) {
                if (state == State.ACTIVE && !uncertain) {
                    uncertain(this);
                    refresh();
                }
            }
        }

        boolean confirmStopped() {
            synchronized (AgentBudget.this) {
                if (state != State.ACTIVE) return false;
                releaseActive(this);
                state = State.ACKNOWLEDGED;
                uncertain(this);
                refresh();
                return true;
            }
        }

        boolean settle(ModelResponse.Usage usage) {
            Objects.requireNonNull(usage, "usage");
            var actualTokens =
                    BigInteger.valueOf(usage.inputTokens())
                            .add(BigInteger.valueOf(usage.outputTokens()));
            var actualCost = BigInteger.valueOf(usage.estimatedCostMicros());
            synchronized (AgentBudget.this) {
                if (state == State.SETTLED) return false;
                if (state == State.PLANNED)
                    throw new IllegalStateException("Cannot settle an unstarted request");
                releaseActive(this);
                state = State.SETTLED;
                reservations.remove(id);
                if (uncertain) uncertainCount--;
                reservedTokens = reservedTokens.subtract(tokens);
                reservedCost = reservedCost.subtract(cost);
                spentTokens = spentTokens.add(actualTokens);
                spentCost = spentCost.add(actualCost);
                refresh();
                if (actualTokens.compareTo(tokens) > 0
                        || actualCost.compareTo(cost) > 0
                        || spentTokens
                                        .add(reservedTokens)
                                        .compareTo(BigInteger.valueOf(limits.maxTokens()))
                                > 0
                        || spentCost
                                        .add(reservedCost)
                                        .compareTo(
                                                BigInteger.valueOf(limits.maxEstimatedCostMicros()))
                                > 0) {
                    close();
                    throw new AgentBudgetExceededException(
                            "Reported Agent usage exceeded reservation; actual usage retained");
                }
                return true;
            }
        }

        boolean settleTool() {
            return settle(new ModelResponse.Usage(0, 0, cost.longValueExact()));
        }

        AgentUsage usage() {
            return snapshot();
        }
    }
}

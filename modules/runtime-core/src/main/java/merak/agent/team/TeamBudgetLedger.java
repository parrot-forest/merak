package merak.agent.team;

import java.util.*;
import merak.agent.AgentBudgetExceededException;

/**
 * Thread-safe parent-child team budget ledger enforcing atomic pre-reservation ({@link #allocate})
 * and unused-budget settlement return ({@link #settle}) across dynamically spawned sub-agents.
 */
public final class TeamBudgetLedger {
    public record Snapshot(
            long totalTokens,
            long reservedTokens,
            long spentTokens,
            long availableTokens,
            long totalCostMicros,
            long reservedCostMicros,
            long spentCostMicros,
            long availableCostMicros,
            int totalToolCalls,
            int reservedToolCalls,
            int spentToolCalls,
            int availableToolCalls,
            int activeSlices,
            int settledSlices) {}

    private record SliceEntry(BudgetSlice slice, boolean settled) {}

    private final long totalTokens;
    private final long totalCostMicros;
    private final int totalToolCalls;
    private final int totalTurns;

    private long reservedTokens;
    private long spentTokens;
    private long reservedCostMicros;
    private long spentCostMicros;
    private int reservedToolCalls;
    private int spentToolCalls;
    private int reservedTurns;
    private int spentTurns;

    private final Map<String, SliceEntry> slices = new LinkedHashMap<>();

    public TeamBudgetLedger(
            long totalTokens, long totalCostMicros, int totalToolCalls, int totalTurns) {
        if (totalTokens < 1 || totalCostMicros < 0 || totalToolCalls < 0 || totalTurns < 1) {
            throw new IllegalArgumentException("Invalid team budget totals");
        }
        this.totalTokens = totalTokens;
        this.totalCostMicros = totalCostMicros;
        this.totalToolCalls = totalToolCalls;
        this.totalTurns = totalTurns;
    }

    public synchronized BudgetSlice allocate(
            String parentSession,
            String childSession,
            long reqTokens,
            long reqCostMicros,
            int reqToolCalls,
            int reqTurns) {
        if (reqTokens < 1 || reqCostMicros < 0 || reqToolCalls < 0 || reqTurns < 1) {
            throw new IllegalArgumentException("Invalid requested budget slice");
        }
        long availTokens = totalTokens - spentTokens - reservedTokens;
        long availCost = totalCostMicros - spentCostMicros - reservedCostMicros;
        int availTools = totalToolCalls - spentToolCalls - reservedToolCalls;
        int availTurns = totalTurns - spentTurns - reservedTurns;

        if (reqTokens > availTokens) {
            throw new AgentBudgetExceededException(
                    "Team token budget exhausted: requested=" + reqTokens + ", available=" + availTokens);
        }
        if (reqCostMicros > availCost) {
            throw new AgentBudgetExceededException(
                    "Team cost budget exhausted: requested=" + reqCostMicros + ", available=" + availCost);
        }
        if (reqToolCalls > availTools) {
            throw new AgentBudgetExceededException(
                    "Team tool call budget exhausted: requested=" + reqToolCalls + ", available=" + availTools);
        }
        if (reqTurns > availTurns) {
            throw new AgentBudgetExceededException(
                    "Team turn budget exhausted: requested=" + reqTurns + ", available=" + availTurns);
        }

        reservedTokens += reqTokens;
        reservedCostMicros += reqCostMicros;
        reservedToolCalls += reqToolCalls;
        reservedTurns += reqTurns;

        String sliceId = "slice-" + (slices.size() + 1) + "-" + childSession;
        BudgetSlice slice =
                new BudgetSlice(
                        sliceId,
                        parentSession,
                        childSession,
                        reqTokens,
                        reqCostMicros,
                        reqToolCalls,
                        reqTurns);
        slices.put(sliceId, new SliceEntry(slice, false));
        return slice;
    }

    /**
     * Settles a completed or failed child slice, recording actual usage and returning unused
     * reserved capacity back to the team pool. Idempotent-guarded against double settlement.
     */
    public synchronized void settle(
            String sliceId,
            long actualSpentTokens,
            long actualSpentCostMicros,
            int actualToolCalls,
            int actualTurns) {
        SliceEntry entry = slices.get(sliceId);
        if (entry == null) {
            throw new IllegalArgumentException("Unknown budget slice: " + sliceId);
        }
        if (entry.settled()) {
            return; // Idempotent settlement guard — never double-return budget
        }
        BudgetSlice s = entry.slice();
        reservedTokens -= s.allocatedTokens();
        reservedCostMicros -= s.allocatedCostMicros();
        reservedToolCalls -= s.allocatedToolCalls();
        reservedTurns -= s.allocatedTurns();

        spentTokens += Math.max(0L, actualSpentTokens);
        spentCostMicros += Math.max(0L, actualSpentCostMicros);
        spentToolCalls += Math.max(0, actualToolCalls);
        spentTurns += Math.max(0, actualTurns);

        slices.put(sliceId, new SliceEntry(s, true));
    }

    public synchronized Snapshot snapshot() {
        int active = 0;
        int settled = 0;
        for (var e : slices.values()) {
            if (e.settled()) settled++;
            else active++;
        }
        return new Snapshot(
                totalTokens,
                reservedTokens,
                spentTokens,
                Math.max(0L, totalTokens - spentTokens - reservedTokens),
                totalCostMicros,
                reservedCostMicros,
                spentCostMicros,
                Math.max(0L, totalCostMicros - spentCostMicros - reservedCostMicros),
                totalToolCalls,
                reservedToolCalls,
                spentToolCalls,
                Math.max(0, totalToolCalls - spentToolCalls - reservedToolCalls),
                active,
                settled);
    }

    /** Serializes the full ledger state for durable JDBC checkpointing. */
    public synchronized merak.api.Values snapshotValues() {
        List<Map<String, Object>> sliceRows = new ArrayList<>(slices.size());
        for (SliceEntry e : slices.values()) {
            BudgetSlice s = e.slice();
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("sliceId", s.sliceId());
            row.put("parentSession", s.parentSession());
            row.put("childSession", s.childSession());
            row.put("allocatedTokens", s.allocatedTokens());
            row.put("allocatedCostMicros", s.allocatedCostMicros());
            row.put("allocatedToolCalls", s.allocatedToolCalls());
            row.put("allocatedTurns", s.allocatedTurns());
            row.put("settled", e.settled());
            sliceRows.add(row);
        }
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("formatVersion", 1);
        out.put("totalTokens", totalTokens);
        out.put("totalCostMicros", totalCostMicros);
        out.put("totalToolCalls", totalToolCalls);
        out.put("totalTurns", totalTurns);
        out.put("reservedTokens", reservedTokens);
        out.put("spentTokens", spentTokens);
        out.put("reservedCostMicros", reservedCostMicros);
        out.put("spentCostMicros", spentCostMicros);
        out.put("reservedToolCalls", reservedToolCalls);
        out.put("spentToolCalls", spentToolCalls);
        out.put("reservedTurns", reservedTurns);
        out.put("spentTurns", spentTurns);
        out.put("slices", sliceRows);
        return merak.api.Values.copyOf(out);
    }

    /** Restores a {@link TeamBudgetLedger} from a checkpoint created by {@link #snapshotValues()}. */
    @SuppressWarnings("unchecked")
    public static TeamBudgetLedger restore(merak.api.Values snapshot) {
        Objects.requireNonNull(snapshot, "snapshot");
        long tTok = ((Number) snapshot.require("totalTokens", Number.class)).longValue();
        long tCost = ((Number) snapshot.require("totalCostMicros", Number.class)).longValue();
        int tTools = ((Number) snapshot.require("totalToolCalls", Number.class)).intValue();
        int tTurns = ((Number) snapshot.require("totalTurns", Number.class)).intValue();
        TeamBudgetLedger ledger = new TeamBudgetLedger(tTok, tCost, tTools, tTurns);
        ledger.reservedTokens = ((Number) snapshot.require("reservedTokens", Number.class)).longValue();
        ledger.spentTokens = ((Number) snapshot.require("spentTokens", Number.class)).longValue();
        ledger.reservedCostMicros = ((Number) snapshot.require("reservedCostMicros", Number.class)).longValue();
        ledger.spentCostMicros = ((Number) snapshot.require("spentCostMicros", Number.class)).longValue();
        ledger.reservedToolCalls = ((Number) snapshot.require("reservedToolCalls", Number.class)).intValue();
        ledger.spentToolCalls = ((Number) snapshot.require("spentToolCalls", Number.class)).intValue();
        ledger.reservedTurns = ((Number) snapshot.require("reservedTurns", Number.class)).intValue();
        ledger.spentTurns = ((Number) snapshot.require("spentTurns", Number.class)).intValue();
        List<Map<String, Object>> rows = (List<Map<String, Object>>) snapshot.require("slices", List.class);
        for (Map<String, Object> r : rows) {
            BudgetSlice s =
                    new BudgetSlice(
                            String.valueOf(r.get("sliceId")),
                            String.valueOf(r.get("parentSession")),
                            String.valueOf(r.get("childSession")),
                            ((Number) r.get("allocatedTokens")).longValue(),
                            ((Number) r.get("allocatedCostMicros")).longValue(),
                            ((Number) r.get("allocatedToolCalls")).intValue(),
                            ((Number) r.get("allocatedTurns")).intValue());
            boolean settled = Boolean.TRUE.equals(r.get("settled"));
            ledger.slices.put(s.sliceId(), new SliceEntry(s, settled));
        }
        return ledger;
    }
}

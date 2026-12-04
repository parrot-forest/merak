package merak.agent;

import merak.api.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.Function;

/** 在原状态通道计算并提交候选；转换函数须无副作用且可重算，只在调用方执行。 */
final class AgentSessionAccess {
    static final String KEY = "merak.agent.session.v1";
    record Committed<T>(T value, AgentUsage usage, long revision) { }
    private final TaskStateAccess access;
    private final String contract;
    private final AgentLimits limits;
    private final List<ToolDescriptor> tools;
    AgentSessionAccess(TaskStateAccess access, String contract, AgentLimits limits, Collection<ToolDescriptor> tools) {
        this.access = Objects.requireNonNull(access); this.contract = contract; this.limits = limits; this.tools = List.copyOf(tools);
    }
    <T> CompletionStage<Committed<T>> update(Function<AgentSessionState, T> transition) {
        try { return access.read(KEY).thenCompose(snapshot -> update(snapshot, transition, 128)); }
        catch (RuntimeException | Error failure) { return CompletableFuture.failedStage(failure); }
    }
    <T> CompletionStage<Committed<T>> view(Function<AgentSessionState, T> projection) {
        try { return access.read(KEY).thenApply(snapshot -> {
            if (snapshot.revision() == 0) throw new IllegalStateException("Agent session has not been initialized");
            var session = AgentSessionState.restore(contract, limits, tools, snapshot.data());
            return new Committed<>(projection.apply(session), session.usage(), snapshot.revision());
        }); } catch (RuntimeException | Error failure) { return CompletableFuture.failedStage(failure); }
    }
    private <T> CompletionStage<Committed<T>> update(TaskStateSnapshot snapshot, Function<AgentSessionState, T> transition, int remaining) {
        if (remaining == 0) return CompletableFuture.failedStage(new RejectedExecutionException("Agent state contention limit reached"));
        var session = snapshot.revision() == 0 ? new AgentSessionState(contract, limits, tools) : AgentSessionState.restore(contract, limits, tools, snapshot.data());
        boolean terminal = access.isTerminalReconciliation();
        if (access.isSettlementOnly()) session.restrictToSettlement();
        if (terminal) session.close();
        var result = transition.apply(session); var next = session.checkpoint(); var usage = session.usage();
        // 终态只允许结算；重复清理使用已确认读取，不为同一封闭状态追加无变化写入。
        if (terminal && next.equals(snapshot.data())) return CompletableFuture.completedStage(new Committed<>(result, usage, snapshot.revision()));
        // 即使转换为重复操作，也核对修订并等提交确认，不能以候选read授权SDK。
        return access.compareAndSet(KEY, snapshot.revision(), next).thenCompose(receipt -> receipt.applied() && terminal == access.isTerminalReconciliation()
                ? CompletableFuture.completedStage(new Committed<>(result, usage, receipt.current().revision()))
                : update(receipt.current(), transition, remaining - 1));
    }
}

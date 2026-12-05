package merak.api;

/** 任务只能请求节点已声明的循环名称与有限初态。 */
public record LoopRequest(
        String definition, Values initialState, java.util.Optional<Values> completedOutput) {
    public LoopRequest(String definition, Values initialState) {
        this(definition, initialState, java.util.Optional.empty());
    }

    public LoopRequest {
        if (definition == null
                || definition.length() > 256
                || !definition.matches("[A-Za-z0-9_.-]+"))
            throw new IllegalArgumentException("Invalid loop name");
        initialState = merak.internal.ExpansionValues.freeze(initialState);
        completedOutput =
                java.util.Objects.requireNonNull(completedOutput, "completedOutput")
                        .map(merak.internal.ExpansionValues::freeze);
    }

    /** 初始终止条件已经满足；零轮完成，不调用轮次模板工厂。 */
    public static LoopRequest finished(String definition, Values state, Values output) {
        return new LoopRequest(definition, state, java.util.Optional.of(output));
    }
}

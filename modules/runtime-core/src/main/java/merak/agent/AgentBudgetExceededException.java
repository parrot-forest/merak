package merak.agent;

/** 已发生用量仍保留，预算失败不会把消耗回退。 */
public final class AgentBudgetExceededException extends IllegalStateException {
    private static final long serialVersionUID = 1L;

    public AgentBudgetExceededException(String message) {
        super(message);
    }
}

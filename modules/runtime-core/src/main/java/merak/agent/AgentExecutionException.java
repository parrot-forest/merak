package merak.agent;

/** 对外只暴露有界错误码，模型/工具敏感正文不成为默认异常消息。 */
public final class AgentExecutionException extends IllegalStateException {
    private static final long serialVersionUID = 1L;

    public AgentExecutionException(String code) {
        super(code);
    }
}

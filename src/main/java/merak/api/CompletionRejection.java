package merak.api;

/** 完成消息被拒绝的明确原因；拒绝不提交业务输出或释放依赖。 */
public enum CompletionRejection {
    WRONG_RUN,
    UNKNOWN_NODE,
    WRONG_NODE_INSTANCE,
    WRONG_OWNER_EPOCH,
    WRONG_ATTEMPT,
    NOT_RUNNING,
    DUPLICATE_EVENT,
    DUPLICATE_COMPLETION,
    TERMINAL
}

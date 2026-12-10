package merak.agent;

/** 策略异常不把宿主消息或凭证带入默认诊断。 */
public final class ToolAuthorizationException extends SecurityException {
    private static final long serialVersionUID = 1L;

    public enum Reason {
        DENIED,
        POLICY_FAILED
    }

    private final Reason reason;

    public ToolAuthorizationException(Reason reason) {
        super("TOOL_AUTHORIZATION_" + java.util.Objects.requireNonNull(reason));
        this.reason = reason;
    }

    public Reason reason() {
        return reason;
    }
}

package merak.api;

/** 展开控制合同错误，不能通过业务重试绕过白名单或重复提交限制。 */
public final class InvalidFanOutRequestException extends IllegalArgumentException {
    private static final long serialVersionUID = 1L;

    public InvalidFanOutRequestException(String message) {
        super(message);
    }
}

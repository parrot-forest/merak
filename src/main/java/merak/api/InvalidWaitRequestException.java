package merak.api;

/** 不合法等待在任何外部事件被接纳前拒绝。 */
public final class InvalidWaitRequestException extends IllegalArgumentException {
    private static final long serialVersionUID = 1L;

    public InvalidWaitRequestException(String message) {
        super(message);
    }
}

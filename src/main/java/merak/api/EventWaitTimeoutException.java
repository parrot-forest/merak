package merak.api;

public final class EventWaitTimeoutException extends java.util.concurrent.TimeoutException {
    private static final long serialVersionUID = 1L;

    public EventWaitTimeoutException() {
        super("Event wait expired");
    }
}

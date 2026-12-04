package merak.external;

@FunctionalInterface
public interface BlockingCall<T> {
    T call() throws Exception;
}

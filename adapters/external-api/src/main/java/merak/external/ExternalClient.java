package merak.external;

/** A single external operation. Implementations must return promptly without blocking the caller. */
@FunctionalInterface
public interface ExternalClient<I, O> {
    ExternalCall<O> execute(I input, CallOptions options);
}

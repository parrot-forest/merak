package merak.external;

import java.util.concurrent.CompletionStage;

/** Capacity remains occupied until actual exit, including after timeout or interrupt requests. */
public interface BlockingDispatcher extends AutoCloseable {
    <T> ExternalCall<T> submit(BlockingCall<T> operation, CallOptions options);

    DispatchSnapshot snapshot();

    /** Completes after close and actual termination of the owned executor and deadline scheduler. */
    CompletionStage<Void> termination();

    /** Cancels accepted calls and prevents admission. Does not wait on the caller thread. */
    @Override
    void close();
}

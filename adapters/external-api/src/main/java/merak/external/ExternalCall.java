package merak.external;

import java.util.concurrent.CompletionStage;

/** Result publication and actual local termination are deliberately independent. */
public interface ExternalCall<T> {
    CompletionStage<T> result();

    /** Actual response, possibly late after result timeout, for effect reconciliation and usage accounting. */
    CompletionStage<T> completion();

    /** Completes only after the underlying local operation has really stopped. Not a remote rollback proof. */
    CompletionStage<Void> settled();

    /** Requests cancellation; never promises that remote effects were prevented. */
    boolean cancel();
}

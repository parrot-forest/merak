package merak.external.executor;

import merak.external.*;
import java.util.Objects;

/** Adapts any synchronous client without coupling task code to its SDK or thread implementation. */
public final class BlockingClient<I, O> implements ExternalClient<I, O> {
    @FunctionalInterface
    public interface Operation<I, O> {
        O invoke(I input) throws Exception;
    }

    private final BlockingDispatcher dispatcher;
    private final Operation<I, O> operation;

    public BlockingClient(BlockingDispatcher dispatcher, Operation<I, O> operation) {
        this.dispatcher = Objects.requireNonNull(dispatcher);
        this.operation = Objects.requireNonNull(operation);
    }

    @Override
    public ExternalCall<O> execute(I input, CallOptions options) {
        return dispatcher.submit(() -> operation.invoke(input), options);
    }
}

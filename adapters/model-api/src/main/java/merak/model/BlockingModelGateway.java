package merak.model;

import merak.agent.*;
import merak.external.*;
import java.util.Objects;

/** Offloads request mapping, synchronous SDK invocation and decoding as one bounded operation. */
public final class BlockingModelGateway<Q, R> implements ModelGateway {
    @FunctionalInterface
    public interface Invocation<Q, R> {
        R invoke(Q input) throws Exception;
    }

    private final BlockingDispatcher dispatcher;
    private final ModelMapping<Q, R> mapping;
    private final Invocation<Q, R> invocation;

    public BlockingModelGateway(
            BlockingDispatcher dispatcher,
            ModelMapping<Q, R> mapping,
            Invocation<Q, R> invocation) {
        this.dispatcher = Objects.requireNonNull(dispatcher);
        this.mapping = Objects.requireNonNull(mapping);
        this.invocation = Objects.requireNonNull(invocation);
    }

    @Override
    public ExternalCall<ModelResponse> execute(ModelRequest request, CallOptions options) {
        return dispatcher.submit(
                () -> mapping.decode(request, invocation.invoke(mapping.encode(request, options))),
                options);
    }
}

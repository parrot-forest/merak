package merak.examples.novelist;

import java.io.ByteArrayOutputStream;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.Flow;

final class LimitedBody implements HttpResponse.BodySubscriber<byte[]> {
    private final int limit;
    private final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    private final CompletableFuture<byte[]> result = new CompletableFuture<>();
    private Flow.Subscription subscription;

    LimitedBody(int limit) {
        this.limit = limit;
    }

    public CompletionStage<byte[]> getBody() {
        return result;
    }

    public void onSubscribe(Flow.Subscription s) {
        if (subscription != null) {
            s.cancel();
            return;
        }
        subscription = s;
        s.request(1);
    }

    public void onNext(List<ByteBuffer> buffers) {
        try {
            for (var buffer : buffers) {
                int size = buffer.remaining();
                if (size > limit - bytes.size()) throw new IllegalArgumentException("远端响应超过限制");
                var part = new byte[size];
                buffer.get(part);
                bytes.write(part, 0, size);
            }
            subscription.request(1);
        } catch (RuntimeException e) {
            subscription.cancel();
            result.completeExceptionally(e);
        }
    }

    public void onError(Throwable error) {
        result.completeExceptionally(error);
    }

    public void onComplete() {
        result.complete(bytes.toByteArray());
    }
}

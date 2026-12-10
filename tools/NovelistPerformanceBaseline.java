package merak.examples.novelist;

import merak.MerakConfigurator;
import merak.MerakEngine;
import merak.external.executor.BoundedBlockingDispatcher;
import merak.model.JsonActionProtocol;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.net.Authenticator;
import java.net.CookieHandler;
import java.net.ProxySelector;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.io.IOException;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/** 同一固定模型动作序列比较首次创作与修订；不把夹具输出当真实模型质量或速度。 */
public final class NovelistPerformanceBaseline {
    private static String artifactHash(Class<?> type) throws Exception {
        var path = Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI());
        return HexFormat.of()
                .formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(path)));
    }

    public static void main(String[] arguments) throws Exception {
        Path output = Path.of(arguments[0]);
        Files.createDirectory(output);
        Path temporary = Files.createTempDirectory(output, "project-");
        var rows = new ArrayList<Map<String, Object>>();
        var report = new LinkedHashMap<String, Object>();
        report.put("success", false);
        report.put("phase", arguments[1]);
        report.put("javaVersion", System.getProperty("java.version"));
        report.put("coreArtifactSha256", artifactHash(MerakEngine.class));
        report.put("exampleArtifactSha256", artifactHash(TeamWorkflow.class));
        report.put("protocolArtifactSha256", artifactHash(JsonActionProtocol.class));
        report.put("measurements", rows);
        report.put(
                "limits",
                List.of(
                        "Fixed local HTTP provider, not paid model inference.",
                        "Both candidates use the same one-plan/inspect/two-review-round fixture.",
                        "HTTP body bytes cover prepared request bodies, excluding headers and transport overhead.",
                        "The provider ignores creative instructions; no quality equivalence claim."));
        try (var fixture = new WorkflowTest.Fixture();
                var dispatcher = BoundedBlockingDispatcher.platform(2, 8);
                var engine =
                        MerakEngine.createAndStart(
                                MerakConfigurator.builder()
                                        .workerThreads(4)
                                        .maxMaterializedNodes(64)
                                        .build())) {
            var store = new ProjectStore(temporary);
            var http = new CountingHttpClient(HttpClient.newHttpClient());
            var gateway = new ChatGateway(http, fixture::settings, event -> {});
            var workflow =
                    new TeamWorkflow(
                            engine,
                            gateway,
                            new NovelTools(http, dispatcher, temporary.resolve("runtime")));
            for (int index = -5; index < 8; index++) {
                var project = store.create("固定模型负载");
                var story =
                        Json.object(
                                Map.of(
                                        "brief",
                                        Map.of(
                                                "theme",
                                                "悬疑",
                                                "chapters",
                                                3,
                                                "characters",
                                                "林舟",
                                                "personality",
                                                "克制"),
                                        "chapter",
                                        1,
                                        "manuscript",
                                        "",
                                        "request",
                                        "写第一章"));
                long bytesBefore = http.requestBodyBytes();
                long started = System.nanoTime();
                var first =
                        workflow.write(project, story)
                                .completion()
                                .toCompletableFuture()
                                .get(15, TimeUnit.SECONDS);
                long firstNanos = System.nanoTime() - started;
                if (!first.isSucceed() || first.result().require("rounds", Integer.class) != 2) {
                    throw new IllegalStateException("First writing failed: " + first.cause());
                }
                int firstCalls = project.copy().path("usage").path("modelCalls").asInt();
                long firstBytes = http.requestBodyBytes() - bytesBefore;
                var current = Json.object(first.result().require("story", Map.class));
                bytesBefore = http.requestBodyBytes();
                started = System.nanoTime();
                var revision =
                        workflow.write(project, current)
                                .completion()
                                .toCompletableFuture()
                                .get(15, TimeUnit.SECONDS);
                long revisionNanos = System.nanoTime() - started;
                if (!revision.isSucceed()
                        || revision.result().require("rounds", Integer.class) != 2) {
                    throw new IllegalStateException("Revision failed: " + revision.cause());
                }
                var finalStory = Json.object(revision.result().require("story", Map.class));
                if (!finalStory.path("manuscript").asText().contains("雨里")) {
                    throw new IllegalStateException("Upstream revision result lost");
                }
                rows.add(
                        Map.of(
                                "warmup",
                                index < 0,
                                "firstNanos",
                                firstNanos,
                                "revisionNanos",
                                revisionNanos,
                                "firstModelCalls",
                                firstCalls,
                                "revisionModelCalls",
                                project.copy().path("usage").path("modelCalls").asInt()
                                        - firstCalls,
                                "firstHttpBodyBytes",
                                firstBytes,
                                "revisionHttpBodyBytes",
                                http.requestBodyBytes() - bytesBefore));
            }
            report.put("success", true);
        } catch (Throwable failure) {
            report.put("error", failure.toString());
            throw failure;
        } finally {
            Files.write(output.resolve("report.json"), Json.bytes(report));
            try (var paths = Files.walk(temporary)) {
                for (var path : paths.sorted(Comparator.reverseOrder()).toList()) {
                    Files.delete(path);
                }
            }
        }
    }

    /** 仅统计实际交给 HTTP 客户端的请求体声明长度，不读取正文或凭据。 */
    private static final class CountingHttpClient extends HttpClient {
        private final HttpClient delegate;
        private final AtomicLong requestBodyBytes = new AtomicLong();

        private CountingHttpClient(HttpClient delegate) {
            this.delegate = delegate;
        }

        private long requestBodyBytes() {
            return requestBodyBytes.get();
        }

        private void recordRequest(HttpRequest request) {
            long length =
                    request.bodyPublisher()
                            .map(HttpRequest.BodyPublisher::contentLength)
                            .orElse(0L);
            if (length < 0) {
                throw new IllegalArgumentException("HTTP request body length is unknown");
            }
            requestBodyBytes.updateAndGet(current -> Math.addExact(current, length));
        }

        @Override
        public <T> HttpResponse<T> send(HttpRequest request, HttpResponse.BodyHandler<T> handler)
                throws IOException, InterruptedException {
            recordRequest(request);
            return delegate.send(request, handler);
        }

        @Override
        public <T> CompletableFuture<HttpResponse<T>> sendAsync(
                HttpRequest request, HttpResponse.BodyHandler<T> handler) {
            recordRequest(request);
            return delegate.sendAsync(request, handler);
        }

        @Override
        public <T> CompletableFuture<HttpResponse<T>> sendAsync(
                HttpRequest request,
                HttpResponse.BodyHandler<T> handler,
                HttpResponse.PushPromiseHandler<T> pushHandler) {
            recordRequest(request);
            return delegate.sendAsync(request, handler, pushHandler);
        }

        @Override
        public Optional<CookieHandler> cookieHandler() {
            return delegate.cookieHandler();
        }

        @Override
        public Optional<Duration> connectTimeout() {
            return delegate.connectTimeout();
        }

        @Override
        public Redirect followRedirects() {
            return delegate.followRedirects();
        }

        @Override
        public Optional<ProxySelector> proxy() {
            return delegate.proxy();
        }

        @Override
        public SSLContext sslContext() {
            return delegate.sslContext();
        }

        @Override
        public SSLParameters sslParameters() {
            return delegate.sslParameters();
        }

        @Override
        public Optional<Authenticator> authenticator() {
            return delegate.authenticator();
        }

        @Override
        public Version version() {
            return delegate.version();
        }

        @Override
        public Optional<Executor> executor() {
            return delegate.executor();
        }
    }
}

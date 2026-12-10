package merak.examples.novelist;

import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;

/** Test-only controlled HTTP model for reproducible browser workflows, never a production fallback. */
public final class BrowserFixtureMain {
    private BrowserFixtureMain() {}

    public static void main(String[] args) throws Exception {
        var fixture = new WorkflowTest.Fixture(true);
        var server =
                new NovelServer(
                        Integer.parseInt(args[0]),
                        Path.of(args[1]),
                        fixture.settings(),
                        NovelRuntime.configuration(System.getenv()));
        Runtime.getRuntime()
                .addShutdownHook(
                        new Thread(
                                () -> {
                                    server.close();
                                    fixture.close();
                                }));
        server.start();
        System.out.println("BROWSER_FIXTURE_PORT=" + server.port());
        new CountDownLatch(1).await();
    }
}

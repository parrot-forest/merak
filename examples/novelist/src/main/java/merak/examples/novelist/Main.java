package merak.examples.novelist;

import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;

public final class Main {
    private Main() {}

    public static void main(String[] args) throws Exception {
        int port = Integer.parseInt(System.getenv().getOrDefault("NOVEL_PORT", "8783"));
        var data =
                Path.of(
                        System.getenv()
                                .getOrDefault(
                                        "NOVEL_DATA_DIR",
                                        Path.of(
                                                        System.getProperty("user.home"),
                                                        ".merak",
                                                        "novelist",
                                                        "projects")
                                                .toString()));
        var server =
                new NovelServer(
                        port,
                        data,
                        ModelSettings.environment(),
                        NovelRuntime.configuration(System.getenv()));
        Runtime.getRuntime().addShutdownHook(new Thread(server::close, "novelist-shutdown"));
        server.start();
        System.out.println("小说协作工作台：http://127.0.0.1:" + server.port() + "/");
        new CountDownLatch(1).await();
    }
}

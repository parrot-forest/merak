package merak.task;

import merak.core.task.Task;
import merak.core.task.TaskFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import javax.tools.SimpleJavaFileObject;
import javax.tools.ToolProvider;
import java.lang.ref.ReferenceQueue;
import java.lang.ref.WeakReference;
import java.net.URI;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import static org.junit.jupiter.api.Assertions.*;

class TaskFactoryClassLoaderTest {
    @Test
    @Timeout(15)
    void unregisterReleasesAllAliasesAndCachedConstructorsOfAnIsolatedLoader(@TempDir Path output)
            throws Exception {
        var source =
                new SimpleJavaFileObject(
                        URI.create("string:///isolated/TemporaryTask.java"),
                        javax.tools.JavaFileObject.Kind.SOURCE) {
                    @Override
                    public CharSequence getCharContent(boolean ignoreEncodingErrors) {
                        return "package isolated; public class TemporaryTask extends merak.core.task.strategy.StrategyTask { public static final String TASK_TYPE = \"isolated_loader_task\"; }";
                    }
                };
        var compiler = ToolProvider.getSystemJavaCompiler();
        assertNotNull(compiler);
        try (var manager = compiler.getStandardFileManager(null, null, null)) {
            String classpath =
                    System.getProperty(
                            "surefire.test.class.path", System.getProperty("java.class.path"));
            assertTrue(
                    compiler.getTask(
                                    null,
                                    manager,
                                    null,
                                    List.of(
                                            "-proc:none",
                                            "-classpath",
                                            classpath,
                                            "-d",
                                            output.toString()),
                                    null,
                                    List.of(source))
                            .call());
        }
        var queue = new ReferenceQueue<ClassLoader>();
        var reference = registerAndRelease(output, queue);
        assertTrue(TaskFactory.newTask("isolated_loader_task", "removed").isFailure());
        assertTrue(TaskFactory.newTask("isolated_loader_alias", "removed").isFailure());
        for (int attempt = 0; attempt < 30 && reference.get() != null; attempt++) {
            System.gc();
            if (queue.remove(100) != null) break;
        }
        assertNull(reference.get(), "注销后注册表和构造器缓存不得保留宿主加载器");
    }

    private WeakReference<ClassLoader> registerAndRelease(
            Path output, ReferenceQueue<ClassLoader> queue) throws Exception {
        try (var loader =
                new URLClassLoader(
                        new URL[] {output.toUri().toURL()}, Task.class.getClassLoader())) {
            var type = Class.forName("isolated.TemporaryTask", true, loader).asSubclass(Task.class);
            TaskFactory.registerTask(type, false);
            TaskFactory.registerTypes(Map.of("isolated_loader_alias", type), false);
            try {
                assertSame(
                        loader,
                        TaskFactory.newTask("isolated_loader_alias", "loaded")
                                .get()
                                .getClass()
                                .getClassLoader());
            } finally {
                TaskFactory.unregisterTask(type);
            }
            return new WeakReference<>(loader, queue);
        }
    }
}

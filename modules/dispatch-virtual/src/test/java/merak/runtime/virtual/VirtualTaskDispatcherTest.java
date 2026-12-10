package merak.runtime.virtual;

import merak.runtime.ExecutionMode;
import merak.runtime.ExecutionProfile;
import merak.runtime.dispatch.BoundedThreadTaskDispatcher;
import merak.runtime.spi.TaskDispatcher;
import merak.runtime.spi.TaskDispatcherProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ServiceLoader;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/** 使用真实虚拟线程验证额度和退出；不把Future取消当作同步SDK已经停止。 */
@Timeout(20)
class VirtualTaskDispatcherTest {
    private static ExecutionProfile profile(int concurrency, int queue) {
        return new ExecutionProfile("sdk", 1, ExecutionMode.VIRTUAL, concurrency, queue);
    }

    private static Future<?> submit(TaskDispatcher dispatcher, Runnable action) {
        return dispatcher.submit(action, () -> true, ticket -> {}, ticket -> {}, () -> {});
    }

    private static void awaitRelease(CountDownLatch release) {
        boolean interrupted = false;
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        try {
            while (release.getCount() != 0) {
                assertTrue(System.nanoTime() < deadline, "Release gate timed out");
                try {
                    release.await(100, TimeUnit.MILLISECONDS);
                } catch (InterruptedException ignored) {
                    interrupted = true;
                }
            }
        } finally {
            if (interrupted) Thread.currentThread().interrupt();
        }
    }

    @Test
    void discoveryIsSeparateFromImplementationAndBusinessRunsOnAnActualVirtualThread()
            throws Exception {
        var providers =
                ServiceLoader.load(TaskDispatcherProvider.class).stream()
                        .map(ServiceLoader.Provider::get)
                        .toList();
        assertEquals(1, providers.size());
        var provider = providers.get(0);
        assertEquals(
                new TaskDispatcherProvider.Descriptor(1, ExecutionMode.VIRTUAL, 21),
                provider.descriptor());
        var virtual = new CompletableFuture<Boolean>();
        var threadName = new CompletableFuture<String>();
        try (var dispatcher = provider.create(profile(1, 1), "test-sdk")) {
            submit(
                            dispatcher,
                            () -> {
                                try {
                                    virtual.complete(
                                            (Boolean)
                                                    Thread.class
                                                            .getMethod("isVirtual")
                                                            .invoke(Thread.currentThread()));
                                    threadName.complete(Thread.currentThread().getName());
                                } catch (ReflectiveOperationException failure) {
                                    virtual.completeExceptionally(failure);
                                }
                            })
                    .get(5, TimeUnit.SECONDS);
            assertTrue(virtual.get(5, TimeUnit.SECONDS));
            assertTrue(threadName.get(5, TimeUnit.SECONDS).startsWith("test-sdk-"));
        }
    }

    @Test
    void runningCancellationRetainsCapacityUntilTheUncooperativeSdkActuallyExits()
            throws Exception {
        var provider = new VirtualTaskDispatcherProvider();
        var dispatcher = (BoundedThreadTaskDispatcher) provider.create(profile(1, 0), "sdk");
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var exited = new AtomicInteger();
        try {
            var running =
                    dispatcher.submit(
                            () -> {
                                entered.countDown();
                                awaitRelease(release);
                            },
                            () -> true,
                            ticket -> {},
                            ticket -> {},
                            exited::incrementAndGet);
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            assertTrue(running.cancel(true));
            assertEquals(0, exited.get());
            assertEquals(1, dispatcher.capacity().allocated());
            assertEquals(1, dispatcher.statistics().running());
            assertThrows(
                    RejectedExecutionException.class,
                    () -> submit(dispatcher, () -> fail("Overload executed business")));
            dispatcher.close();
            assertFalse(dispatcher.awaitTermination(TimeUnit.MILLISECONDS.toNanos(25)));
            assertEquals(1, dispatcher.capacity().allocated());
        } finally {
            release.countDown();
            dispatcher.close();
            assertTrue(dispatcher.awaitTermination(TimeUnit.SECONDS.toNanos(5)));
        }
        assertEquals(1, exited.get());
        assertEquals(0, dispatcher.capacity().allocated());
    }

    @Test
    void boundedWaitingRejectsBeforeAnotherThreadAndQueuedCancellationNeverRunsBusiness()
            throws Exception {
        var dispatcher =
                (BoundedThreadTaskDispatcher)
                        new VirtualTaskDispatcherProvider().create(profile(1, 1), "queued-sdk");
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var queuedCalls = new AtomicInteger();
        var queuedExited = new CountDownLatch(1);
        try {
            submit(
                    dispatcher,
                    () -> {
                        entered.countDown();
                        awaitRelease(release);
                    });
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            var queued =
                    dispatcher.submit(
                            queuedCalls::incrementAndGet,
                            () -> true,
                            ticket -> {},
                            ticket -> {},
                            queuedExited::countDown);
            assertEquals(2, dispatcher.capacity().allocated());
            assertThrows(RejectedExecutionException.class, () -> submit(dispatcher, () -> {}));
            assertTrue(queued.cancel(true));
            assertTrue(queuedExited.await(5, TimeUnit.SECONDS));
            assertEquals(0, queuedCalls.get());
        } finally {
            release.countDown();
            dispatcher.close();
            assertTrue(dispatcher.awaitTermination(TimeUnit.SECONDS.toNanos(5)));
        }
        assertEquals(0, dispatcher.capacity().allocated());
    }

    @Test
    void unknownModeAndInvalidLimitsFailBeforeTaskCreation() {
        var provider = new VirtualTaskDispatcherProvider();
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        provider.create(
                                new ExecutionProfile("cpu", 1, ExecutionMode.PLATFORM, 1, 0),
                                "cpu"));
        assertThrows(IllegalArgumentException.class, () -> profile(0, 0));
        assertThrows(IllegalArgumentException.class, () -> profile(1, -1));
        assertThrows(IllegalArgumentException.class, () -> profile(Integer.MAX_VALUE, 1));
        assertThrows(
                IllegalArgumentException.class,
                () -> new ExecutionProfile("../sdk", 1, ExecutionMode.VIRTUAL, 1, 0));
        assertThrows(
                IllegalArgumentException.class,
                () -> new ExecutionProfile("sdk", 0, ExecutionMode.VIRTUAL, 1, 0));
    }
}

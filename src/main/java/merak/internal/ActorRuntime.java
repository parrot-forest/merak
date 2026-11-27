package merak.internal;

import akka.actor.typed.ActorSystem;
import com.typesafe.config.ConfigFactory;
import merak.api.JobHandle;
import merak.api.MerakJob;
import merak.api.MerakJobResult;
import merak.api.Values;
import merak.internal.ExecutionActors;

import java.util.Objects;
import java.util.UUID;
import java.time.Duration;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/** Embeddable ActorAgentGraph engine. Always close it to release actors and owned worker threads. */
public final class ActorRuntime implements AutoCloseable {
    private final Object lifecycle = new Object();
    private final merak.MerakConfigurator configuration;
    private record Pending(MerakJob job, CompletableFuture<MerakJobResult> future, long started) { }
    private final ConcurrentHashMap<UUID, Pending> active = new ConcurrentHashMap<>();
    private final ThreadPoolExecutor workers;
    private final ActorSystem<ExecutionActors.Command> system;
    private volatile boolean closed;

    private ActorRuntime(merak.MerakConfigurator configuration) {
        this.configuration = Objects.requireNonNull(configuration, "configuration");
        String instance = UUID.randomUUID().toString();
        AtomicInteger threadNumber = new AtomicInteger();
        workers = new ThreadPoolExecutor(configuration.workerThreads(), configuration.workerThreads(),
                0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(configuration.queueCapacity()), runnable -> {
                    Thread thread = new Thread(runnable, "merak-worker-" + instance + "-" + threadNumber.incrementAndGet());
                    thread.setDaemon(true);
                    return thread;
                }, new ThreadPoolExecutor.AbortPolicy());
        try {
            system = ActorSystem.create(ExecutionActors.guardian(workers, this::complete), "merak-" + instance,
                    ConfigFactory.parseString("""
                            akka.actor.default-dispatcher {
                              executor = "fork-join-executor"
                              fork-join-executor { parallelism-min = 2, parallelism-max = 4 }
                            }
                            akka.loglevel = "WARNING"
                            akka.jvm-exit-on-fatal-error = off
                            """).withFallback(ConfigFactory.defaultReference()));
        } catch (RuntimeException | Error e) {
            workers.shutdownNow();
            throw e;
        }
        system.getWhenTerminated().whenComplete((done, failure) -> {
            synchronized (lifecycle) {
                closed = true;
                active.forEach((id, pending) -> complete(id, MerakJobResult.completed(id, pending.job().name(),
                        MerakJobResult.Status.FAILED, java.util.Map.of(), Values.empty(),
                        new IllegalStateException("Actor system terminated", failure),
                        Duration.ofNanos(System.nanoTime() - pending.started()))));
            }
            workers.shutdownNow();
        });
    }

    public static ActorRuntime createAndStart(merak.MerakConfigurator configuration) { return new ActorRuntime(configuration); }

    public JobHandle submit(MerakJob job) {
        Objects.requireNonNull(job, "job");
        synchronized (lifecycle) {
            if (closed) throw new IllegalStateException("Engine is closed");
            if (active.size() >= configuration.maxActiveJobs()) throw new RejectedExecutionException("Active job limit reached");
            UUID id = UUID.randomUUID();
            CompletableFuture<MerakJobResult> future = new CompletableFuture<>();
            long started = System.nanoTime();
            active.put(id, new Pending(job, future, started));
            system.tell(new ExecutionActors.Submit(id, job, started));
            return new JobHandle(id, future, () -> cancel(id));
        }
    }

    public boolean cancel(UUID id) {
        Objects.requireNonNull(id, "id");
        synchronized (lifecycle) {
            if (closed || !active.containsKey(id)) return false;
            system.tell(new ExecutionActors.Cancel(id));
            return true;
        }
    }

    private void complete(UUID id, MerakJobResult result) {
        Pending pending = active.remove(id);
        if (pending != null) {
            // User callbacks must never execute on an actor control thread.
            ForkJoinPool.commonPool().execute(() -> pending.future().complete(result));
        }
    }

    public int activeJobCount() { return active.size(); }
    public int runningTaskCount() { return workers.getActiveCount(); }
    public int queuedTaskCount() { return workers.getQueue().size(); }

    /** Idempotently cancels pending jobs and shuts down owned resources. Interruption is best effort. */
    @Override public void close() {
        synchronized (lifecycle) {
            if (closed) return;
            closed = true;
        }
        CompletableFuture<Void> stopped = new CompletableFuture<>();
        system.tell(new ExecutionActors.Shutdown(stopped));
        boolean interrupted = Thread.interrupted();
        try {
            stopped.orTimeout(10, TimeUnit.SECONDS).join();
        } catch (Exception e) {
            throw new IllegalStateException("Could not stop engine coordinator", e);
        } finally {
            workers.shutdownNow();
            system.terminate();
            try {
                system.getWhenTerminated().toCompletableFuture().orTimeout(10, TimeUnit.SECONDS).join();
                workers.awaitTermination(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                interrupted = true;
            } catch (Exception e) {
                throw new IllegalStateException("Could not terminate actor system", e);
            } finally {
                if (interrupted) Thread.currentThread().interrupt();
            }
        }
    }
}

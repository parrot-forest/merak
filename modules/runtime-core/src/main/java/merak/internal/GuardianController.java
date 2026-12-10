package merak.internal;

import merak.runtime.spi.TaskDispatcher;

import merak.runtime.spi.CellContext;
import merak.runtime.spi.CellFactory;
import merak.api.MerakJobResult;

import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.function.BiConsumer;

import merak.internal.ExecutionProtocol.Command;
import merak.internal.ExecutionProtocol.Finished;
import merak.internal.ExecutionProtocol.Running;
import merak.internal.ExecutionProtocol.Shutdown;
import merak.internal.ExecutionProtocol.Stopped;
import merak.internal.ExecutionProtocol.Submit;
import static merak.internal.ExecutionProtocol.terminal;

/** 引擎控制单元的生命周期管理、运行准入、子单元停止及结果结算。 */
final class GuardianController extends CellController<Command> {
    static CellFactory<Command> factory(
            java.util.Map<String, TaskDispatcher> workers,
            TaskDispatcher compilers,
            BiConsumer<UUID, MerakJobResult> completion,
            merak.MerakConfigurator configuration,
            java.util.concurrent.atomic.AtomicInteger nodeCells,
            merak.metrics.Metrics metrics,
            CancellationDispatcher cancellations,
            RuntimeResourceBudget resources,
            merak.ExtensionRegistry extensions,
            AsyncContinuations asynchronous) {
        return context ->
                new GuardianController(
                        context,
                        workers,
                        compilers,
                        completion,
                        configuration,
                        nodeCells,
                        metrics,
                        cancellations,
                        resources,
                        extensions,
                        asynchronous);
    }

    private final java.util.Map<String, TaskDispatcher> workers;
    private final TaskDispatcher compilers;
    private final CancellationDispatcher cancellations;
    private final AsyncContinuations asynchronous;
    private final RuntimeResourceBudget resources;
    private final merak.ExtensionRegistry extensions;
    private final BiConsumer<UUID, MerakJobResult> completion;
    private final merak.MerakConfigurator configuration;
    private final Map<UUID, Running> jobs = new HashMap<>();
    private final java.util.concurrent.atomic.AtomicInteger nodeCells;
    private final merak.metrics.Metrics metrics;
    private CompletableFuture<Void> shutdownAcknowledgement;

    private GuardianController(
            CellContext<Command> context,
            java.util.Map<String, TaskDispatcher> workers,
            TaskDispatcher compilers,
            BiConsumer<UUID, MerakJobResult> completion,
            merak.MerakConfigurator configuration,
            java.util.concurrent.atomic.AtomicInteger nodeCells,
            merak.metrics.Metrics metrics,
            CancellationDispatcher cancellations,
            RuntimeResourceBudget resources,
            merak.ExtensionRegistry extensions,
            AsyncContinuations asynchronous) {
        super(context);
        this.workers = workers;
        this.compilers = compilers;
        this.cancellations = cancellations;
        this.asynchronous = asynchronous;
        this.resources = resources;
        this.extensions = extensions;
        this.completion = completion;
        this.configuration = configuration;
        this.nodeCells = nodeCells;
        this.metrics = metrics;
    }

    @Override
    public MessageReceiver<Command> createReceiver() {
        return messageBuilder()
                .onMessage(merak.internal.ExecutionProtocol.AdmitRun.class, this::submit)
                .onMessage(
                        Finished.class,
                        message -> {
                            Running running = jobs.get(message.id());
                            if (running != null && running.result() == null) {
                                jobs.put(message.id(), running.finished(message.result()));
                                running.close();
                                context().stop(running.actor());
                            }
                            return;
                        })
                .onMessage(
                        Stopped.class,
                        message -> {
                            Running running = jobs.remove(message.id());
                            if (running != null) {
                                running.close();
                                running.submission().resources().close();
                                resources.stopRunCell(message.id());
                                completion.accept(
                                        message.id(),
                                        running.result() != null
                                                ? running.result()
                                                : terminal(
                                                        running.submission(),
                                                        MerakJobResult.Status.FAILED,
                                                        new IllegalStateException(
                                                                "Job actor terminated")));
                                acknowledgeShutdown();
                            }
                            return;
                        })
                .onMessage(
                        Shutdown.class,
                        message -> {
                            shutdownAcknowledgement = message.acknowledgement();
                            jobs.values().stream()
                                    .filter(running -> running.result() == null)
                                    .forEach(running -> running.admission().cancel());
                            acknowledgeShutdown();
                            return;
                        })
                .build();
    }

    private void acknowledgeShutdown() {
        if (shutdownAcknowledgement != null && jobs.isEmpty())
            shutdownAcknowledgement.complete(null);
    }

    private void submit(merak.internal.ExecutionProtocol.AdmitRun message) {
        Submit submission = message.submission();
        RunAdmission admission = message.admission();
        boolean handedOff = false;
        try {
            if (!submission.id().equals(admission.id())
                    || submission.execution().backend() != admission.backend()) {
                throw new IllegalArgumentException("Run admission identity mismatch");
            }
            RunResources run = submission.resources();
            if (!run.ownedBy(resources) || !run.id().equals(submission.id())) {
                completion.accept(
                        submission.id(),
                        terminal(
                                submission,
                                MerakJobResult.Status.FAILED,
                                new IllegalArgumentException("Invalid run resource owner")));
                return;
            }
            if (submission.recovery() != null) {
                var root = submission.recovery().scopes.get("/");
                var original = root == null ? null : root.execution;
                if (original == null
                        || !original.id().equals(submission.id())
                        || original.job() != submission.job()
                        || original.resources() != run
                        || original.nodes() != submission.nodes()
                        || original.identities() != submission.identities()
                        || original.snapshot() != submission.snapshot()) {
                    completion.accept(
                            submission.id(),
                            terminal(
                                    submission,
                                    MerakJobResult.Status.FAILED,
                                    new IllegalArgumentException("Invalid recovered run owner")));
                    return;
                }
            }
            submission =
                    new Submit(
                            submission.id(),
                            submission.job(),
                            submission.started(),
                            submission.identities(),
                            submission.snapshot(),
                            submission.nodes(),
                            run,
                            submission.recovery(),
                            submission.durability(),
                            submission.execution());
            if (shutdownAcknowledgement != null) {
                run.close();
                completion.accept(
                        submission.id(),
                        terminal(
                                submission,
                                MerakJobResult.Status.CANCELLED,
                                new CancellationException("Engine closed")));
                return;
            }
            WorkScope work =
                    new WorkScope(
                            java.util.Objects.requireNonNull(
                                    workers.get(submission.execution().defaultExecutionProfile()),
                                    "executionProfile"),
                            workers,
                            cancellations,
                            asynchronous,
                            resources.operations());
            WorkScope compilation = new WorkScope(compilers, java.util.Map.of(), null, null, null);
            boolean registered = false;
            try {
                if (submission.recovery() == null)
                    run.admitNodes(TaskGraphCompiler.knownNodeCount(submission.job()));
                resources.startRunCell(submission.id());
                registered = true;
                Submit accepted = submission;
                admission.start(
                        context -> {
                            RunController job =
                                    new RunController(
                                            context,
                                            context.timers(),
                                            accepted,
                                            work,
                                            compilation,
                                            admission.completion(),
                                            admission.notifications(),
                                            configuration,
                                            nodeCells,
                                            metrics,
                                            extensions);
                            job.start();
                            return job;
                        },
                        "job-" + submission.id());
                jobs.put(
                        submission.id(),
                        new Running(submission, admission, work, compilation, null));

                handedOff = true;
            } catch (RuntimeException e) {
                work.close();
                compilation.close();
                run.close();
                if (registered) resources.stopRunCell(submission.id());
                completion.accept(
                        submission.id(), terminal(submission, MerakJobResult.Status.FAILED, e));
            }
            return;
        } finally {
            if (!handedOff) admission.close();
        }
    }
}

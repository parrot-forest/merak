package merak;

import merak.api.MerakJob;
import merak.api.MerakJobDSL;
import merak.core.dag.DAGScheduler;
import merak.core.dag.DAGSchedulerCreate;
import merak.core.dag.Dag;
import merak.core.dag.StaticDAGScheduler;
import merak.core.dsl.DSLParser;
import merak.core.dsl.DSLParserCreate;
import merak.core.dsl.MerakDSLParser;
import merak.core.job.JobInfo;
import merak.core.job.JobParameter;
import merak.core.task.Task;
import merak.core.task.TaskFactory;
import merak.internal.CompilationExtension;
import merak.internal.TaskMetadata;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

/** 引擎扩展注册：启动时固定快照，工厂只在实际编译时调用。 */
public final class ExtensionRegistry {
    private record State(
            Map<String, Class<? extends Task>> tasks,
            Map<String, CompilationExtension<DSLParser>> parsers,
            Map<String, CompilationExtension<DAGScheduler>> schedulers) {}

    private final AtomicReference<State> state;
    private final boolean readOnly;

    public ExtensionRegistry() {
        this(
                new State(
                        Map.of(),
                        Map.of(
                                "default_dsl_parser",
                                CompilationExtension.factory(MerakDSLParser::new)),
                        Map.of(
                                "default_dag_scheduler",
                                CompilationExtension.factory(StaticDAGScheduler::new))),
                false);
    }

    private ExtensionRegistry(State state, boolean readOnly) {
        this.state = new AtomicReference<>(state);
        this.readOnly = readOnly;
    }

    public static ExtensionRegistry compatibilitySnapshot() {
        return new ExtensionRegistry(
                new State(
                        TaskFactory.snapshotTypes(),
                        DSLParserCreate.snapshot(),
                        DAGSchedulerCreate.snapshot()),
                true);
    }

    ExtensionRegistry withDiscoveredTasks() {
        State current = state.get();
        Map<String, Class<? extends Task>> tasks =
                new LinkedHashMap<>(merak.annotation.AnnotationProcesser.discoverTaskTypes());
        tasks.putAll(current.tasks());
        return new ExtensionRegistry(
                new State(
                        Collections.unmodifiableMap(tasks),
                        current.parsers(),
                        current.schedulers()),
                true);
    }

    public ExtensionRegistry snapshot() {
        return new ExtensionRegistry(state.get(), true);
    }

    public Map<String, Class<? extends Task>> taskTypes() {
        return state.get().tasks();
    }

    public io.vavr.control.Try<Task> newTask(String type, String jobName) {
        return TaskFactory.fromTypes(taskTypes(), type, jobName, io.vavr.control.Option.none());
    }

    public io.vavr.control.Try<Task> newTask(String type, String jobName, MerakJob job) {
        return TaskFactory.fromTypes(taskTypes(), type, jobName, io.vavr.control.Option.some(job));
    }

    public ExtensionRegistry registerTask(Class<? extends Task> type) {
        return registerTask(Task.taskType(type), type);
    }

    public ExtensionRegistry registerTask(String name, Class<? extends Task> type) {
        name = TaskMetadata.requireName(name);
        TaskMetadata.requireConstructible(type);
        String key = name;
        update(
                current ->
                        new State(
                                add(current.tasks(), key, type),
                                current.parsers(),
                                current.schedulers()));
        return this;
    }

    public ExtensionRegistry registerParser(String name, DSLParser parser) {
        return parser(name, CompilationExtension.singleton(parser));
    }

    public ExtensionRegistry registerParserFactory(
            String name, Supplier<? extends DSLParser> factory) {
        return parser(name, CompilationExtension.factory(factory));
    }

    private ExtensionRegistry parser(String name, CompilationExtension<DSLParser> binding) {
        String key = TaskMetadata.requireName(name);
        update(
                current ->
                        new State(
                                current.tasks(),
                                add(current.parsers(), key, binding),
                                current.schedulers()));
        return this;
    }

    public ExtensionRegistry registerScheduler(String name, DAGScheduler scheduler) {
        return scheduler(name, CompilationExtension.singleton(scheduler));
    }

    public ExtensionRegistry registerSchedulerFactory(
            String name, Supplier<? extends DAGScheduler> factory) {
        return scheduler(name, CompilationExtension.factory(factory));
    }

    private ExtensionRegistry scheduler(String name, CompilationExtension<DAGScheduler> binding) {
        String key = TaskMetadata.requireName(name);
        update(
                current ->
                        new State(
                                current.tasks(),
                                current.parsers(),
                                add(current.schedulers(), key, binding)));
        return this;
    }

    public boolean hasParser(String name) {
        return name != null && state.get().parsers().containsKey(name);
    }

    public boolean hasScheduler(String name) {
        return name != null && state.get().schedulers().containsKey(name);
    }

    public DSLParser parser(String name) {
        return require(state.get().parsers(), name).instance();
    }

    public DAGScheduler scheduler(String name) {
        return require(state.get().schedulers(), name).instance();
    }

    public Dag parse(String name, MerakJobDSL dsl) {
        return require(state.get().parsers(), name).use(parser -> parser.parse(dsl));
    }

    public void schedule(String name, Dag dag, JobInfo info, JobParameter parameters) {
        require(state.get().schedulers(), name)
                .use(
                        scheduler -> {
                            scheduler.setDag(dag);
                            scheduler.optimize();
                            scheduler.scheduler(info, parameters);
                            return null;
                        });
    }

    private static <T> T require(Map<String, T> values, String name) {
        T value = name == null ? null : values.get(name);
        if (value == null) throw new IllegalArgumentException("Unknown compilation extension");
        return value;
    }

    private void update(java.util.function.UnaryOperator<State> change) {
        if (readOnly)
            throw new UnsupportedOperationException("Extension registry snapshot is read-only");
        for (; ; ) {
            State current = state.get();
            if (state.compareAndSet(current, change.apply(current))) return;
        }
    }

    private static <T> Map<String, T> add(Map<String, T> current, String name, T value) {
        Objects.requireNonNull(value, "extension");
        if (current.containsKey(name))
            throw new IllegalArgumentException("Duplicate extension name");
        Map<String, T> next = new LinkedHashMap<>(current);
        next.put(name, value);
        return Collections.unmodifiableMap(next);
    }

    @Override
    public String toString() {
        State current = state.get();
        return "ExtensionRegistry{tasks="
                + current.tasks().size()
                + ", parsers="
                + current.parsers().size()
                + ", schedulers="
                + current.schedulers().size()
                + '}';
    }
}

package merak;

import merak.api.MerakJob;
import merak.api.MerakJobDSL;
import merak.core.dag.DAGScheduler;
import merak.core.dag.Dag;
import merak.core.dag.StaticDAGScheduler;
import merak.core.dsl.DSLParser;
import merak.core.dsl.MerakDSLParser;
import merak.core.job.JobInfo;
import merak.core.job.JobParameter;
import merak.core.task.Task;
import merak.internal.CompilationExtension;
import merak.internal.TaskMetadata;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

/** 引擎扩展注册：配置构建时固定快照，工厂只在实际编译时调用。 */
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

    /** 显式扫描宿主指定包的注解声明，仅写入此实例，不执行业务任务。 */
    public ExtensionRegistry discoverTasks(String... packageNames) {
        requireWritable();
        return registerTasks(merak.annotation.AnnotationProcesser.discoverTaskTypes(packageNames));
    }

    public ExtensionRegistry snapshot() {
        return new ExtensionRegistry(state.get(), true);
    }

    public Map<String, Class<? extends Task>> taskTypes() {
        return state.get().tasks();
    }

    public io.vavr.control.Try<Task> newTask(String type, String jobName) {
        return newTask(type, jobName, io.vavr.control.Option.none());
    }

    public io.vavr.control.Try<Task> newTask(String type, String jobName, MerakJob job) {
        return newTask(type, jobName, io.vavr.control.Option.some(job));
    }

    private io.vavr.control.Try<Task> newTask(
            String taskType, String jobName, io.vavr.control.Option<MerakJob> job) {
        var snapshot = taskTypes();
        return io.vavr.control.Try.of(
                () -> {
                    TaskMetadata.requireName(taskType);
                    Class<? extends Task> type = snapshot.get(taskType);
                    if (type == null)
                        throw new IllegalArgumentException(
                                "unknown taskType: "
                                        + taskType.substring(0, Math.min(128, taskType.length()))
                                        + ". Supported taskType: "
                                        + snapshot.keySet().stream()
                                                .limit(20)
                                                .map(
                                                        name ->
                                                                name.substring(
                                                                        0,
                                                                        Math.min(
                                                                                64, name.length())))
                                                .toList()
                                        + " (first 20)");
                    return TaskMetadata.create(type, job.isDefined(), job.getOrNull())
                            .setJobName(jobName)
                            .initBaseTask();
                });
    }

    public ExtensionRegistry registerTask(Class<? extends Task> type) {
        requireWritable();
        return registerTask(Task.taskType(type), type);
    }

    public ExtensionRegistry registerTask(String name, Class<? extends Task> type) {
        return registerTasks(Map.of(name, type));
    }

    /** 验证整批声明后一次发布；重复名字或非法类型不会发布部分内容。 */
    public ExtensionRegistry registerTasks(Map<String, Class<? extends Task>> types) {
        requireWritable();
        var incoming = Map.copyOf(types);
        incoming.forEach(
                (name, type) -> {
                    TaskMetadata.requireName(name);
                    TaskMetadata.requireConstructible(type);
                });
        update(
                current -> {
                    var next = new LinkedHashMap<>(current.tasks());
                    incoming.forEach(
                            (name, type) -> {
                                if (next.putIfAbsent(name, type) != null) {
                                    throw new IllegalArgumentException("Duplicate extension name");
                                }
                            });
                    return new State(
                            Collections.unmodifiableMap(next),
                            current.parsers(),
                            current.schedulers());
                });
        return this;
    }

    public boolean hasTask(String name) {
        return name != null && state.get().tasks().containsKey(name);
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

    public Dag parse(String name, MerakJobDSL dsl) {
        var frozen = snapshot();
        return require(frozen.state.get().parsers(), name).use(parser -> parser.parse(dsl, frozen));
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

    private void requireWritable() {
        if (readOnly)
            throw new UnsupportedOperationException("Extension registry snapshot is read-only");
    }

    private void update(java.util.function.UnaryOperator<State> change) {
        requireWritable();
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

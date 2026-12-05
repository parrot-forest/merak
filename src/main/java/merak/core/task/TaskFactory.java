package merak.core.task;

import merak.api.MerakJob;
import merak.exception.AlreadyRegisterTaskException;
import io.vavr.control.Option;
import io.vavr.control.Try;

import merak.internal.TaskMetadata;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;

public class TaskFactory {
    private static final AtomicReference<Map<String, Class<? extends Task>>> factoryMap =
            new AtomicReference<>(Map.of());

    public static void registerTask(Task task, Class<? extends Task> clazz, boolean checkAlready) {
        merak.internal.ExtensionScope.requireGlobalMutation();
        Objects.requireNonNull(task, "task");
        TaskMetadata.requireConstructible(clazz);
        String name = TaskMetadata.requireName(task.taskType());
        registerTypes(Map.of(name, clazz), checkAlready);
    }

    public static void registerTask(Class<? extends Task> clazz, boolean checkAlready) {
        merak.internal.ExtensionScope.requireGlobalMutation();
        registerTypes(Map.of(Task.taskType(clazz), clazz), checkAlready);
    }

    /** 一次发布本批类型；显式实例别名与类字段名称均可作为登记键。 */
    public static void registerTypes(
            Map<String, Class<? extends Task>> types, boolean checkAlready) {
        merak.internal.ExtensionScope.requireGlobalMutation();
        Map<String, Class<? extends Task>> incoming = new LinkedHashMap<>(types);
        incoming.forEach(
                (name, type) -> {
                    TaskMetadata.requireName(name);
                    TaskMetadata.requireConstructible(type);
                });
        if (incoming.isEmpty()) return;
        for (; ; ) {
            Map<String, Class<? extends Task>> current = factoryMap.get();
            if (checkAlready)
                for (String name : incoming.keySet())
                    if (current.containsKey(name)) throw new AlreadyRegisterTaskException(name);
            Map<String, Class<? extends Task>> next = new LinkedHashMap<>(current);
            next.putAll(incoming);
            if (next.equals(current)
                    || factoryMap.compareAndSet(current, Collections.unmodifiableMap(next))) return;
        }
    }

    public static void unregisterTask(Task task) {
        merak.internal.ExtensionScope.requireGlobalMutation();
        String name = TaskMetadata.requireName(Objects.requireNonNull(task, "task").taskType());
        for (; ; ) {
            Map<String, Class<? extends Task>> current = factoryMap.get();
            Class<? extends Task> removed = current.get(name);
            if (removed == null) return;
            Map<String, Class<? extends Task>> next = new LinkedHashMap<>(current);
            next.remove(name);
            if (factoryMap.compareAndSet(current, Collections.unmodifiableMap(next))) {
                if (!next.containsValue(removed)) TaskMetadata.clear(removed);
                return;
            }
        }
    }

    public static void unregisterTask(Class<? extends Task> taskClazz) {
        merak.internal.ExtensionScope.requireGlobalMutation();
        Objects.requireNonNull(taskClazz, "taskClass");
        for (; ; ) {
            Map<String, Class<? extends Task>> current = factoryMap.get();
            Map<String, Class<? extends Task>> next = new LinkedHashMap<>(current);
            boolean removed = next.values().removeIf(type -> type == taskClazz);
            if (!removed || factoryMap.compareAndSet(current, Collections.unmodifiableMap(next))) {
                TaskMetadata.clear(taskClazz);
                return;
            }
        }
    }

    public static boolean taskIsRegister(Class<? extends Task> taskClazz) {
        return selectedTypes().containsKey(Task.taskType(taskClazz));
    }

    public static boolean taskIsRegister(Task task) {
        return selectedTypes().containsKey(TaskMetadata.requireName(task.taskType()));
    }

    public static Map<String, Class<? extends Task>> snapshotTypes() {
        return factoryMap.get();
    }

    private static Map<String, Class<? extends Task>> selectedTypes() {
        var registry = merak.internal.ExtensionScope.current();
        return registry == null ? factoryMap.get() : registry.taskTypes();
    }

    private static Try<Task> newTask(String taskType, String jobName, Option<MerakJob> job) {
        return fromTypes(selectedTypes(), taskType, jobName, job);
    }

    public static Try<Task> fromTypes(
            Map<String, Class<? extends Task>> snapshot,
            String taskType,
            String jobName,
            Option<MerakJob> job) {
        return Try.of(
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

    public static Try<Task> newTask(String taskType, String jobName, MerakJob job) {
        return newTask(taskType, jobName, Option.some(job));
    }

    public static Try<Task> newTask(String taskType, String jobName) {
        return newTask(taskType, jobName, Option.none());
    }
}

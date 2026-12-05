package merak.internal;

import merak.api.MerakJob;
import merak.core.task.Task;
import merak.core.task.strategy.StrategyTask;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Modifier;
import java.util.Objects;

/** ClassValue不以强Map键保留宿主类加载器；注销类型时还会显式移除缓存。 */
public final class TaskMetadata {
    private TaskMetadata() {}

    private record Entry(
            Field type, Constructor<? extends Task> empty, Constructor<? extends Task> withJob) {}

    private static final ClassValue<Entry> CACHE =
            new ClassValue<>() {
                @Override
                protected Entry computeValue(Class<?> type) {
                    Class<? extends Task> task = type.asSubclass(Task.class);
                    Field field;
                    try {
                        field = task.getField("TASK_TYPE");
                    } catch (NoSuchFieldException absent) {
                        field = null;
                    }
                    return new Entry(field, constructor(task), constructor(task, MerakJob.class));
                }
            };

    private static Constructor<? extends Task> constructor(
            Class<? extends Task> type, Class<?>... arguments) {
        try {
            return type.getConstructor(arguments);
        } catch (NoSuchMethodException absent) {
            return null;
        }
    }

    public static String requireName(String name) {
        if (name == null || name.isBlank())
            throw new IllegalArgumentException("Task type must not be blank");
        return name;
    }

    public static String type(Class<? extends Task> type) {
        Field field = CACHE.get(Objects.requireNonNull(type, "taskClass")).type();
        if (field == null || !Modifier.isStatic(field.getModifiers()))
            throw new IllegalArgumentException(
                    "Task must expose a public static TASK_TYPE: " + type.getName());
        return readType(field, null);
    }

    public static String instanceType(Task task) {
        Field field = CACHE.get(task.getClass()).type();
        if (field == null)
            throw new IllegalArgumentException(
                    "Task must expose TASK_TYPE or override taskType(): "
                            + task.getClass().getName());
        return readType(field, Modifier.isStatic(field.getModifiers()) ? null : task);
    }

    private static String readType(Field field, Object receiver) {
        try {
            if (!field.canAccess(receiver) && !field.trySetAccessible())
                throw new IllegalAccessException("TASK_TYPE is not accessible");
            // 保留非final字段的既有读取语义，只缓存Field而不缓存它的值。
            Object name = field.get(receiver);
            if (!(name instanceof String text))
                throw new IllegalArgumentException(
                        "TASK_TYPE must contain a String: " + field.getDeclaringClass().getName());
            return requireName(text);
        } catch (ReflectiveOperationException | SecurityException failure) {
            throw new IllegalArgumentException(
                    "Cannot read TASK_TYPE: " + field.getDeclaringClass().getName(), failure);
        }
    }

    public static void requireConstructible(Class<? extends Task> type) {
        Entry entry = CACHE.get(Objects.requireNonNull(type, "taskClass"));
        if (entry.empty() == null && entry.withJob() == null) {
            throw new IllegalArgumentException(
                    "Task requires a public constructor () or (MerakJob): " + type.getName(),
                    new NoSuchMethodException(type.getName()));
        }
        if (!Modifier.isPublic(type.getModifiers()) || Modifier.isAbstract(type.getModifiers())) {
            throw new IllegalArgumentException(
                    "Task class must be public and concrete: " + type.getName());
        }
    }

    public static Task create(Class<? extends Task> type, boolean withJob, MerakJob job)
            throws Throwable {
        Entry entry = CACHE.get(type);
        Constructor<? extends Task> constructor = withJob ? entry.withJob() : entry.empty();
        if (constructor == null)
            throw new NoSuchMethodException(type.getName() + (withJob ? "(MerakJob)" : "()"));
        try {
            return withJob ? constructor.newInstance(job) : constructor.newInstance();
        } catch (InvocationTargetException failure) {
            throw failure.getCause();
        }
    }

    public static String annotationName(Class<? extends Task> type) throws Throwable {
        requireConstructible(type);
        Class<?> owner = type.getMethod("taskType").getDeclaringClass();
        Entry entry = CACHE.get(type);
        if ((owner == Task.class || owner == StrategyTask.class)
                && entry.type() != null
                && Modifier.isStatic(entry.type().getModifiers())) return type(type);
        return requireName(create(type, entry.empty() == null, null).taskType());
    }

    public static void clear(Class<? extends Task> type) {
        CACHE.remove(type);
    }
}

package merak.core.task;

import merak.api.MerakJob;
import merak.exception.AlreadyRegisterTaskException;
import io.vavr.control.Option;
import io.vavr.control.Try;

import java.lang.reflect.InvocationTargetException;
import java.util.HashMap;
import java.util.Map;

public class TaskFactory {
    private final static Map<String, Class<? extends Task>> factoryMap = new java.util.concurrent.ConcurrentHashMap<>();
    public static void registerTask(Task task, Class<? extends Task> clazz, boolean checkAlready) {
        if (checkAlready && taskIsRegister(task)) {
            throw new AlreadyRegisterTaskException(task.taskType());
        }
        TaskFactory.factoryMap.put(task.taskType(), clazz);
    }

    public static void registerTask(Class<? extends Task> clazz, boolean checkAlready) {
        if (checkAlready && taskIsRegister(clazz)) {
            throw new AlreadyRegisterTaskException(Task.taskType(clazz));
        }
        TaskFactory.factoryMap.put(Task.taskType(clazz), clazz);
    }

    public static void unregisterTask(Task task) {
        TaskFactory.factoryMap.remove(task.taskType());
    }

    public static void unregisterTask(Class<? extends Task> taskClazz) {
        TaskFactory.factoryMap.remove(Task.taskType((taskClazz)));
    }

    public static boolean taskIsRegister(Class<? extends Task> taskClazz) {
        return TaskFactory.factoryMap.containsKey(Task.taskType(taskClazz));
    }

    public static boolean taskIsRegister(Task task) {
        return TaskFactory.factoryMap.containsKey(task.taskType());
    }

    private static Try<Task> newTask(String taskType, String jobName, Option<MerakJob> job) {
        Try<?> task = Option
                .of(factoryMap.get(taskType))
                .map(clazz -> {
                    try {
                        return job.isDefined() ?
                                Try.success(clazz.getConstructor(MerakJob.class).newInstance(job.get())) :
                                Try.success(clazz.getConstructor().newInstance());
                    } catch (InstantiationException | IllegalAccessException | InvocationTargetException |
                             NoSuchMethodException e) {
                        return Try.failure(new RuntimeException(String.format("registerTask: %s failed %s", clazz, e), e));
                    }
                })
                .map(_try -> _try.andThen(_task -> ((Task)_task).setJobName(jobName).initBaseTask()))
                .getOrElse(Try.failure(new RuntimeException(
                        String.format("unknown taskType: %s. Supported taskType: %s", taskType, factoryMap.keySet()))));
        return (Try<Task>)task;
    }

    public static Try<Task> newTask(String taskType, String jobName, MerakJob job) {
        return newTask(taskType, jobName, Option.some(job));
    }

    public static Try<Task> newTask(String taskType, String jobName) {
        return newTask(taskType, jobName, Option.none());
    }
}

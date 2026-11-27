package merak.annotation;

import merak.api.MerakJob;
import merak.core.task.Task;
import merak.core.task.TaskFactory;
import lombok.extern.slf4j.Slf4j;
import org.reflections.Reflections;
import java.util.Set;

import static merak.constant.MerakConstant.MERAK_PACKAGE_NAME;

@Slf4j
public class AnnotationProcesser {
    public static void process(boolean checkAlready) {
        Reflections reflections = new Reflections(MERAK_PACKAGE_NAME);
        processRegisterTask(reflections, checkAlready);
    }

    private static void processRegisterTask(Reflections reflections, boolean checkAlready) {
        Set<Class<? extends Task>> classes = reflections.getSubTypesOf(Task.class);
        for (Class<? extends Task> clazz : classes) {
            try {
                if (clazz.isAnnotationPresent(RegisterTask.class)) {
                    RegisterTask registerTask = clazz.getAnnotation(RegisterTask.class);
                    if(registerTask.register()) {
                        Task task = null;
                        try {
                            task = clazz.getConstructor().newInstance();
                        } catch (NoSuchMethodException e) {
                            task = clazz.getConstructor(MerakJob.class).newInstance((MerakJob)null);
                        } catch (Exception e) {
                            log.error(clazz.getName() + " register task failed: ", e);
                        } finally {
                            if (task == null) {
                                continue;
                            }
                        }
                        TaskFactory.registerTask(task, clazz, checkAlready);
                        log.info(clazz.getName() + " register task");
                    } else {
                        log.warn(clazz.getName() + " disabled register task");
                    }
                }
            } catch (Exception e) {
                log.error("processRegisterTask:{} failed e:{}", clazz, e);
            }
        }
    }
}

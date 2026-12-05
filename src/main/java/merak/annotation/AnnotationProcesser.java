package merak.annotation;

import merak.core.task.Task;
import merak.core.task.TaskFactory;
import lombok.extern.slf4j.Slf4j;
import org.reflections.Reflections;
import java.util.Set;
import java.util.Comparator;
import java.util.LinkedHashMap;

import static merak.constant.MerakConstant.MERAK_PACKAGE_NAME;

@Slf4j
public class AnnotationProcesser {
    public static void process(boolean checkAlready) {
        var declarations = discoverTaskTypes();
        TaskFactory.registerTypes(declarations, checkAlready);
        log.debug("Registered {} annotated task types", declarations.size());
    }

    public static java.util.Map<String, Class<? extends Task>> discoverTaskTypes() {
        Reflections reflections = new Reflections(MERAK_PACKAGE_NAME);
        Set<Class<? extends Task>> classes = reflections.getSubTypesOf(Task.class);
        var declarations = new LinkedHashMap<String, Class<? extends Task>>();
        for (Class<? extends Task> clazz :
                classes.stream().sorted(Comparator.comparing(Class::getName)).toList()) {
            try {
                if (clazz.isAnnotationPresent(RegisterTask.class)) {
                    RegisterTask registerTask = clazz.getAnnotation(RegisterTask.class);
                    if (registerTask.register()) {
                        String name = merak.internal.TaskMetadata.annotationName(clazz);
                        Class<? extends Task> previous = declarations.putIfAbsent(name, clazz);
                        if (previous != null && previous != clazz)
                            throw new merak.exception.AlreadyRegisterTaskException(name);
                    }
                }
            } catch (RuntimeException | Error failure) {
                throw failure;
            } catch (Throwable failure) {
                throw new IllegalStateException(
                        "Cannot register annotated Task: " + clazz.getName(), failure);
            }
        }
        return java.util.Collections.unmodifiableMap(declarations);
    }
}

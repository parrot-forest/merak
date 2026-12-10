package merak.annotation;

import merak.core.task.Task;
import org.reflections.Reflections;
import java.util.Set;
import java.util.Comparator;
import java.util.LinkedHashMap;

/** 只扫描宿主明确指定的包；发现结果由调用方登记到自己的扩展表。 */
public final class AnnotationProcesser {
    private AnnotationProcesser() {}

    public static java.util.Map<String, Class<? extends Task>> discoverTaskTypes(
            String... packageNames) {
        java.util.Objects.requireNonNull(packageNames, "packageNames");
        if (packageNames.length == 0) {
            throw new IllegalArgumentException("Task discovery requires explicit package names");
        }
        var packages = new java.util.LinkedHashSet<String>();
        for (String name : packageNames) {
            java.util.Objects.requireNonNull(name, "packageName");
            if (!name.matches(
                            "\\p{javaJavaIdentifierStart}\\p{javaJavaIdentifierPart}*(?:\\.\\p{javaJavaIdentifierStart}\\p{javaJavaIdentifierPart}*)*")
                    || !packages.add(name)) {
                throw new IllegalArgumentException("Invalid or duplicate task discovery package");
            }
        }
        var filter = new org.reflections.util.FilterBuilder();
        packages.forEach(filter::includePackage);
        Reflections reflections =
                new Reflections(
                        new org.reflections.util.ConfigurationBuilder()
                                .forPackages(packages.toArray(String[]::new))
                                .filterInputsBy(filter));
        Set<Class<? extends Task>> classes = reflections.getSubTypesOf(Task.class);
        var declarations = new LinkedHashMap<String, Class<? extends Task>>();
        for (Class<? extends Task> clazz :
                classes.stream().sorted(Comparator.comparing(Class::getName)).toList()) {
            if (packages.stream()
                    .noneMatch(
                            name ->
                                    clazz.getPackageName().equals(name)
                                            || clazz.getPackageName().startsWith(name + ".")))
                continue;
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

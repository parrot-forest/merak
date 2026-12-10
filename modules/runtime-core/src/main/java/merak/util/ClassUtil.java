package merak.util;

public class ClassUtil {
    public static String getClassSimpleName(Class<?> clazz) {
        String[] names = clazz.getName().split("\\.");
        return names[names.length - 1];
    }
}

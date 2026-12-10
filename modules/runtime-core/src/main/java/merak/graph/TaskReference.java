package merak.graph;

/** 必须指定确切版本；不存在隐式latest或版本回退。 */
public record TaskReference(String type, String version) {
    public TaskReference {
        requireName(type, "type");
        requireName(version, "version");
    }

    static void requireName(String name, String field) {
        if (name == null || name.isBlank() || name.length() > 256)
            throw new IllegalArgumentException("Invalid task " + field);
    }
}

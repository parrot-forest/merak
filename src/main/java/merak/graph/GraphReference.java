package merak.graph;

/** 固定的发布身份；handlerVersion是宿主实现版本声明，不是对工厂字节码的推断。 */
public record GraphReference(
        String graphId,
        String graphVersion,
        int schemaVersion,
        String definitionHash,
        String handlerVersion) {
    public GraphReference {
        TaskReference.requireName(graphId, "graphId");
        TaskReference.requireName(graphVersion, "graphVersion");
        TaskReference.requireName(handlerVersion, "handlerVersion");
        if (schemaVersion < 1) throw new IllegalArgumentException("Invalid graph schema version");
        if (definitionHash == null || !definitionHash.matches("[0-9a-f]{64}"))
            throw new IllegalArgumentException("Invalid graph definition hash");
    }
}

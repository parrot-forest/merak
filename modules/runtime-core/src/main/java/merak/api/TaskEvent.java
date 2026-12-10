package merak.api;

/** 显式业务过程元数据，不默认包含任务参数、正文或异常消息。 */
public record TaskEvent(String namespace, String type, Values metadata) {
    public TaskEvent {
        if (namespace == null
                || namespace.length() > 64
                || !namespace.matches("[A-Za-z0-9_.-]+")
                || type == null
                || type.length() > 32
                || !type.matches("[A-Za-z0-9_.-]+"))
            throw new IllegalArgumentException("Invalid task event identity");
        metadata = merak.internal.JsonConfiguration.freeze(metadata);
        merak.internal.ExpansionValues.bytes(metadata.asMap(), 16384);
    }
}

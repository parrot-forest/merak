package merak.api;

/** 输入序号由owner赋予；业务key仅用于唯一性和结果关联，不作为路径片段。 */
public record FanOutItem(String key, Values parameters) {
    public FanOutItem {
        if (key == null
                || key.isBlank()
                || key.getBytes(java.nio.charset.StandardCharsets.UTF_8).length > 256)
            throw new IllegalArgumentException("Invalid fan-out item key");
        parameters = merak.internal.ExpansionValues.freeze(parameters);
    }
}

package merak.agent;

import merak.api.Values;
import merak.internal.JsonConfiguration;
import java.util.Objects;

/** 来源是控制器/宿主固定的元数据，工具文本不能自行升级为系统规则。 */
public record AgentMessage(Source source, Values content) {
    public enum Source {
        SYSTEM,
        USER,
        RETRIEVAL,
        TOOL,
        ASSISTANT,
        RUNTIME,
        ARTIFACT
    }

    public AgentMessage {
        Objects.requireNonNull(source, "source");
        content = JsonConfiguration.freeze(content);
    }

    @Override
    public String toString() {
        return "AgentMessage{source=" + source + ", fields=" + content.size() + "}";
    }
}

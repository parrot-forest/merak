package merak.api;

import java.util.List;

/** 有限输入快照；只描述已声明的展开，不自行提交作业或创建执行器。 */
public record FanOutRequest(String definition, List<FanOutItem> items) {
    public FanOutRequest {
        if (definition == null
                || definition.length() > 256
                || !definition.matches("[A-Za-z0-9_.-]+"))
            throw new IllegalArgumentException("Invalid fan-out definition reference");
        items = List.copyOf(items);
    }
}

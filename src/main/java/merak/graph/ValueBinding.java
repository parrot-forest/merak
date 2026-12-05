package merak.graph;

import java.util.Objects;

/** 必需值缺失时失败，可选值缺失时省略该字段；不把null作为业务值发布。 */
public record ValueBinding(ValueReference from, boolean required) {
    public ValueBinding {
        Objects.requireNonNull(from, "from");
    }

    public static ValueBinding required(ValueReference from) {
        return new ValueBinding(from, true);
    }

    public static ValueBinding optional(ValueReference from) {
        return new ValueBinding(from, false);
    }
}

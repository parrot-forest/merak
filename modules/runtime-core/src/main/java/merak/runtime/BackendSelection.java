package merak.runtime;

import java.util.Objects;

/** 单次运行的后端选择请求；自动选择只应用已经发布的确定性规则。 */
public sealed interface BackendSelection
        permits BackendSelection.Fixed, BackendSelection.Automatic {
    record Fixed(BackendId backend) implements BackendSelection {
        public Fixed {
            Objects.requireNonNull(backend, "backend");
        }
    }

    /** 尚未推广性能规则时，确定性使用引擎默认后端，不读取瞬时负载。 */
    record Automatic() implements BackendSelection {}

    static BackendSelection fixed(BackendId backend) {
        return new Fixed(backend);
    }

    static BackendSelection automatic() {
        return new Automatic();
    }
}

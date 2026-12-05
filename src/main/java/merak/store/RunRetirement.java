package merak.store;

import java.util.Objects;

/** 每批最多删除约定数量的事件/去重行；PURGED仍保留永久run身份墓碑。 */
public record RunRetirement(Status status, int removedEntries) {
    public enum Status {
        IN_PROGRESS,
        PURGED,
        NOT_ELIGIBLE,
        CONFLICT,
        MISSING
    }

    public RunRetirement {
        Objects.requireNonNull(status);
        if (removedEntries < 0) throw new IllegalArgumentException("Negative retirement count");
    }
}

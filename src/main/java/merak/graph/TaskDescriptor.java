package merak.graph;

import java.util.Objects;

/** 宿主声明的任务合同；声明可恢复不等于引擎已经执行持久恢复或保证外部效果。 */
public record TaskDescriptor(
        TaskReference reference,
        ConfigurationSchema configurationSchema,
        Effect effect,
        Recovery recovery,
        StopContract stopContract) {
    public enum Effect {
        UNKNOWN,
        PURE,
        READ_ONLY,
        WRITE
    }

    public enum Recovery {
        NONE,
        REPLAY_SAFE,
        IDEMPOTENT,
        RECONCILE
    }

    /**
     * 写任务的显式宿主保证：工厂、pre/post和同步代码不提交效果；每个SDK写操作只有在
     * 确认取消且没有提交任何效果后才调用acknowledgeCancellation。普通完成不满足此合同。
     * 这不是幂等声明，也不撤销已经完成的写入。NONE保留原来的禁止停止行为。
     */
    public enum StopContract {
        NONE,
        CANCEL_ACK_NO_EFFECT
    }

    public TaskDescriptor(
            TaskReference reference,
            ConfigurationSchema configurationSchema,
            Effect effect,
            Recovery recovery) {
        this(reference, configurationSchema, effect, recovery, StopContract.NONE);
    }

    public TaskDescriptor {
        Objects.requireNonNull(reference, "reference");
        Objects.requireNonNull(configurationSchema, "configurationSchema");
        Objects.requireNonNull(effect, "effect");
        Objects.requireNonNull(recovery, "recovery");
        Objects.requireNonNull(stopContract, "stopContract");
        if (stopContract != StopContract.NONE && effect != Effect.WRITE)
            throw new IllegalArgumentException(
                    "Explicit no-effect cancellation requires a declared write task");
        if (effect == Effect.UNKNOWN && recovery != Recovery.NONE)
            throw new IllegalArgumentException("Recovery requires declared effects");
        if (effect == Effect.WRITE && recovery == Recovery.REPLAY_SAFE)
            throw new IllegalArgumentException(
                    "Writes require an explicit idempotency or reconciliation contract");
    }

    /** Jackson省略默认合同，保持既有静态计划的字节与摘要。 */
    public static final class DefaultStopContract {
        @Override
        public boolean equals(Object value) {
            return value == StopContract.NONE;
        }

        @Override
        public int hashCode() {
            return StopContract.NONE.hashCode();
        }
    }

    public static TaskDescriptor inMemory(String type, String version) {
        return new TaskDescriptor(
                new TaskReference(type, version),
                ConfigurationSchema.anyObject(),
                Effect.UNKNOWN,
                Recovery.NONE);
    }
}

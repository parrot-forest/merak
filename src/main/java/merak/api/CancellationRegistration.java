package merak.api;

/** 撤销尚未触发的取消动作。close幂等；已经开始的动作不会被回滚。 */
@FunctionalInterface
public interface CancellationRegistration extends AutoCloseable {
    @Override
    void close();
}

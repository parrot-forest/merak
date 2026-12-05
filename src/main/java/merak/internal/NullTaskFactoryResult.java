package merak.internal;

/** 永久工厂合同错误；保持NullPointerException兼容性，但不会被自动重试。 */
public final class NullTaskFactoryResult extends NullPointerException {
    private static final long serialVersionUID = 1L;

    public NullTaskFactoryResult() {
        super("Task factory returned null");
    }
}

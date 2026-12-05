package merak.api;

/** SDK不能确认发起/完成是否结束时使用；失败不释放原外部额度，也不自动重放。 */
public final class UncertainAsyncOperationException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public UncertainAsyncOperationException(Throwable cause) {
        super("External operation outcome is uncertain", cause);
    }
}

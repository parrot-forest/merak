package merak.api;

/** 任务显式标注的瞬时错误；只有节点策略允许时才触发重试。 */
public class RetryableTaskException extends Exception {
    private static final long serialVersionUID = 1L;

    public RetryableTaskException(String message) {
        super(message);
    }

    public RetryableTaskException(String message, Throwable cause) {
        super(message, cause);
    }
}

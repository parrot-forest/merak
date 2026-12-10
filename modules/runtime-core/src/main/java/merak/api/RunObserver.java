package merak.api;

/**
 * 提交时注册的运行完成观察者，在有界回调执行面调用。
 *
 * <p>观察者的容量在任务获准运行前预留。观察者及其错误处理器的异常只计入诊断，
 * 不改变运行的正式结果，也不在协调线程或任务工作线程上执行。
 */
@FunctionalInterface
public interface RunObserver {
    void onCompletion(MerakJobResult result, Throwable failure);

    /** 处理观察者自身的异常；参数以 CompletionException 包装原始异常。 */
    default void onFailure(Throwable failure) {}
}

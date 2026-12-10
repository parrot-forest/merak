package merak.agent;

/** 宿主声明的SDK取消能力；请求和Future取消都不是实际停止证明。 */
public enum CancellationCapability {
    UNSUPPORTED,
    REQUEST_ONLY,
    CONFIRMABLE
}

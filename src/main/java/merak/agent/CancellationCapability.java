package merak.agent;

/** 声明能力不等于此次操作已经停止；UNSPECIFIED保留旧构造入口的合作取消合同。 */
public enum CancellationCapability {
    UNSPECIFIED,
    UNSUPPORTED,
    REQUEST_ONLY,
    CONFIRMABLE
}

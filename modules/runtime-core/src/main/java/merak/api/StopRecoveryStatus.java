package merak.api;

/** 只有原操作已停止、没有写入效果且已围栏迟到调用时，才能返回STOPPED_NO_EFFECT。 */
public enum StopRecoveryStatus {
    STOPPED_NO_EFFECT,
    PENDING,
    EFFECT_OBSERVED,
    UNKNOWN
}

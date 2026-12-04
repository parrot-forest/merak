package merak.graph;

/**
 * 显式的整次执行停止恢复合同。原请求含execution时，STOPPED_NO_EFFECT必须证明整个
 * 原attempt的pipeline、全部worker和Actor已真实退出、旧派发不能再进入，并且全部
 * 原SDK已停止且无写效果。单个SDK取消、Future取消和新owner不满足本合同。
 * 同一流水线的全部确切任务绑定均须声明此能力，语义由原任务及handler版本固定。
 */
public interface ExecutionStopRecoveryTaskFactory extends StopRecoveryTaskFactory { }

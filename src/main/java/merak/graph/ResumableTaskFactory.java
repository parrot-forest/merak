package merak.graph;

import merak.api.*;
import java.util.function.Function;

/**
 * 显式恢复合同：重建同一在飞attempt，body必须使用已提交状态/幂等或对账，不能盲重放效果。
 * 单任务RECONCILE写节点还可声明重试；每次重入都须先对账，只有确认未发生且围栏旧请求后才可再次调用。
 */
public interface ResumableTaskFactory extends Function<Values, Task> { }

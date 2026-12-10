# 异步任务与统一生命周期

本文是2.0当前合同。`AsyncTask extends Task`与`PreparedAsyncTask`进入唯一`MerakEngine`，由共享`TaskLifecycle`、`TaskDispatcher`、`DispatchGate`和`WorkScope`执行；AKKA和EXECUTOR只承载控制消息。正式配置及可编译示例见[运行时指南](PLUGGABLE-RUNTIME-GUIDE.md)与[AsyncTaskExample](../examples/consumer/src/main/java/example/AsyncTaskExample.java)。此前1.x设计、数字和失败已单独归档，不作为当前入口。

## 输入与结果

同步任务、策略和pre/post只使用`MerakTaskContext`；异步body接收不可变`AsyncTaskContext`快照。`AsyncTask.execute`明确拒绝直接同步调用，这是当前异步接口的执行约束；运行时调用`executeAsync`，不提供旧上下文或生命周期包装。

`TaskOutcome`是本任务的局部贡献，按流水线顺序合入当前节点；不重复发送祖先贡献。失败尝试的局部结果不发布，成功节点在输出合同和持久确认通过后才可观察。外层容器是快照，业务payload仍由宿主管理并发安全。

pre成功进入后，body完成、跳过或失败均按统一合同执行适用post一次；pre本身抛错不执行post。body与post都失败时保留body主因，post为suppressed。异步策略使用`AsyncStrategyTask`，与普通任务共用同一实例占用和流水线，不并发复用可变任务对象。

## 执行域、排队与期限

工厂、pre、发起、合入结果、post及后续任务在该节点选中的执行域运行，owner只处理控制事件。平台、原生异步与受限虚拟执行共用同一准入和真实结算合同。额外执行域由宿主登记版本和额度，引擎内共享，不为每个运行复制线程池。

外部stage等待释放发起资源；完成回调只发布已预留的通知义务，续跑在原域重新准入，不在SDK回调或owner上执行post。完成消息、SDK结算、定时唤醒与存储回执使用效果前预留的有界控制信用，普通队列满不丢弃已接受完成。

续跑用同一`queueTimeout`建立本次排队预算；它不重置原attempt执行期限、重试累计预算或作业总deadline。实例占用、异步登记与待完成清理持续到真实收尾，旧attempt通知不能释放新代际的租约。Java17对虚拟执行明确拒绝；Java21先取得总额度再创建虚拟线程。

## 取消与外部效果

取消、线程中断和Future取消都是请求，不是SDK或执行栈已停止的证明。只有本地真实退出，或具备正式确认能力且本次操作满足确认条件，才按相应账本释放资源；未知费用和写效果继续查询、围栏与结算。

取消后的post、迟到SDK用量和持久回执仍遵守原身份/owner epoch及预算，不重开终态或退回未知消耗。原生异步不把阻塞SDK自动变成异步；同步SDK应使用有界卸载，等待/取消能力由宿主准确声明。

## 恢复与验证

持久运行只保存当前显式数据格式和确切任务/图/handler/执行配置版本；不保存stage、线程或业务闭包。恢复前核对能力与效果合同，未知写效果先查询/围栏，不能因一次重试声明盲目重放。完整合同见[持久运行](DURABLE-RUNTIME.md)、[停止恢复](SDK-STOP-RECOVERY.md)和[策略生命周期](STRATEGY-TASK-MIGRATION.md)。

当前v13十个核心配置、三SDK真实类型及全部消费者分别留证；共同测试与机制专属覆盖分开统计。正式性能和长稳见[实测报告](PLUGGABLE-RUNTIME-PERFORMANCE-REPORT.md)，完整资格及原成功/失败见[任务清单](TASKS.md)。

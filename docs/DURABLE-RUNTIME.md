# 统一运行时的公开持久入口

`MerakEngine`通过宿主提供的`RunStore`、`GraphRegistry`和`DurabilityOptions`使用持久合同。默认`submit`执行内存任务，`submitDurable`显式进入持久路径。两后端共用`RunController`、`RunRecovery`、存储事务与业务内核，存储组件不调度另一份图。完整可编译流程见[DurableRuntimeConsumerTest](../examples/consumer/src/test/java/example/DurableRuntimeConsumerTest.java)。

## 准备与准入

宿主提供DataSource/JDBC驱动、确切任务/图/handler版本，以及满足能力和版本的执行配置目录。H2 2.4.240用于当前真实JDBC/文件强杀验证，不成为运行库内置驱动。启动先在独立存储执行面初始化并校验结构、版本和能力，错误明确失败。

可恢复图须发布确切引用，任务声明效果与恢复合同，参数及输出为允许的显式数据。预检在claim、工厂或SDK副作用前完成；不把匿名闭包、任意对象或未声明效果自动转换为可恢复数据。当前格式与旧数据隔离，备份/独立还原和双向回退步骤见[迁移说明](../MIGRATION.md)。

`submitDurable`返回`CompletionStage<JobHandle>`，初始快照/outbox事务确认后才交付句柄。事务结果未知时不发布虚假接纳；后续状态查询只读取`CommittedRunView`已确认投影，不泄漏owner待提交候选。

## 提交屏障与效果

每次事务保持checkpoint、输入eventId去重、RunEvent outbox及存储修订一致。提交屏障期间普通推进有界等待，取消、暂停和总期限仍由同一owner协议裁定；确认后才公开新状态、事件或派发下一步。存储回执使用效果前取得的控制信用，不靠队列满后的重投猜测成功。

四模式动态图的生成正文、manifest、修订、代际、停止/审批身份及累计预算进入同一事务。候选失败保留已提交结构，不回退已经消费的预算；不能通过降版、补字段或重编译不同图让旧候选复活。

未知写效果依照同一操作键查询或围栏，声明IDEMPOTENT本身不证明远端幂等已实现。SDK真实结果、取消确认及迟到用量按原账本结算；没有足够证据时明确保留未知，禁止盲目重发或退款制造一致性。

## 暂停、同后端及跨后端接管

先等待`suspend(runId)`的正式暂停/停止合同完成，再由目标`resume(runId, options)`显式接管；可在AKKA与EXECUTOR间双向进行。目标须满足来源的确切图、handler、任务、默认执行域及版本能力，校验先于claim和派发。该能力是暂停后的接管，运行中热切换不在本次合同内。

接管增加owner epoch，保留原run、操作键、修订/代际、期限、已用预算和审批消费。旧owner及迟到回调不能覆盖新提交，旧审批身份不能冒用。停机时间消耗原剩余额度，不重置重试或续跑期限；已完成节点和已确认效果不重放。

## 格式、保留与故障

JDBC schema只接受2，GraphPlan为17、Agent会话为7，操作身份为带显式generation的`merak.operation.v2`；其它嵌套checkpoint各自核当前版本。没有旧reader/writer、自动升级、补字段或自动重置旧库。快照不保存ActorRef、Future、线程或业务闭包。

活动运行、outbox与接收回执排空、退休墓碑和归档保留分别核对。物理数据库文件可能保留历史分配空间，逻辑排空不等于自动缩小；物理回收由宿主在一致性备份和停止条件满足后维护。[保留合同](RUN-RETENTION.md)与[存储合同](RUN-STORE.md)说明具体边界。

当前完整矩阵覆盖同/跨后端接管、提交前后真实子进程强杀、UNKNOWN_COMMIT、旧owner、未知效果及旧格式效果前拒绝；内存H2两次审批/预算接管和真文件强杀分开登记。原15秒改图超时原因仍未知，当前成功不证明历史根因修复。逐项结果见[最终验收](RUNTIME-FINAL-ACCEPTANCE.md)，原件和真实一小时见[性能/长稳报告](PLUGGABLE-RUNTIME-PERFORMANCE-REPORT.md)。

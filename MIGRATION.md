# 2.0 统一运行时迁移

本版本只保留一套正式 API、配置和持久格式。遇到旧用法应修改调用方，
不增加弃用转发、旧字段别名、双 codec 或兼容模块。当前接入代码见
[运行时指南](docs/PLUGGABLE-RUNTIME-GUIDE.md)，低层任务调整见
[低层迁移](docs/LOW-LEVEL-MIGRATION.md)，全部删除项见
[清理合同](docs/RUNTIME-CLEANUP-CONTRACT.json)。

## 模块与入口

公共坐标前缀为 `io.github.actoragentgraph`，当前版本 `2.0.0-SNAPSHOT`。
使用 `merak-bom` 管理版本，选择 `merak-runtime-core` 和需要的协调后端：
`merak-runtime-akka` 或 `merak-runtime-executor`。同宿主需要两种实现时可以同时安装。
Java 21 的受限虚拟执行另加 `merak-dispatch-virtual`，公共 API 的最低版本仍是 Java 17。
旧聚合单 JAR 坐标已经退出正式构建，不提供同名坐标壳。

唯一入口仍为 `MerakEngine`。图、任务、策略、参数与结果共用 `merak.api` 和 `merak.graph`；
`merak.internal` 是实现细节。宿主通过 `RuntimeConfiguration` 选择协调后端，通过执行配置目录
选择节点资源域，两者独立。不能再用一个旧 executorType 开关同时表达这两个维度。

## 调用方必须修改的合同

| 原用法或概念 | 正式用法 |
| --- | --- |
| 多套引擎、直接操作低层 Actor 执行器 | `MerakEngine.submit`、`JobHandle` 及统一快照 |
| 无版本任务登记、解析或可空绑定描述 | `TaskRegistry.registerVersion`、确切 `TaskReference` 和 `bind` |
| JSON 省略任务版本 | 每个任务声明确切版本；缺失时拒绝文档 |
| 多种任务上下文与生命周期包装 | `MerakTaskContext`；同步与异步共用正式生命周期 |
| 三字段节点执行策略 | 四字段 `NodeExecutionPolicy`，末字段是执行配置引用 |
| 未声明取消能力或隐式停止确认 | 显式 `CancellationCapability`；确认必须有实际停止证明 |
| 将 Future.cancel 或线程中断当作远端停止 | 等待真实退出/确认，未知费用或效果继续对账 |
| 以 Actor 数量投影业务节点数 | 业务 `ResourceStatistics` 与后端 `BackendStatistics` 分开 |
| 后端分散的控制占用字段 | `BackendStatistics.controlTraffic()` 的消息与唤醒分类 |
| 应用信息占位类型、`JobContext.appInfo` | 已删除；宿主业务信息作为正式参数和上下文数据 |
| 停止能力的重复同义方法 | 只使用正式停止合同，不保留转发方法 |

代码构图的匿名任务工厂仍适用于内存运行。发布或恢复时必须使用确切的任务、图及 handler 版本；
不能给不透明对象补一个默认版本就宣称可以持久恢复。策略子类、起止钩子和整节点覆写
由同一编译及执行内核支持，不能依赖已删除的上下文包装或旧构造器。

## 图、Agent 与持久数据

GraphPlan 的正式格式为 17，Agent 会话为 7，操作身份统一包含 generation，包括 0。
旧 reader、writer、默认字段省略器与旧操作身份分支已经移除。
其它嵌套 checkpoint 同样只接受各自当前版本，不能把外层版本相同当作内层兼容证明。

旧数据和旧制品应在独立目录保留并标明原版本；本版本不读取或自动重置它们。
跨后端接管针对正式当前格式：暂停旧 owner，在目标宿主提供一致的任务/图/执行配置目录，
再调用统一恢复入口。运行中不停机换后端、多机集群迁移不属于该能力。

迁移时按以下顺序操作：

1. 停止旧版本接收新运行，等待其暂停、真实停止和外部效果对账结束，再关闭旧宿主。
2. 使用数据库提供的停机备份或一致性备份保存旧库、原版本制品和任务/图目录，记录各自摘要；先在独立恢复目录验证备份可还原。不要在仍有写入时直接复制数据库文件。
3. 为2.0创建独立存储目录或数据库。旧格式只用于确认会在claim、工厂或外部调用前被拒绝，失败后核对原数据未变；不能通过改版本号、清空表或重置运行伪造迁移。
4. 旧运行需要继续执行时，使用旧制品及其匹配目录，在独立还原的旧库上恢复；不要让新旧宿主同时拥有同一库，也不要把新格式回灌旧版本。

新格式内的后端回退使用统一接管合同：源引擎的`suspend(runId)`完成后，目标提供相同的确切任务、图、handler及执行配置版本，调用`resume(runId, options)`并显式选择目标后端；需要返回原后端时重复暂停与接管。两次接管仍沿用原runId、期限、预算和操作键，旧审批身份及旧owner回调失效，未知远端效果先查询/围栏再继续。回退前保留一致性快照并核对费用、工具效果和审批状态，不能靠退款或重放写操作制造一致性。

真实验证中，`JdbcRunRetentionTest.rejectedOldFileAndItsSeparatelyRestoredBackupKeepTheirData`使用独立文件及还原副本核旧格式拒绝后数据保持；`CrossBackendAgentEvolutionRecoveryTest.generatedPlanAndWriteApprovalSurviveRoundTripWithoutReplayingEffectsOrRefundingBudget`覆盖四模式及双向两次接管的写审批/预算。后者使用内存H2，文件强杀另由DurableRuntime/AsyncRecovery/Outbox与TerminalState的Crash套件验证，两类证据分别登记。

业务节点和 Agent 可返回新子图、未来拓扑 PATCH、同 run 新图段或自身重写计划。
它们继续使用原 runId、期限、预算和授权，不能重置消费额度或绕过工具审批。
结构改变后查询有效计划和拓扑，不把初始 `plan()` 当作当前结构。

## 验证与发布

先运行全部调用方编译，再执行完整后端/资源组合、跨后端恢复和故障矩阵。
三框架适配器使用其真实 SDK 类型和本地模型替身验证接入；本轮不调用付费模型。
完整功能、成本、容量、真实长稳和独立交付分别验收，任务状态与原件摘要见 `docs/TASKS.md`。


终态结果采用一次破坏迁移，使用唯一不可变MerakJobResult及Status/cause/result。已删除旧结果子类、可变工厂、getter转发以及MerakValue/JobResult空壳。调用方通过Values读取默认/命名槽，
需要修改时取独立ValueMap副本；完整元数据工厂不再提供省略字段的转发重载。

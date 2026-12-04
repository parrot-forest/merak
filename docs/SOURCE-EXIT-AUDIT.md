# 当前源码、单一运行时与迁移退出审计

当前v7 JDK语法树清单为710个Java文件；真实二进制反射清单为366个公开类型、6565个
可见方法条目。`evolution-c24-v7-inventory`已核源码集合/摘要及全部迁移目标十项，
完整行为另由双JDK各4494、两配置JAR各330、需求审计及真实长稳证明。
以下P9数字和原件保留其历史限定结论，不作当前新增能力证明。

P9当时JDK语法树清单为492个Java文件；真实二进制反射清单为305个公开类型、5571个
可见方法条目（含继承/桥接/Lombok，不等于手写方法数）。原始XML及全部源码SHA见
`docs/evidence/p9-source-inventory`，不改写P0的API兼容基线。

`tools/audit_inventory.py`实际校验当前源码集合/摘要、迁移目标、替代目标及能力声明归属。
两份来源清单保留原始SHA和编号，新增currentReview链接当前实现及本审计；
不因文件存在就把851个来源声明的execution_verified一律改true。

## 空壳与重复入口

原122文件中75保留、47合并。47个原目标路径全部不存在，所有替代实现/测试路径存在。
旧Actor系统、Job/JobId/JobStatus、Executor/StreamExecutor、资源池、旧消息/监控链
及其直接测试已并入唯一入口；没有添加第二个执行器以维持历史名称。

`UnifiedExecutionTest.obsoleteRuntimeAndDuplicateApiTypesAreNotShipped`实际类加载拒绝
GraphEngine、重复graph.api、旧Job模型、MerakActorSystem和ActorJobExecutor。
消费者也从真实JAR核对入口与执行；最新双JDK完整库及默认/宿主消费者均包含该合同。

`MerakEngine → ActorRuntime → ExecutionActors/ExecutionCoordinator` 分别承担同一
运行时的准入/生命周期、协议所有者和图状态计算，不提供另一套宿主入口。
AgentJobs生成普通MerakJob；动态孩子、Loop、等待与耐久恢复均复用此owner树和额度。
TaskGraphCompiler/StrategyGraphs/JsonGraphParser只构图，不创建执行系统。

源码中的有限空钩子和显式拒绝经过归类：

| 位置 | 保留理由 |
|---|---|
| Task的pre/post及策略起止/输入输出钩子 | 宿主扩展合同；默认无行为不是缺失执行器 |
| AsyncTask/PreparedAsyncTask/RuntimeTaskSequence的同步execute拒绝 | 强制由唯一异步/准备流水线调用 |
| 手工构造JobHandle/Context的observe/signal/cancel登记拒绝 | 手工对象没有运行时能力，不伪造控制 |
| RunStore可选reconcile/retention默认拒绝 | 保留第三方SPI兼容；JdbcRunStore提供实现并通过事务/强杀/维护合同 |
| 只读registry/终态容器的修改拒绝 | 防止跨运行或终态修改，非占位能力 |
| 旧TaskNode任意ReadyDetector/monitor/未声明路由拒绝 | 无安全声明的旧协议在业务前失败；声明分支/join有实际适配 |

本轮无需再删有效兼容API；已替代的47项仍不存在。返回null的内部查询/容量失败及
回调Void值不按文本匹配误判为未实现。

## 来源对账与行为证据

原134文件、851声明全部仍可归属；7个业务适配来源和1个宿主集成来源提炼为通用
输入/输出、混合策略图和消费者场景，业务框架/私有服务不进入库。
原103主源码及相关测试的保留/合并映射由MigrationCompletenessTest遍历验证；
公开签名由PublicApiCompatibilityTest逐成员校验，README五段Java由
DocumentationExamplesTest直接提取编译运行。文档修正后3项相关测试通过。

行为退出按阶段合同：

- 现有能力：CURRENT-CAPABILITIES、CURRENT-ARCHITECTURE、API-CONTRACT、CURRENT-OPTIMIZATION-REPORT。
- 预算/取消/所有权/编译/异步/分支/动态图：PHASE-EXIT-AUDIT及各专题合同。
- Agent：AGENT-RUNTIME-DESIGN逐项退出审计，包括权限/schema、预算、取消、会话及宿主私有状态边界。
- 持久恢复：DURABLE-RUNTIME、DURABLE-CRASH-TESTS、RUN-RETENTION，包括真实SDK前后强杀和驱动回退反例。
- 指标/观察/trace：OBSERVABILITY；最终性能和真实时长资源门槛：RUNTIME-QUALIFICATION。

结构审计不代替行为证据。p9-final-jdk17-host和p9-final-jdk21-host各1537库、59默认
消费者、59宿主消费者，无失败/错误/跳过；原行85%、分支75%门禁通过。
源码、路径和制品的来源扫描，以及干净目录独立构建，按T10-10/T10-11分别裁定。

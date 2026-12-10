# T13历史动态图源码及API索引

> 本页对应T13原候选及原语法树/反射清单，不是2.0当前源码或兼容基线。当前源码见[实时结构清单](current-source-inventory.xml)，当前正式用法与资格见[指南](../PLUGGABLE-RUNTIME-GUIDE.md)和[最终验收](../RUNTIME-FINAL-ACCEPTANCE.md)。

本索引对应T13原冻结候选。新生成的[源码AST](runtime-graph-evolution-source.xml.gz)覆盖
710个Java文件，含生产、库测试和独立消费者；[实际JAR可见API](runtime-graph-evolution-public-api.xml)
登记366个public类型、6565条可见方法项。方法项包括继承、Lombok和桥接方法，不等于
6565个独立业务功能，也不代表所有测试或最终资格已通过。

原`current-public-api.xml`继续作为固定的迁移兼容基线，供`PublicApiCompatibilityTest`
检查删除/改签名，不把它替换成新清单来掩盖兼容变化。新增清单描述本次实际制品。
结构核对十项校验通过，原件已单独本地归档；验收摘要见
`docs/evidence/release-verification/report.json`。
真实行为与阶段退出仍以[TASKS](../TASKS.md)及[逐项验收](../RUNTIME-GRAPH-EVOLUTION-ACCEPTANCE.md)为准。

## 公开入口

| 类型或能力组 | 责任 |
|---|---|
| `MerakEngine` / `MerakJob` / `JobHandle` | 唯一提交、取消、暂停/接管、查询入口；没有另一套动态图引擎 |
| `GraphDocument` / `GraphPatch` | 冻结纯数据正文或整份结构事务，保schema、配置、绑定及数值类型 |
| `GraphEvolutionRequest` / `GraphEvolutionMode` | 显式表达子图、尾段、自身重写或未来拓扑修改及原scope修订 |
| `GraphEvolutionPolicy` / `GraphEvolutionAuthorization` | 冻结确切能力、效果、模式、嵌套与授权合同，拒绝计划自抬权限 |
| `GraphEvolutionAccess` / `PrepareEvolutionRequest` / `PreparedEvolution` | 原owner签发未来屏障及停止租约，绑定scope、attempt、版本和期限 |
| `GraphEvolutionResult` / `GraphEvolutionException` | 显式结果/拒绝分类；PATCH接纳与未来节点终态分别表达 |
| `AgentGraphPolicy` / `AgentAction.EvolveGraph` | 把模型计划接到原任务图运行时；工具继续使用原SDK授权/预算/结算 |
| `GraphEvolutionQuery` / `GraphEvolutionSnapshot` / `ScopeTopologySnapshot` | 有界纯元数据、当前/历史拓扑、原操作hash和修订查询 |
| `GraphEvolutionUsage` | 同run累计定义/实例/尝试/深度/正文/尾段/重写计量，不因删除返还历史 |
| `RunStore` / `RunArchive` / `RunRetirement` | 原子存储、完整归档、有界退休与墓碑；数据库驱动由宿主提供 |

版本工厂和组合能力仍由`TaskRegistry`登记；`TaskDescriptor`必须如实声明效果、恢复
与停止合同。普通Task、AsyncTask和策略Task使用相同上下文与节点生命周期。
完整接入方式见[中文指南](../RUNTIME-GRAPH-EVOLUTION-USAGE.md)。

## 核心实现

| 源文件组 | 运行时职责 |
|---|---|
| `GraphDocument` / `GraphPatch` / `JsonGraphParser` / `TaskComposition` | 结构、schema及递归组合校验；不执行业务工厂 |
| `EvolutionOperations` / `EvolutionBudget` / `RunResources` | 冻结候选、操作幂等、累计与临时额度，接纳后的定义计量 |
| `ExecutionCoordinator` / `RuntimeTopology` / `NodeSnapshotIndex` | 原协调器的拓扑修订、代际/实例、ready与完整查询发布 |
| `DispatchGate` / `ExecutionActors` | worker claim/撤回、同owner提交、停止证明、确认后派发及迟到围栏 |
| `AgentController` / `AgentSessionState` | 图计划反馈/有限修正、逐工具批准、原模型/工具账本、SDK对账和费用结算 |
| `EvolutionRequestCheckpoint` / `EvolutionControlCheckpoint` / `ScopeHistoryCheckpoint` | 正文、控制阶段与纯历史的编码和严格恢复校验 |
| `AttemptEffectCheckpoint` / `StopRecoveryCheckpoint` | 原意图和效果证明、历史SDK恢复绑定与原冻结视图 |
| `JdbcRunStore` / `RunArchive` | 正文/拓扑/状态/预算/outbox同事务，归档退休及拒绝旧事件重建 |

上述内部类不是新的宿主API。调用方通过公开上下文、策略、句柄和存储合同接线，
不依赖`merak.internal`的实现布局。

## 实际串联证据

`EvolvingAgentWorkflowConsumerTest`通过实际JAR执行“模型生成搜索/比较图→按真实搜索
输出再生成验证子图→结果驱动replaceRegion和显式绑定→模型再生成尾段→完成”。
两种规模交叉成功、两次暂停、两阶段取消和真正子JVM强杀，共12场景。

`ComposedEvolutionWorkflowConsumerTest`在四模式中新生成混合流水线，按同步→异步→
策略→宿主组合执行，私有结构里真正运行多项FanOut及每项两轮Loop，共8场景。
该组合能力本身使用宿主冻结定义；它单独不证明任意运行时正文生成，须结合前一个
结果驱动新正文流程及全入口变长拓扑矩阵核验。

源码映射和强杀/退役/预算实际断言见C20、C21、C22审查文档。当前正式成本、CPU回退
分析、真实60分钟混合长稳和独立交付未全部退出；结构清单不替代这些必需证据。

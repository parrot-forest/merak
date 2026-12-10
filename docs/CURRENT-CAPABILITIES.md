# P0历史能力与当时迁移合同

> 历史说明：本页只记录相应旧候选、日期和批次；旧类型、构造器、命令及当时未完成状态均不属于2.0现行用法。当前接入见[运行时指南](PLUGGABLE-RUNTIME-GUIDE.md)，当前资格见[最终验收](RUNTIME-FINAL-ACCEPTANCE.md)。

> 本页为历史候选的分析/测量原件说明，保留当时类型、命令、格式和未完成状态，不是2.0当前接入或兼容合同。当前入口见[运行时指南](PLUGGABLE-RUNTIME-GUIDE.md)，实际资格见[最终验收](RUNTIME-FINAL-ACCEPTANCE.md)。

分析候选为实施前 `f7dd96b`。本文记录实际代码路径和缺口，不把目标设计写成已有能力。双 JDK 基线见 `evidence/baseline-initial`，新增七反例断言见 `evidence/seven-defects-red`。

本文保留P0分析时的行为与缺口。P1/P1A修复后的当前行为以[使用文档](../README.md)和[优化报告](CURRENT-OPTIMIZATION-REPORT.md)为准；最新增量清单在`evidence/optimization-inventory`，没有覆盖原P0登记。

## 清单口径

- `capability-inventory.json` 对账分析材料中的 134 个文件页、851 个显式声明，保留文件/方法摘要与行号。外部业务适配只登记中性编号、摘要、通用合同及替代场景，不带入业务类或私有依赖。
- `migration-inventory.json` 继续登记 103 个原主文件与 19 个包内测试文件；不能替代行为验收。
- `current-analysis-inventory.json` 关联当前文件、显式方法、公开制品 API 和 E01–E16 领域分析。XML 中的词法调用不代表实际调用时序。
- `analysis/current-public-api.xml` 包含 Lombok、record、enum 生成 API 和继承方法；同一继承方法可出现在多个类型下，不能将条目数当成独立功能数。
- `analysis/domain-review.json` 与 `optimization-backlog.json` 记录每个领域的处置任务。完成分析不代表该任务通过。

## 有效行为与处理

| 能力组 | 实际合同与兼容级别 | 实现/验收位置 |
|---|---|---|
| 引擎生命周期 | 行为保留：一次启动、幂等关闭；未启动/已关闭提交拒绝 | MerakEngine，FailureAndLifecycleTest |
| 代码图与 JSON | 行为保留：编译成同一静态图，白名单工厂 | graph 包，GraphTest / JsonGraphParserTest |
| 策略 Dag | 适配迁移：0 起点、-1 终点、双向一致边，编译为命名图 | TaskGraphCompiler，UnifiedStrategyContractTest |
| 多根多终点 | 行为保留：所有节点执行，所有成功才成功；允许不连通分量 | ActorAgentGraph，GraphTest |
| 节点内流水线 | 行为保留：同一局部上下文串行执行，可混合 lambda 和策略 | ExecutionActors，PipelineExecutionTest / UnifiedExecutionTest |
| pre=false | 行为保留：跳过本任务 execute，仍 post，不等于分支 SKIPPED | 两条生命周期适配，UnifiedStrategyContractTest |
| execute 失败收尾 | 修复缺陷：post 在 finally，次级失败为 suppressed | Task.executeWithLifecycle / NodeActor |
| 执行前验证 | 修复缺陷：策略 verifyBeforeExecute 实际调用，失败不执行业务 | Task，UnifiedStrategyContractTest |
| 起止钩子 | 适配迁移：策略 Dag 的 onStart/onEnd 有效；代码图策略起止尚未等价接通 | T01-05 |
| 完整输入集钩子 | 行为保留：策略 Dag 先完整输入集再 onReady，再执行 | TaskGraphCompiler |
| 单输入钩子 | 尚未完整承接：onInput 未在现有适配路径触发 | T01-08 |
| Task 级输入/输出钩子 | 原路径也未完整接通；需明确新合同再实现，不能声称等价保留 | T01-08 / T02-05 |
| 节点输出钩子 | 适配迁移：当前 payload 是 Values；自定义业务 payload 必须转换 | TaskGraphCompiler，T01-08 |
| onToOutNode | 当前明确不支持：自定义路由在编译时拒绝；将转为有封口信号的分支 | T06-01 / T06-06 |
| ReadyDetector | 当前只支持标准 all-of；任意自定义检测器拒绝 | T06-03 / T06-06 |
| monitor | 原接收端不完整；当前开关未接通。改为隔离事件观察，先拒绝静默配置 | T01-08 / T03-09 |
| typed 参数和默认槽 | 行为保留：命名 Map 和单一默认 Object 槽分别存在，不是每类型各一槽 | ValueMap / TaskContext，MerakTaskContextContractTest |
| named 输入 | 行为保留：只读直接前驱输出；非前驱报错，祖先结果另有视图 | MerakTaskContext |
| 整数输入 | 适配迁移：策略 Dag 有确定编号；命名图 fallback 冲突待修 | T01-06 |
| Copy 与 alias | 外层浅复制；outputIsInput 是别名，payload 不深拷贝；合并顺序待统一 | T02-06 |
| 结果汇合 | 当前按图声明顺序，后声明覆盖；Bridge重贡献祖先缺陷待修 | T01-04 |
| 部分结果 | 行为保留：只发布成功节点，失败节点局部写入不发布；默认槽被cause覆盖待修 | T01-02 |
| 静态结果工厂 | timeout 状态和异常已复现错误；需分离异常、配置超时、实际耗时 | T01-01 |
| 多观察者结果 | 当前可变对象共享，属于待修缺陷；采用独立兼容视图 | T01-03 |
| 参数/ExtData/管理元信息 | 策略 Dag 有值；代码图策略元信息不完整，包装状态入口分裂 | T01-05 |
| 反射工厂与注解 | 统一为实例登记与冻结快照，静态登记删除，解析器显式接收快照 | T02-04 / T04-06 |
| parser/scheduler | 适配迁移：提交线程编译，scheduler加锁；冻结与实例化仍待改进 | T01-07 / T04-07 |
| Job 复用 | 行为保留：同一对象顺序复用；并发复用拒绝，运行身份独立 UUID | UnifiedExecutionTest |
| 取消和超时 | 修复缺陷：请求中断并关闭工作登记，排队也消耗deadline；编译尚不计时 | WorkScope，T03-05 |
| reset/旧执行器 | 适配迁移：每次新runId/句柄，不能复活旧运行，不能直接操作Actor | MerakEngine / JobHandle |
| 时长与集合 | 修复缺陷：使用Duration，任务集合通过Iterable，不强转Map.values | BaselineDefectAcceptanceTest |
| Reporter/Listener | 有效完成通知映射Future/callback；隔离、有界事件及状态快照待补 | T03-03 / T03-09 |
| Store/Engine/策略空壳 | 原来未实现：无持久化、插件或其他执行器保证 | T02-11 / T09 |
| 异步方法/重试/动态图/Agent | 尚未实现；提交异步Future不等于异步任务 | T05–T09 |

## 包外场景的取舍

7 个外部适配文件（L001–L007）体现固定阶段的串行、并行、汇合，以及参数与结果映射。库只承接这些通用规则；业务 bean、业务 DTO、服务发现和业务结果包装留在宿主。1 个接入文件（L008）体现宿主引擎生命周期、超时设置和结果转换，消费者使用公开 API 验证。

原清单遗漏的 4 个包外测试均有单独记录：L112 为顶层测试套件、L114 为外部适配套件，它们的测试发现职责由 Surefire 默认发现替代；L113 为业务策略 Job 测试，通用参数/结果映射由 ConsumerTest 与 UnifiedExecutionTest 承接；L115 为宿主链管理测试，业务容器装配不进入库，引擎创建/关闭与请求映射由独立消费者验证。这是适配迁移，不宣称通用库运行了原业务容器。

## 七反例退出条件

`BaselineDefectAcceptanceTest` 每项测试行为而非旧类是否存在：重复前驱不提前就绪、replace容器隔离、timeout异常与状态、稀疏ID、复检不漏环、集合可枚举、实际运行时长单位。

首次新增断言运行 7 项，其中 timeout 工厂失败，其余通过；另 2 项可控测试工具测试通过。该批次保持失败原件，修复后必须产生新批次。辅助结构测试不能替代之后的完整引擎并发回归。

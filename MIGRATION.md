# 融合迁移说明

## 当前结构

现在只有一个 `MerakEngine`、一个配置类、一个 `MerakJob`、一个 `MerakJobResult` 和一个公开执行上下文 `MerakTaskContext`。代码图、JSON 图、策略子类及策略 Dag 共用统一的 Actor 调度、工作线程池和取消登记。

```text
代码图 / JSON 图 / 自定义 DSL + 策略 Dag
                   ↓
             TaskGraphCompiler
                   ↓
           同一种 ActorAgentGraph
                   ↓
          MerakEngine → ActorRuntime
                   ↓
      同一种 JobHandle 与 MerakJobResult
```

`merak.internal` 是实现细节，不是另一套供应用选择的 API。`merak.graph` 只负责图定义、任务工厂注册与解析，不包含引擎。

## 运行时动态图升级

静态节点和已有FanOut/Loop继续使用原入口。需要由本次业务结果生成新结构时，
才把控制节点改成`evolvingNode`并显式提供`GraphEvolutionPolicy`。计划使用确切
版本的任务能力、`GraphDocument`或`GraphPatch`；不需要登记所有可能的整图。
同步/异步/策略与Agent共用原MerakEngine，详见[接入指南](docs/RUNTIME-GRAPH-EVOLUTION-USAGE.md)。

`plan()`保留初始定义，运行时结构改从有效计划和拓扑接口查询。四模式共用原
runId、期限、权限、取消、累计预算和持久事务，旧owner/token不能控制新代际。
删除节点不删除其已发生效果，已领取任务替换必须取得显式停止/效果证明。
旧五类Agent动作保持，启用图权限后才增加第六类`EvolveGraph`（动作编码版本2）。
旧静态checkpoint按原版本/hash恢复；新生成结构要求保留确切任务/handler版本，
不得用新alias重新决定已保存计划。C22最终功能回归已退出，性能/长稳及最终独立
交付仍按TASKS逐项验收。本文件后面的历史格式变化不代表需要改写旧发布引用。

## 已合并内容

| 原内容 | 融合后处理 |
|---|---|
| 独立的第二引擎及配置 | 删除，能力并入 `merak.MerakEngine` / `MerakConfigurator` |
| 重复的 Job、Result、Context 包 | 删除，公开数据模型集中在 `merak.api` |
| 旧 ActorSystem、Executor、JobManagerActor、监督消息链 | 删除，调度与生命周期交由唯一运行时 |
| 原 Task / StrategyTask 子类 | 实现统一 Task 接口，直接用于代码图和 JSON 注册表 |
| 类型化参数、默认槽、前驱输入、输出和结果 | 保留于统一上下文及数据适配层 |
| 自定义 DSLParser / DAGScheduler | 引擎启动时固定快照，在专用有界池编译；新工厂每次创建实例，旧单例串行调用 |
| TaskNode / SerialPipelineTaskNode | 保留，作为已有策略 Dag 的构图方式，编译到同一运行时 |
| 图校验、并行汇合、冻结容器、队列和并发上限 | 接入唯一入口，所有任务类型共用 |
| 超时、取消、资源释放和回调 | 统一终态与协作中断，不再有两种运行语义 |

## 调用方需要调整

1. 引擎统一导入 `merak.MerakEngine`，配置导入 `merak.MerakConfigurator`。
2. Job、Result、Task、Values、JobHandle 和 MerakTaskContext 从 `merak.api` 导入。
3. 普通 Task 与策略子类可混合放入同一个图，不需要调用适配器或选执行器。
4. `runJob()` 被中断时抛出 `InterruptedException`，由调用方处理；中断不再转换成普通失败并吞掉。
5. 默认运行超时统一为 30 秒，所有未处理的任务失败均使 Job 失败。旧的吞异常继续开关与空壳执行器选项已移除。
6. 低层 ActorJobExecutor 不再提供直接提交、reset 或查询入口；统一使用 submit、JobHandle、状态结果和负载指标。

原始 TaskNode 的整数输入方法继续按其整数依赖工作；直接使用命名图时建议用 `ctx.input("source")`，不依赖隐式整数别名。可变策略节点每次请求新建；任务工厂为每次执行提供新 Task。

命名输入的自动整数重编号已移除，只有数字名与 `node.N` 提供整数别名；冲突在执行前拒绝。非数字节点调用 `getTaskIndex()` 会明确报不支持，使用 `nodeId()`。运行中的 `getJobParameter()` 不可修改，改为提交前配置Job参数或写本节点输出/结果。代码图策略现在接通起止钩子、ExtData与管理元信息，多层上下文包装的snapshot/import与泛型输入辅助方法也统一委托到同一局部状态。

策略图现在复制结构与流水线列表，原 TaskNode 不再作为运行实例。标准节点仍保留调用方显式提供的Task引用，顺序复用沿用其业务对象状态；需要每次新状态时为节点提供运行工厂，不能要求框架反射复制任意业务字段。自定义节点必须改用 `dag.addTaskNode(definition, runFactory)`，运行工厂在worker创建同类型、同结构但独立的节点和Task；重复返回定义或缓存运行节点、改边/编号/流水线类型均会失败。所有编译时可判定的不支持扩展在业务前拒绝，工厂返回值的有效性在实际创建时校验。共享同一可变策略Task的并发执行明确失败，使用工厂提供新实例。

## 扩展边界

已有的节点流水线、任务验证、接收输入、起止生命周期及输出钩子在编译适配后执行。动态改路由、自定义 ReadyDetector 不属于静态图能力，提交时明确拒绝，避免悄悄忽略。

Task 级输入/输出钩子此前声明但未接通，现在按README的生命周期实际调用，这是新增生效的扩展合同；覆盖这些方法的宿主需核对其代码。节点级 `onInput` 在所有依赖完成后按声明顺序重放，每个输入一次，不承诺并行到达时的即时回调。输入/输出 payload 使用 `Values`，自定义业务对象应放入其中的命名值。旧monitor消息协议明确拒绝；观察改用同一JobHandle的有界RunEvent订阅或持久outbox。

原有存储、策略插件等占位接口已按迁移清单移除或并入有效实现。持久恢复使用显式DurabilityOptions/RunStore及已发布版本图；FanOut/Loop用于声明组合，运行中生成新结构使用显式图演进协议。共享图定义、已执行历史和当前Java方法不会原地改写；分布式调度、外部副作用回滚和强行停止Java方法不在该合同内。

## 结果合同修复

引擎结果现在冻结外层数据；原先修改终态的代码改为 `result.result().toValueMap()`。通过默认槽读取引擎异常的代码改用 `cause()/exception()/getException()`，失败前的默认业务结果不会再被异常覆盖。`timeout(exception,millis)` 的阈值由 `configuredTimeout()` 读取，`getException()` 不再读取易被覆盖的数据槽。调用方主动创建的 `succeed/failed/timeout` 兼容工厂仍可编辑，显式传入的历史默认值保留。详情见 `docs/adr/002-terminal-result.md`。

入口校验统一拒绝纳秒范围溢出：原 `Duration.toNanos()` 的ArithmeticException现在包装为IllegalArgumentException并保留cause，TimeUnit转换不再饱和。默认parser/scheduler须在启动前完成注册；未启动时configuration()明确抛IllegalStateException，关闭后仍可查询已保存配置。运行标记不再参与MerakBaseJob的equals/hashCode。

图校验统一为纯拓扑分析，深图不再递归，也不修改TaskNode颜色。`JobInfo.checkJobInfo()` 的结构错误通过Try.failure返回，支持空边和稀疏编号，检查未知/重复/不一致边及索引失配。`JobTaskTricolorMarking` 作为兼容名称保留，实际使用局部颜色的迭代算法；返回真实DFS回边，不再把已处理的黑色后继误报为环，getCircle返回快照。`resetMarkColorWhite()`仍可手动调用，但校验不依赖它。

## 有界异步编译与总预算

`submit`现在在有界接收后返回JobHandle，parser/scheduler移到引擎专用编译池。已有同步`runJob`继续等待同一结果；异步调用不再因用户parser阻塞调用方。编译异常（包括Error）在已接收运行中统一为FAILED，编译超时为TIMED_OUT，关闭或取消为CANCELLED；原先依赖`submit`同步抛出parser Error或等待编译的代码应改为观察句柄结果。输入/引擎生命周期校验及活动Job配额拒绝仍可同步抛出。

超时自接收开始计时，包含编译和排队，不能再把慢编译视为免费时间。旧的“关闭期间编译调用最终被拒绝”改为“已接收运行有可查询的CANCELLED终态”。编译代码应响应中断；不响应时框架不能停止它，但保持线程数与排队数上限，且拒绝其迟到结果。

提交复制Job标量、参数容器、JSON树、Dag节点列表以及标准节点边数组/流水线列表，不反射复制Task和任意payload。自定义TaskNode、parser、scheduler及ExtData仍是扩展对象，不应在编译或运行期间从外部修改其业务状态。运行工厂在worker调用；自定义节点定义校验在有界编译池调用。

`JobHandle.snapshot()`是生命周期快照，`identitySnapshot()`是节点协议快照，两者计数不同：`transitionCount`只统计运行状态转换，`revision`统计节点激活/完成/终态提交，`lastSequence`还包含拒绝诊断。旧手工构造句柄可能没有这些快照。状态转换不触发宿主观察者代码，WAITING不代表结果完成；四种终态不能转换回RUNNING。

## 有界回调与事件观察

默认Future延续现在异步进入引擎有界回调池，不再在提交线程、结果发布线程或commonPool中内联用户函数。不能依赖`thenAccept`调用返回前已产生副作用，应等待返回的延续Future；显式指定Executor的Async方法仍由宿主调度。回调登记满时抛`RejectedExecutionException`，被跳过、取消的延续释放未使用的预留容量。`runJobWithCallBack`先预留容量再提交，拒绝不会启动该次业务。

内部结果不暴露为可编辑Future，`handle.await()`直接读取它，运行标记也在内部结果公开前释放。每次`completion()`提供独立视图，修改或取消该视图只影响调用方视图。每次提交预留首个视图的发布容量，额外的未完成观察视图也需准入；发布面满时新提交在业务前拒绝。`CompletableFuture.allOf/anyOf`等静态组合自行产生的普通Future由JDK管理，其同步延续可能占用结果发布线程；该执行面仍与Actor隔离且有界，已经接受的内部结果继续可读。

运行标记通过框架不可覆写的释放方法清理，不再在控制线程调用宿主可能覆写的`endRun()`。该方法是兼容的手工标记管理入口，不能作为框架业务收尾钩子；依赖覆写完成业务收尾的代码应迁移到callback或Future延续。手工调用`endRun()`仍会释放标记。

新增`events()/observe()`只读元数据接口。事件`sequence`为owner提交的严格递增序号，与引擎`identitySnapshot.lastSequence`对齐；`revision`仍为执行状态修订。订阅先重放有界历史再接实时事件，缓冲满丢最旧项并计数，不能把观察流当无损审计日志。显式退订不取消运行；终态后自动排空订阅。关闭后仍可读取已完成结果和事件快照，新默认回调/订阅登记明确拒绝，已有登记在总关闭预算内排空。

JSON解析新增明确资源上限，原先超出文档/图规模/深度/数值长度或标识符限制的输入现在拒绝。确有更大定义时由宿主显式配置Limits，白名单不放宽。浮点溢出和非零下溢不再静默转换，正常Double与负零表示保留；错误定位不回显原始token和异常链，使用JSON Pointer或行列号定位原文。

代码图和策略Dag新增运行时节点准入：`maxNodesPerRun/maxAdmittedNodes`默认10000/1000000。已知输入超限在提交时抛`RejectedExecutionException`，编译产物扩大后超限返回FAILED。`maxMaterializedNodes`默认4096，覆盖已创建与尚未setup的节点Actor预留；不足时FIFO等待，`maxResourceWaiters`默认1024，等待登记满产生FAILED。等待保留原deadline，取消不会重新开始预算。大图宿主应显式配置所需上限，不能仅放宽JSON限制。

结果现在等父Actor和其子Actor实际停止后才交付；收到结果时可立即复用`maxActiveJobs`及节点Actor许可。运行快照的终态可能先于资源释放可见，应以结果判断该次运行已完成Actor回收。`resourceStatistics()`区分准入节点、父/节点Actor预留、实际物化和等待数；它不把忽略中断而仍占线程的业务视为已退出，线程负载继续由工作统计提供。动态后代共享原累计额度；异步等待、外部在途、事件等待另有硬限额。持久暂停在提交及owner停止后释放本机额度，恢复重新校验。结果交付不等于未完成SDK或异步post已结束。

`migration-inventory.json` 保留原始 103 个主源码、19 个测试的来源 SHA-256。每项标注 retained（保留）或 merged（已合并），merged 列出实际接管功能的源码或测试位置。**它是迁移追踪表，不再要求把已经被替代的调度类继续打包。**

代码图增加GraphLimits默认结构上限，与JSON共用校验；整数输入别名冲突提前在build/parse时抛出，不再等提交后返回FAILED。需要更大规模时使用带Limits的Builder并调整运行额度。GraphPlan保留结构与可取得的任务绑定，但不能替代完整恢复身份；JobHandle.plan在编译未成功时为空。生成式Job通过MerakJob.generated提交，不能同时设置固定图或策略DSL。具体合同见[统一图计划](docs/GRAPH-PLAN.md)。

TaskRegistry新增registerVersion和确切版本解析，旧register/resolve不自动选择版本。登记类型/版本限制为非空且最多256字符；版本化配置须为有界、非null的JSON值并按schema深冻结，旧无版本resolve保留浅引用。计划导出升级formatVersion=5，equals包含任务绑定、配置/策略摘要、逻辑任务/执行工厂数量、值映射顺序、schema摘要和可选发布引用，原纯结构比较使用sameStructure；两者都不证明工厂行为一致或已具备持久恢复。见[任务注册合同](docs/TASK-REGISTRY.md)。

JSON的新图参数schema和显式绑定字段要求整数schemaVersion=1，旧字段无需添加版本。绑定不会替换原ctx.parameters/input/inheritedResult，新增ctx.boundInputs读取。未声明outputMapping保留原节点输出或Job结果合并；显式空映射表示空投影。缺失必需输入在工厂前失败，节点输出schema失败不发布其局部贡献，最终结果映射缺失可使成功运行转FAILED。GraphLimits/JSON Limits新增maxBindings默认100000，保留旧构造器与Builder默认；详见[图绑定合同](docs/GRAPH-BINDINGS.md)。

构建中的迁移测试会检查每个保留文件、合并目标，并验证重复引擎、旧执行链和重复数据包没有出现在产物中。

低层无行为类型和未调用钩子的逐项保留/弃用路径见[低层迁移](docs/LOW-LEVEL-MIGRATION.md)。策略`taskId()`在未初始化策略名时现抛`IllegalStateException`，替代只在开启assert时生效的检查。`ValueMap`/`Values`的`toString()`只返回数量/标志，业务内容应通过显式getter读取；缺失/错型的Option读取不再打印warn堆栈。引擎指标已接入`engine.metrics()`，日志每运行最多32条debug元信息并恢复MDC；移除Guava与commons直接依赖，需要这两个库的宿主应自行声明。

旧全局Task/parser/scheduler登记现只影响之后启动的兼容引擎；运行中的静态查询固定到所属引擎快照，不能依赖热覆盖影响在飞或已启动引擎。新项目使用ExtensionRegistry显式实例登记和parser/scheduler每次编译工厂；工厂不得反复返回缓存实例，原始工厂失败属于运行失败。旧单例parser现在也串行化，需并行编译时改用工厂。锁等待响应取消和总deadline，实际执行的阻塞方法仍须宿主响应中断。

默认引擎注解发现只填充本地快照，不再自动改写全局TaskFactory；宿主线程使用engine.extensions().newTask明确构造，旧AnnotationProcesser.process仍可显式全局登记。编译/节点同步调用栈内的静态登记或注销明确拒绝，构图及worker中的静态解析读取引擎快照；自行异步派发的回调需显式传入registry。详细边界见[实例扩展合同](docs/EXTENSION-REGISTRY.md)。

版本化声明图可经GraphRegistry准备和发布；匿名/无版本工厂不会自动赋造版本，旧Dag可经显式声明及冻结声明工厂迁移。MerakJob.referenced在每次接收提交时固定alias/版本，未知引用同步拒绝；JSON graphRef在parse时固定，不能混入内联定义且受原Limits约束。配置摘要保留数值Java类型及容器顺序，改变配置会改变计划equals与definitionHash；handlerVersion须由宿主随实现变化升级。RunEvent新增可选graphReference并保留旧八参构造器，TaskPlan保留旧六参构造器。历史事件不事后补写身份，详见[图发布合同](docs/GRAPH-PUBLICATION.md)。

旧Dag每个逻辑Task现均计入taskCount/pipelineSize和GraphLimits，executionFactoryCount单列外层工厂。空中间流水线现在拒绝；直接DSL编译沿用默认每节点128逻辑任务上限，大流水线需显式StrategyGraphs.compile(name, dag, limits)预编译后提交，并配好运行节点额度。NodePlan原五/六/七参构造器保留，但旧Dag的pipelineSize从外层包装数改为真实逻辑任务数。

需要发布旧Dag时使用StrategyTaskDeclaration、StrategyNodeDeclaration和addDeclaredTaskNode，工厂实际接收冻结配置并返回新节点/Task。仅附加描述的原无参工厂或共享实例不能获得该发布身份；同图同类型/版本的实现和描述冲突在编译时拒绝。计划格式5新增策略管理摘要和工厂类别，会改变definitionHash，应发布新版本而非静默改写历史引用。详见[策略元数据合同](docs/STRATEGY-METADATA.md)。

GraphPlan格式7在格式6执行策略之外，新增完整NodeControls出口/join/失败
处理声明。即使沿用默认ALL_SUCCESS也须重新编译和准备发布图，不能把格式5/6旧摘要
填进新引用。旧Node/NodePlan构造器保留默认控制，TaskOutcome原两参数构造器保留。
schemaVersion继续为1，旧无版本JSON明确拒绝controls。条件选择只引用声明出口，
ALL_TERMINAL不自动吞掉失败，ANY_SUCCESS按owner接纳顺序冻结胜者，其余分支继续。
任务取消异常现在明确记录为节点CANCELLED，未处理时仍沿用作业FAILED；外部请求
是否停止仍由原取消确认合同裁定。详见[分支与汇合](docs/BRANCHES-AND-JOINS.md)。

GraphPlan格式8曾加入StrategyPlan.control完整描述旧路由和就绪适配，再次改变发布
摘要。StrategyPlan原四参数构造器、StrategyNodeDeclaration原两参数构造器仍保留。
旧onToOutNode需显式FILTER_DECLARED_OUTPUTS，只过滤本次提供的安全整数ID边；
DECLARED_JOIN明确替换原ReadyDetector/onReady而不调用它们，运行工厂必须返回新节点。
不能翻译成Join的事件就绪仍需后续等待能力，不把false解释成永久等待。

静态GraphPlan保留格式10：格式9加入fanOuts模板摘要/限制/失败政策，格式10加入loops
模板与硬预算。需重新准备发布引用，不能沿用历史摘要；格式5/6/7/8/9的固定摘要
夹具仍可核对，未悄悄改写过去的身份。旧Node/NodePlan及TaskOutcome构造器保留默认
空声明，但record组件、equals和JSON元数据增加了字段，反射接入方应显式适配。

fanOutNode和loopNode通过同一JobActor执行子scope。NodeState/AttemptState新增
CHILD_WAIT，switch穷举需适配；根节点快照键仍为原ID，子实例键为完整逻辑路径加ID。
plan不随运行物化改写，动态批次和循环状态另由JobHandle.fanOutSnapshots及
loopSnapshots查询。只有最后一个执行任务可请求动态控制，不能在父worker中阻塞
等待孩子结果。父取消关闭所有后代，外部操作仍须完成或显式取消确认才返还额度。

循环用LoopStep明确CONTINUE/FINISH，LoopRequest.finished支持真正零轮，普通请求
至少一轮。轮数及直接模板节点数按NodeIdentity/声明名跨父重试累计，重试不会重新
获得已花费额度。父重试递归要求所有潜在子模板效果安全；子图值及carry是有界JSON
深快照，任意业务对象不能进入控制数据。详见[动态子图](docs/FAN-OUT.md)和
[循环合同](docs/LOOPS.md)。Agent和跨进程恢复现已在同一运行时交付，见相应指南及真实强杀验收。

按实际特征，演进policy、region、停止合同和单子图组合分别使用GraphPlan格式11、
12、13、14；没有这些特征的旧静态定义保持格式10及原hash。不要统一重算所有旧
发布引用，也不要把仅展示元数据的GraphPlan JSON当成完整可恢复的GraphDocument。

已编译图可用withOutputMapping创建新的显式输出定义，策略图无需由宿主手工拆解
工厂重建；原GraphLimits、输入schema和起止约束保留，原图不变。改变投影会清除旧
GraphReference，应重新prepare/publish，不能用原引用声称语义未变。空映射明确产生
空结果但仍执行全部组件，必需输出缺失使作业失败而不改写已成功节点状态。

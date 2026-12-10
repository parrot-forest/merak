# P2–P6 退出条件审计

> 历史说明：本页只记录相应旧候选、日期和批次；旧类型、构造器、命令及当时未完成状态均不属于2.0现行用法。当前接入见[运行时指南](PLUGGABLE-RUNTIME-GUIDE.md)，当前资格见[最终验收](RUNTIME-FINAL-ACCEPTANCE.md)。

> 本页为历史候选的分析/测量原件说明，保留当时类型、命令、格式和未完成状态，不是2.0当前接入或兼容合同。当前入口见[运行时指南](PLUGGABLE-RUNTIME-GUIDE.md)，实际资格见[最终验收](RUNTIME-FINAL-ACCEPTANCE.md)。

审计日期：2026-11-29；2026-11-30补充P2持久关闭/额度及P3完整退出。逐项核对EXECUTION-PLAN的P2–P6共48项任务，没有移除或延期
原要求。TASKS.md仍为唯一状态来源。本表区分代码/测试已有证据和整个任务依赖退出。
P2原来等待P8的持久暂停关闭/额度已由本次真实公开流程补齐，P2十项全部退出。
P3–P6已在当前P7/P8接线后逐条复核，并修复句柄生命周期发现的真实问题；各阶段通过
直接专项与实际JAR逐项裁定，不能只因前置退出自动升级。进程内事件等待、持久原owner、Agent和保留回收已有各自证据，
具体状态以TASKS为准；没有删减范围或把实现缺口改成外部阻塞。

本批补齐动态多运行共享配额/关闭组合、已编译策略的公共输出投影入口，以及包含
全部13种节点状态的三输入join排列。phase-exit-gap-full双JDK各724库+26默认+
26宿主消费者零失败/错误/跳过，覆盖率门禁通过。报告SHA-256：
71d219e623b23b577cdd7495462a22c31349ca8c8b6fc76a99789c8e4fdc3ecc。
通过逐条要求核对，本批只新增完整裁定T03-05和T03-07；不由报告的success自动关闭其它项。

## P2

| 任务 | 实现与直接证据 | 裁定或剩余 |
|---|---|---|
| T03-01 | ExecutionCoordinator、NodeLifecycle；ExecutionCoordinatorTest、CoordinatorScopeTest | 已验证，唯一owner动态scope继续回归 |
| T03-02 | NodeIdentity/AttemptIdentity；ExecutionIdentityTest、LoopIntegrationTest | 已验证，动态路径/轮次和旧父已复验 |
| T03-03 | RunLifecycleTest、CompilationLifecycleTest、EventWaitIntegrationTest，四终态不可逆 | 已验证；原owner进程内事件触发实际WAITING，持久恢复仍待P8 |
| T03-04 | NodeLifecycleTest、NodeExecutionPolicyIntegrationTest | 已验证；CHILD_WAIT、新attempt和旧轮次已复验 |
| T03-05 | 唯一接收起点DeadlineBudget覆盖全部已交付执行路径 | 本批按下述映射裁定已验证；持久绝对deadline仍属T09-12 |
| T03-06 | 有界compiler及迟到围栏；CompilationLifecycleTest | 已验证；忽略中断仍计量 |
| T03-07 | WorkScope/CancellationScope、attempt/continuation/retry计时器和子scope封闭 | 本批按下述映射裁定已验证；不等同持久暂停 |
| T03-08 | ResourceOwnershipTest、DynamicRuntimeBoundaryTest、DurableResourceOwnershipTest | 已验证，拥有/借入池的持久暂停/关闭及保留原状态通过 |
| T03-09 | CompletionViews/有界dispatcher/EventJournal、EventObservationTest | 已验证；无损持久续读仍属T09 |
| T03-10 | 原准入/异步/事件证据及DurableResourceOwnershipTest | 已验证，暂停释放本机登记、恢复前原子准入/失败回滚且不claim、恢复保留累计量通过 |

### 持久关闭与额度补充裁定

`durable-resource-ownership-exit`在当前生产源码上通过21项：新增2个拥有/借入池持久
流程、9项ResourceAdmissionTest、3项ResourceOwnershipTest、2项EventWaitResourcesTest
和5项DynamicRuntimeBoundaryTest。T03-08/T03-10的已有依赖均已退出，剩余工作记为0，
本批只裁定这两项，不用成功报告自动关闭其它阶段。

1. 原运行进入WAITING，持久suspend确认后owner停止、旧handle明确RunSuspendedException；
   本机作业、节点、attempt、等待和Actor登记归零，随后close不把持久记录改成取消。
2. 拥有/借入worker与compiler分别验证；借入池关闭后仍可处理宿主工作。已有单调关闭
   总预算、忽略中断仍计量、宿主工作不被取消、无效池预检和嵌套动态关闭全部复验。
3. 恢复复用原waitId、attemptId/number和绝对deadline。共享2节点/2attempt/1等待时，
   另一个运行占用唯一等待槽，恢复必须在claim前OVERLOADED，原记录完全不变，暂借的
   节点和attempt全部回滚到仅有占用者的基线。
4. 占用者取消持久提交CANCELLED并释放额度后，同一原运行可恢复；等待任务没有重跑，
   完成事件后所有本机额度回到0。原深宽图、FIFO、跨运行公平性、超额/迟到拒绝继续通过。

这验证本机所有权及恢复资源准入，不证明外部SDK已经停止。未知外部额度继续遵循实际
结束/显式确认合同，P8效果与P9至少60分钟长稳仍保留独立退出条件。

### T03-05 逐条依据

1. ActorRuntime.submit在快照及编译前保存started；JobActor用submission.started构造
   唯一运行DeadlineBudget，子scope重用该起点和资源，不创建新的JobActor预算。
2. CompilationLifecycleTest.timeoutFencesLateCompilerAndQueueCancellationReleasesBoundedCapacity
   验证忽略中断编译仍有限超时且迟到不创建节点；ExtensionIsolationTest覆盖扩展锁等待。
3. NodeExecutionPolicyIntegrationTest.queueTimeoutPreventsTheRetryFactoryFromRunningBehindAnUncooperativeOldWorker
   与AsyncContinuationQueueTest覆盖初次排队和异步续跑已入队/尚未投递的独立时钟。
4. NodeExecutionPolicyIntegrationTest的totalRunDeadlineTakesPrecedenceOverLongerAttemptLimits、
   retryDelayMustFitBothNodeAndRunRemainingBudgets、nodeRetryBudgetBoundsAnInFlightAttemptAndIsNeverRetried
   覆盖尝试、退避和运行的最早截止时间。
5. FanOutIntegrationTest.parentCancellationAndRunDeadlineCloseNestedScopesAndRejectLateResults；
   LoopIntegrationTest.parentCancellationAndTotalDeadlineCloseFanOutContainingLoopAndLateStep及
   parentRetryStartsANewLoopIdentityAndIgnoresOldIterationAfterTimeout覆盖实际异步子图和轮次。
6. DeadlineBudgetTest全部三项覆盖跨阶段不重置、负基点/long换向、最大时长、显式无限
   及回拨失败政策。AttemptDeadline在共享锁上判定开始/结束，不用owner收信延迟代替执行时间。

这里不宣称模型token预算或恢复后墙钟deadline已完成；那些有独立T08/T09要求。

### T03-07 逐条依据

1. WorkScope先封闭登记再取消Future；CancellationActionIntegrationTest的
   workRegistrationIsSealedBeforeRunTerminalIsPublished验证终态观察者不能迟到登记。
2. CancellationScope/有界dispatcher预留容量、最多分发一次；慢动作隔离、正常成功撤销、
   撤销/取消竞争及饱和拒绝由CancellationActionIntegrationTest和纯scope测试覆盖。
3. AsyncTaskIntegrationTest验证取消后post一次，不等待永不完成stage；AsyncRaceMatrixTest
   覆盖重复回调、close/完成/取消组合。AsyncOperations对未确认请求保留原额度。
4. NodeExecutionPolicyIntegrationTest.cancellationDuringBackoffStopsTimersAndDoesNotOccupyTheOnlyWorker
   与AsyncContinuationQueueTest验证退避和续跑定时器的attempt围栏。
5. FanOutIntegrationTest/LoopIntegrationTest验证父取消/超时/重试关闭后代和旧轮次无效。
   DynamicRuntimeBoundaryTest.closeFencesNestedAsyncScopesAndChildRetryTimersAndPreservesBorrowedPools
   同时放置Loop→FanOut→未完成stage和另一运行的子attempt退避；拥有/借入池两种模式均
   验证close后全部节点终态、取消/post一次、额度归零、旧完成无效且借入池仍可用。
6. JobActor.publish先seal RunResources、关闭后代、撤销所有timer、封闭compiler/work，
   再提交终态；Guardian等Actor停止后才交付结果。动态准入和seal共用原资源锁。

本地取消不撤销已发生效果。未知外部操作必须实际完成或显式确认后释放，不能以
“SDK均被强行停止”作为虚假退出声明；该限制及相应计量已有真实反例测试。

## P3

| 任务 | 已核对证据 | 裁定 |
|---|---|---|
| T04-01 | GraphPlanTest、GeneratedGraphTest、JsonGraphParserTest、StrategyMetadataTest及动态模板 | 已验证；四入口共用ActorAgentGraph/GraphPlan/原owner，0拒绝及1/7/8/9、多阶段/任务合同通过 |
| T04-02 | GraphTopology/Validation/Binding及JSON限制 | 已验证；唯一依赖索引、未知/重复/循环/别名及逻辑/实际工厂限额均在构图/编译校验 |
| T04-03 | GraphBindingsTest多根/独立组件；StrategyProjectionPolicyTest和实际JAR投影 | 已验证；策略起止与普通图政策分开，空/必需投影不重写节点终态 |
| T04-04 | schemaVersion=1、绑定/确切引用/Controls/FanOut/Loop严格字段；GraphPublicationRecoveryTest | 已验证；JSON/代码同计划，事件等待/Agent请求由绑定任务提交同一owner，不另建解析执行器 |
| T04-05 | VersionedTaskRegistryTest、schema/效果/重试、递归DurableGraphValidation预检及工厂计数 | 已验证；确切版本不回退，持久恢复不试构造已等待任务，宿主幂等责任明确 |
| T04-06 | ExtensionIsolation/Retention及HandleOwnershipTest | 已验证；真实反例后修复完成句柄保留引擎，普通/持久载荷均可GC，源表/未来登记隔离 |
| T04-07 | compiler每次工厂、旧扩展锁/取消/超时、完成句柄GC | 已验证；动态/恢复使用固定图，没有新增共享parser/scheduler执行器 |
| T04-08 | GraphRegistry/PublicationRetention/GraphPublicationRecovery及实际JAR | 已验证；发布/CAS/回退/保留，旧run跨暂停固定v1，新提交使用v2；旧句柄不能取消新owner |
| T04-09 | TaskBinding/StrategyNodeTemplate纯验证、恢复/子图实际工厂计数 | 已验证；发布/解析/恢复预检不重复构造，初始化错误仍属于运行，兼容发现探针单列 |
| T04-10 | 格式10完整导出、GraphHashCacheContractTest固定5–9摘要、compilation-costs测量 | 已验证；仅缓存不可变计划及有界派生摘要，局部测量不冒称最新生产容量 |

### P3最终裁定依据

本次只裁定T04-01至T04-10，P2十项依赖均已退出，各项剩余工作为0。采用分层验证：

- `p3-current-contracts`：JDK21图编译/绑定/版本/策略/发布等171项通过；
  SHA-256 `08465262d86f9ac976fd1f6510310d16671799c0d321152cac11d65bdbe8dc37`。
  随后只修改共用句柄控制路径，没有修改图/注册/编译实现。
- `handle-ownership-red`：3项真实失败，证实普通/持久句柄保留闭包/发布表，以及旧句柄
  可以取消同引擎恢复后的owner。原始失败不覆盖。
- `handle-ownership-fixed`：修复后的100项句柄、事件等待、持久运行、任务状态与结算相关
  回归通过；SHA-256 `0120599c6f69de4ea6657fa47131b1f0dc3ce288681264bad38cc69f87ca23b0`。
- `handle-ownership-jar-jdk17`：最终二进制/sources/Javadoc真实构建，宿主依赖
  `host-versions`下35项消费者通过；覆盖普通/策略/JSON/动态入口与同引擎暂停恢复的
  旧句柄取消拒绝、旧身份拒绝、当前事件成功和终态重复回执。
  SHA-256 `0ea543eee9711b652ccae8f74532cec2884321a8f75daa0eb34f841e9e3b013c`。

GraphPublicationRecoveryTest通过两条公开流程补齐此前的跨阶段疑点：暂停旧run后切换alias
和替换保留注册表，旧run仍v1得到42、新提交v2得到84；JSON/代码父图计划相同，明确子引用
在改alias并恢复后仍得到42、44及sum86。等待工厂没有重建，旧epoch事件被拒绝。

HandleControl只持有该句柄对应的内部future身份；cancel/signal在lifecycle锁内匹配active的
同一future，避免active移除至旧future完成之间的恢复窗口。自身future完成后清空runtime，
持久graphReference查询只捕获值，不再捕获MerakJob。只读计划、结果及事件继续可用，
signal的身份/重复/过期/schema回执不因detach而被统一改成TERMINAL。

以上批次不相加作为测试总量，不宣称本次跑过双JDK全库；P9最终集成、性能及长稳仍独立执行。

withOutputMapping创建新定义，保留节点/工厂、输入schema及原GraphLimits。映射快照
不可变、空映射为显式空投影；修改投影清除旧GraphReference，必须重新prepare/publish。
策略起止约束已在编译时验证，投影不重写拓扑或把策略图变成任意多根策略图。

## P4

| 任务 | 已核对证据 | 裁定 |
|---|---|---|
| T05-01 | AsyncTask/PreparedAsyncTask进入原Pipeline/NodeCompleted，代码/JSON/旧策略及实际JAR | 已验证；P3依赖退出，同步方式保留，无第二完成协议 |
| T05-02 | AsyncCompletion/AsyncContinuations；32未完成stage、worker窗口/登记阻塞、借入池饱和 | 已验证；控制仅有界投递，业务回原worker，等待不占执行窗口 |
| T05-03 | AsyncTaskIntegrationTest/AsyncStrategyLifecycleTest局部贡献/默认槽/post/尾任务顺序 | 已验证；失败贡献不泄漏，混合流水线按序，浅payload边界明确 |
| T05-04 | null/异常/重复/pre/post、迟到诊断/GC及动态close | 已验证；主因/suppressed保留，不合作业务超关闭预算明确abandoned |
| T05-05 | 原取消动作与外部额度确认、动态scope关闭 | 已验证；本地取消不冒称外部终止，重复取消不重复动作 |
| T05-06 | AttemptDeadline/ContinuationDeadline、真实队列饱和与父子预算 | 已验证；初次/续跑/attempt/节点/run最早预算不重置，计时器有身份 |
| T05-07 | NodeExecutionPolicyTest/Integration、Actor定时器及动态退避关闭 | 已验证；默认/分类/最大尝试/抖动/总预算/取消不重试均有直接断言 |
| T05-08 | 每尝试新实例、失败贡献丢弃、PURE/READ_ONLY/幂等WRITE及实际幂等替身 | 已验证；普通/旧策略均整节点隔离，P8工具效果另验，不宣称任意exactly-once |
| T05-09 | AsyncRaceMatrixTest、BranchRetryBudgetTest、FanOut/Loop旧父/旧轮次 | 已验证；304次普通/旧策略竞争复验，旧stage/worker不能覆盖新attempt |
| T05-10 | AsyncOperations全局/类别原子限额、未知占额/确认/迟到 | 已验证；类别共享全局额度且SDK前拒绝，旧确认不释放新操作 |

### P4最终裁定依据

`p4-current-contracts-v2`在最终句柄修复候选JDK21上通过137项，覆盖18个直接相关测试类，
含AsyncRaceMatrixTest的304次实际运行竞争，以及DynamicRuntimeBoundaryTest拥有/借入池
的嵌套异步关闭/子重试。报告SHA-256：
`18e2032612d1aee22d2472fb382f56fdb35e2a96502b9f1dfdccbd21f5184334`。
首批`p4-current-contracts`因测试选择器误写RetryPolicyTest在Maven启动前拒绝，0测试；
真实用例位于NodeExecutionPolicyTest，修正选择器另建v2，原失败报告保留。

源码复核AsyncCompletion只接纳首完成并在detach后断开ticket，AsyncContinuations以
maxMaterializedNodes限制ticket且不在控制线程执行业务，AsyncOperations原子核对总量及
类别并只在实际结束/明确确认后释放。取消/异常/时间预算与动态scope均接原JobActor。
`handle-ownership-jar-jdk17`的35项消费者含异步混合流水线、旧策略异步、32未完成stage、
续跑队列超时、类别确认、节点重试及迟到post诊断；本次P4无需重新跑全库。

逐条要求/阶段门槛及全部前置退出后裁定T05-01至T05-10；未把有限正确性测试代替P9
最新性能或60分钟长稳，持久外部效果和供应商责任继续按P7/P8的独立任务验收。

## P5

| 任务 | 已核对证据 | 裁定 |
|---|---|---|
| T06-01 | BranchExecutionTest、BranchRetryBudgetTest及动态父/子分支组合 | 已验证；白名单/空选/条件错误及动态分支复验 |
| T06-02 | BranchCoordinatorTest身份/边终态去重及分支竞争 | 已验证；边去重/旧attempt/动态父消息围栏复验 |
| T06-03 | 三类join、ANY首个接纳胜者及其余分支继续；BranchRaceMatrixTest | 已验证；三类join与ANY首胜者/余支合同复验 |
| T06-04 | 原双输入147类加全部13状态三输入6591排列；真实取消/失败/超时/跳过组合 | 已验证；6591三输入排列及真实终态组合复验 |
| T06-05 | handledFailureInputs全出边声明、失败链及动态Loop处理失败后继续 | 已验证；多层及Loop失败处理不泄漏私有值 |
| T06-06 | StrategyControlAdaptationTest及实际JAR路由/就绪替换 | 已验证；旧路由/ready声明替换；任意布尔等待明确拒绝，显式事件等待已有原owner入口 |
| T06-07 | NodeControls严格JSON/白名单/规模及工厂前拒绝 | 已验证；代码/JSON/旧适配共享权限与限额 |
| T06-08 | 5000节点迭代封口、嵌套/全尾跳过及动态有限结束 | 已验证；5000节点迭代封闭与动态有限结束 |

## P6

| 任务 | 已核对证据 | 裁定 |
|---|---|---|
| T07-01 | owner控制请求、白名单/共享scope，禁止任意改拓扑/另建Engine | 已验证；唯一JobActor/child scope及真实动态/恢复合同复验 |
| T07-02 | 有限快照expected/sealed、公开批次、0项及取消封闭 | 已验证；expected/sealed/0项/重复key/父取消封闭 |
| T07-03 | 数量/节点/深度/字节/Actor许可、跨运行拒绝与整数上界 | 已验证；跨运行/深度/字节/累计限额在副作用前拒绝，生产容量另按P9 |
| T07-04 | 空集合、重复key、失败/部分完成、私有值隔离及JAR | 已验证；空聚合/0/1/7/8/9/重复项及实际JAR |
| T07-05 | 反序稳定聚合、双失败政策、硬输出限制与显式错误 | 已验证；反序稳定聚合/双失败政策/父输出硬约束 |
| T07-06 | 单worker/单Actor嵌套、共享额度、多运行公平性、拥有/借入池关闭 | 已验证；单worker/Actor嵌套、共享公平性、拥有/借入池关闭 |
| T07-07 | 真正0/1/N、iteration/carry/结构化动作、成功嵌套及JAR | 已验证；真正0轮/iteration/carry/嵌套及实际JAR |
| T07-08 | 跨父重试不返还轮数/节点、carry/历史精确字节及droppedHistory | 已验证；跨父重试累计量、历史字节和兄弟隔离；artifact宿主所有权保留 |
| T07-09 | 父取消/超时/重试封闭、旧父/旧轮次/重复消息及动态close | 已验证；旧父/轮次拒绝；实际JAR取消/close后资源归零、迟到不变 |
| T07-10 | 分支/扇出/子重试、Loop内异步扇出、兄弟/嵌套Loop及失败处理 | 已验证；分支/子重试/异步FanOut/Loop/处理失败/跨运行组合 |

### P5/P6最终裁定依据

`p5-p6-current-contracts`在最终生产源码JDK21通过125项，直接覆盖BranchExecution/BranchRaceMatrix、
BranchCoordinator/JoinPolicy、FanOutState/Integration/Composition、LoopState/Integration、
DynamicRuntimeBoundary和StrategyControlAdaptation。含320次分支竞争、24次父取消/子完成竞争、
13状态三输入6591排列及跨运行共享容量/公平性、拥有/借入池动态关闭。SHA-256：
`5e804ece8421a3a416a0e5efcc276509597dbfae5c7a8200f713c27e53b9a1ca`。

源码复核ExecutionCoordinator.propagate按scope保存前驱边并putIfAbsent；迭代封口无Java递归，
ANY首次成功冻结输入。JobActor统一创建子scope并停止等待父NodeActor释放许可，所有后代
复用RunResources/WorkScope/总deadline；FanOutState在任何孩子工厂前核对整批参数，LoopState
先扣累计量再创建下一轮，最终包装/schema仍受上限约束。旧父/轮次/token均有拒绝断言。

`handle-ownership-jar-jdk17`的正常代码/JSON/旧路由及0/1/7/8/9动态消费者继续有效；本次补充
`dynamic-cancel-jar-jdk17-v2`实际JAR2项：单worker、单Actor许可下Loop→FanOut→未完成stage，
显式cancel及close分别封闭后代，post一次、所有登记归零，迟到结果不改写节点/Loop/批次/事件。
SHA-256 `2af05f067b7522968259c1d1e108821959740280fc9fc91cad6e29757e694f5e`。
首批误在唯一Actor许可被未完成叶节点占用时同步等待另一个run，2项测试超时；修正夹具
移除这个与限额矛盾的额外等待，不修改生产代码，原失败报告保留。

结合原分析、实现、历史对照与当前专项/真实JAR，按依赖顺序逐项裁定T06八项及T07十项，
没有用报告success自动升级。有限输入流式扩展仍按原范围为后续工作，不新增延期；
artifact由宿主提供引用并负责文件生命周期。P7/P8联合退出、持久缓冲/暂停取消竞争及
P9最新性能/万次运行/2000取消/60分钟长稳和最终交付仍继续实施。

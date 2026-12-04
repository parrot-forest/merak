# 条件分支、跳过与汇合

本能力进入同一ActorAgentGraph、ExecutionCoordinator和Pipeline。
条件由白名单Task在原worker执行；owner只提交已验证的控制数据，不执行条件函数。
当前核心在实施和回归中；旧策略路由/ready适配及更广组合将继续按T06验收。

## 声明与选择

```java
var graph = ActorAgentGraph.builder()
    .controlledNode("condition", List.of(),
        NodeControls.branch(Map.of("yes", "left", "no", "right")),
        () -> context -> context.selectBranches(Set.of("yes")))
    .node("left", List.of("condition"), leftTask)
    .node("right", List.of("condition"), rightTask)
    .controlledNode("join", List.of("left", "right"),
        NodeControls.join(JoinPolicy.ALL_TERMINAL), joinTask)
    .build();
```

ports是出口名到目标节点ID的白名单；每个目标必须已经通过dependsOn或输入绑定
声明当前节点为前驱。每个出口对应不同目标，分支节点的所有后继必须各有一个出口。
出口名称沿用图标识符规则并受GraphLimits约束，不包含Class、脚本、ActorRef或凭证。
代码/JSON校验和发布不调用任务工厂来猜测控制行为。

一次节点尝试可以通过`context.selectBranches(Set<String>)`提交一次选择，可以选多个
或选空集。空集封闭全部出口；未提交选择时沿用全部后继开放的默认行为。
未知出口、没有分支声明却选择出口，或同一尝试重复提交选择都属于永久合同错误，
不会因节点声明FAILURE重试而反复运行。新尝试有独立选择，不复用失败尝试的控制数据。

AsyncTaskContext提供只读allowedBranches；异步body用
`TaskOutcome.routed(output, result, selectedBranches)`返回选择，在原worker合入。
原两参数TaskOutcome构造器及empty/result方法仍可使用，代表没有显式分支选择。
策略Task的Merak视图和标准内部异步适配使用同一控制状态，不获得owner引用。

## 输入边与跳过

未选出口得到显式SKIPPED边终态；不是让后继永久等一份不会到来的消息。
后继的join决定执行还是继续传播SKIPPED。只有真正执行的节点才创建AttemptIdentity、
节点Actor和Task；未执行的SKIPPED节点保留0次尝试及空latestAttempt。
跳过传播使用owner中的迭代队列，5000节点链已有无Java递归调用的定向验证。

每个输入边只接纳一次终态，源节点完成事件仍先按event/run/node/attempt协议验证。
重复事件、同尝试重复完成、旧尝试及重复跳过不能再次释放后继。
运行全部节点成功或已按控制合同封闭后可以有限结束，全部尾路径跳过也不悬挂。
结果outputs只含实际成功节点；完整执行/失败/跳过状态见handle.nodeSnapshots和事件。

## 三类 Join

ALL_SUCCESS等待全部输入终结，并要求全部成功；没有失败但有跳过时传播跳过。
ALL_TERMINAL等待全部输入终结，随后执行，包括全部跳过或已显式处理的失败。
ANY_SUCCESS在owner首次接纳一个成功输入时就允许执行；没有成功时等到全部终结。

| 输入状态 | ALL_SUCCESS | ALL_TERMINAL | ANY_SUCCESS |
|---|---|---|---|
| 无输入 | 执行 | 执行 | 执行 |
| 全成功 | 执行 | 执行 | 首个成功时执行 |
| 成功+跳过 | 跳过 | 执行 | 执行 |
| 全跳过 | 跳过 | 执行 | 跳过 |
| 失败+成功 | 失败 | 执行 | 执行 |
| 全失败或失败+跳过 | 失败 | 执行 | 失败 |
| 取消+成功 | 取消 | 执行 | 执行 |
| 取消+跳过 | 取消 | 执行 | 取消 |
| 失败+取消 | 失败 | 执行 | 失败 |
| 未终结+成功 | 等待 | 等待 | 执行 |
| 未终结+无成功 | 等待 | 等待 | 等待 |

失败包括尝试预算超时；混合时失败优先于取消，取消优先于全跳过。
任务以CancellationException或InterruptedException结束时节点本地状态为CANCELLED，
不代表SDK已停止，外部额度仍按原明确确认合同保留。未处理的这类Task失败沿用作业
FAILED；若显式接收后ALL_SUCCESS汇合判定取消且没有下游处理者，则作业CANCELLED。
此表不覆盖作业总取消/总deadline：它们终止整个运行，不交给join绕过。
任何未声明处理的失败仍先触发下节fail-fast，表中可处理失败并不自动获得处理权限。

ANY_SUCCESS获胜者由owner接纳顺序决定，不能承诺与完成时序无关。
`context.joinWinner()`返回该前驱ID，inputs只提供获胜者，继承贡献限定为其祖先和自身。
获胜时冻结输入边快照；其它分支后来的成功不能改写该次任务已看到的值。
其它分支继续运行，作业仍等待它们结束，且未声明处理的迟到失败仍使作业失败。
这既避免误取消共享上游，也明确表示“join已经执行”不等于“整个运行已经完成”。

## 显式失败处理

默认仍为fail-fast。ALL_TERMINAL本身不隐含处理业务失败的权限。
处理者在自己的NodeControls.handledFailureInputs显式列出允许接收失败的前驱；
源节点只有在至少有一个后继、且每条后继边均明确接收其失败时才能继续传播错误。
一个处理者不能替另一条未声明的边吞掉错误。失败节点没有输出/结果贡献，状态保留。

```java
new NodeControls(Map.of(), JoinPolicy.ALL_TERMINAL, Set.of("source"))
```

`context.inputOutcomes()`为只读的边状态、成功输出/结果以及可选错误类型摘要。
失败、跳过和未终结边不伪造空成功值；对应普通inputs中没有值。
摘要不持有Throwable或执行自定义getMessage，owner不会为错误元数据运行用户代码。
原异常仍通过未处理失败的MerakJobResult交付；已处理失败不成为成功作业的cause。
异步任务收到相同只读输入快照。ANY_SUCCESS中其它未终结输入显示边PENDING。

输入/输出绑定继续生效。对已跳过或失败前驱的必需值应明确处理缺失；可选绑定会省略
该字段，不为分支结果添加null或默认业务对象。失败处理声明必须指向真实依赖节点。

## JSON 与发布迁移

显式schemaVersion=1可在节点增加controls：

```json
{"id":"join","dependsOn":["left","right"],
 "controls":{"join":"ALL_TERMINAL","handledFailureInputs":[]},
 "tasks":[{"type":"join","version":"1"}]}
```

分支节点使用`"controls":{"ports":{"yes":"left","no":"right"}}`。
旧无版本JSON拒绝新增controls；未知字段、join名、出口、目标、重复失败输入等明确拒绝。
业务实现仍来自TaskRegistry的白名单类型及确切版本，不按配置反射加载任意类。

GraphPlan在formatVersion=7新增完整NodeControls；当前格式8进一步增加StrategyPlan.control，
完整导出旧扩展适配声明。控制声明参与equals/hash
和definitionHash。即使采用默认控制，格式升级也改变发布摘要，宿主需重新准备和发布图。
schemaVersion继续为1，不等于计划导出格式版本。sameStructure只比较拓扑/任务槽位，
不能作为控制行为等价证明。冻结的旧格式5/6/7摘要夹具均保留；格式6来自真实JAR
SHA-256 ee43f4b07f5387f4c1c33d89e4b7623393b58baa916ed1841dea511b6fbac76e，
用tools/ControlFormatProbe.java对其classpath实际计算，迁移测试剥离新增字段后对照。

独立消费者BranchJoinExample覆盖JSON分支、发布引用、显式SKIPPED和明确失败处理。

## 旧路由与就绪扩展

旧Dag使用`StrategyNodeDeclaration(handlerVersion, tasks, control)`显式迁移，原两参数
构造器保留默认行为。control是不可变`StrategyControlDeclaration`，不包含回调正文或运行对象。

```java
var routing = new StrategyControlDeclaration(
    NodeControls.branch(Map.of("left", "node.8", "right", "node.9")),
    StrategyControlDeclaration.Routing.FILTER_DECLARED_OUTPUTS,
    StrategyControlDeclaration.Readiness.LEGACY_CALLBACK);
var ready = new StrategyControlDeclaration(
    NodeControls.join(JoinPolicy.ALL_TERMINAL),
    StrategyControlDeclaration.Routing.STATIC,
    StrategyControlDeclaration.Readiness.DECLARED_JOIN);
```

`FILTER_DECLARED_OUTPUTS`在当前节点流水线、结束及输出钩子成功之后调用一次`onToOutNode`。
传入只读列表，元素是`TaskNodeEdge<Integer>`，整数就是声明的旧节点索引；列表按端口规范序排列。
返回值必须是本次提供的边对象子集，每条边至多一次。不能返回新包装对象、null、其它目标或重复边。
返回空列表明确关闭所有出口。整数目标与控制声明中的`node.<index>`对应，编译时验证真实邻接关系；
业务代码改写运行节点的outEdgeIndexes不改变冻结图。不会提供ActorRef、ActorContext或调度句柄。
原代码若强转边为ActorRef，需改为按整数目标过滤，不能靠类型擦除维持旧消息发送行为。

过滤结果进入同一个`context.selectBranches`和owner边终态协议，未选路径有SKIPPED，
不会创建尝试或运行工厂。Task/AsyncTask若已选择出口，过滤器的第二次提交会明确失败，
不会覆盖先前决定；宿主应只选一个控制来源。过滤器抛出的异常保留为节点失败，后继不会
收到该节点成功输出。无效子集抛`InvalidBranchSelectionException`，不进行业务重试。
声明的合法业务异常是否重试仍受原NodeExecutionPolicy及安全效果合同约束。

`DECLARED_JOIN`表示宿主明确以声明的Join替代整个`ReadyDetector/onReady`逻辑，
不是引擎推断旧回调含义。owner先按三类Join和失败处理声明裁定，再创建新运行节点；
原检测器由本次运行的SimpleReadyDetector替换，原检测器的初始化、输入接收、完成和
原onReady均不调用。旧节点输入/输出、start/end及Task生命周期仍保留。每次运行必须
使用节点工厂，工厂改变节点/Task结构或原检测器类型时拒绝，不修改原型检测器。
ANY_SUCCESS仍只接收胜者冻结快照，ALL_TERMINAL可观察失败/跳过状态；失败处理
必须另外声明，不能通过替换就绪规则绕过fail-fast。

`LEGACY_CALLBACK`保留标准SimpleReadyDetector及原onReady钩子，只能配ALL_SUCCESS。
onReady返回false给出具体错误，不作为无限等待或成功；任意自定义检测器、未声明路由
仍在运行工厂前拒绝。无法转成Join的外部事件就绪，需后续事件等待能力，不轮询布尔回调
或遗漏完成消息。同步整段executeTaskPipeline覆写也可使用显式适配；其内部含AsyncTask
仍编译拒绝，标准旧流水线的AsyncTask则继续由唯一Pipeline展开和续跑。

可运行的真实JAR示例见`examples/consumer/src/main/java/example/LegacyControlExample.java`，
同一发布引用分别选择左右、空选择、全选择，期望结果42、42、0、84。

## 当前证据

74项最终定向验证包括147组双输入join状态组合、无工厂纯协调、5000节点跳过链、
重复事件/完成、两条菱形路径、无选择有限结束、嵌套分支、必需/可选绑定缺值、
显式失败处理、取消混合、ANY_SUCCESS胜者冻结/不取消其余路径及迟到失败。
旧格式5/6摘要夹具和原异步/策略/304次运行竞争均回归。

`branch-core-full-v2`：JDK17/21各593库+20默认+20宿主消费者零失败/错误/跳过，
JDK21行4414/4726、分支2822/3294，覆盖率门禁通过。真实JAR从JSON发布左右/全跳过
图及显式失败处理图，分别验证84累计结果及42恢复结果；这里恢复指业务处理失败，
不是尚待P8实现的持久恢复。
报告SHA-256：`4c317078cdb1fccc81d4b92dec11e9ac2b9acd8a05ce2078b113015572314166`。
JDK21 JAR SHA-256：`82884df4537f15d28515cf649821f665c4793068731914aff517b7fff240f8a3`。

首轮`branch-core-full`保留588库中1项失败：GraphPlanTest仍断言旧格式6，其它587项通过；
未执行消费者。库和两处消费者格式断言迁移后，补嵌套/绑定/取消用例并以新批次完整复验。
以上是分支核心候选的历史证据；旧路由/ready扩展新增`strategy-control-*`批次，
93项定向及`strategy-control-full`双JDK各611库+21默认+21宿主消费者全部通过。
JDK21行4471/4781、分支2861/3330，覆盖率门禁通过；18项新增用例包括两入口/同步异步
过滤、三类声明Join、无选择、非法返回/条件异常、同步整段覆写、取消后迟到及工厂漂移。
真实JAR示例同一发布引用得到42、42、0、84。报告SHA-256：
`736f9740bef6048b67eecff892361946b678e3b6b9d3b94cd5a6c1a9be172666`。
JDK21 JAR SHA-256：`f54204977fd3c9903320527778356712e4875f19d624a5fe756481ed37a5cce5`。
首轮定向测试编译错误、v2中1项夹具先命中未声明路由的失败原件均保留；v3及扩展后v4通过。
格式7实际制品`82884df4...240f8a3`用原ControlFormatProbe执行并固化摘要；迁移为8后仍校验旧5/6/7。
更广竞争/动态组合仍按T06继续，未提前关闭阶段。

新增`BranchRaceMatrixTest`的6项参数化测试共320次真实运行，覆盖三路同时成功与重复
完成、分支选择/空选择与总取消、可处理失败/取消的ANY_SUCCESS与总取消。唯一winner
的输入及祖先贡献冻结，其它分支仍完成；选择未中的路径0工厂/0尝试，pre/post配对
且至多一次、取消至多一次和全部资源回到基线。最终95项定向及
`branch-race-matrix-full-v2`双JDK各619库+22默认+22宿主消费者全部通过。
测试同时暴露单worker异步等待挤占逻辑窗口的问题，现按完整attempt登记等待并在续跑/
完成/重试/终态撤销，接纳等待后唤醒其它就绪节点；Actor/外部调用/尝试额度仍生效。
通知在whenComplete登记返回后才发出，阻塞登记不伪报ASYNC_WAIT，受控取消反例已验证。
同一运行单worker/4项队列下32请求等待期间执行其它作业，再逆序完成并稳定聚合528；
没有用额外业务线程绕过原队列。报告SHA-256及制品摘要见[异步任务](ASYNC-TASKS.md)。

## 重试、总预算与多层失败处理

`BranchRetryBudgetTest`新增8项实际引擎测试：第一尝试选left后body/post失败，第二尝试
可改选right，只有最终成功尝试发布选择及局部贡献；异步超时后旧stage返回left/999
不能改变已成功right/42或节点/身份/事件快照。总作业deadline即使在ANY_SUCCESS汇合
已成功之后仍生效，未完成分支记TIMED_OUT，输入失败处理声明不会把总超时变成成功。

失败处理节点自己失败时可由下一层显式处理者接纳，但两层失败的局部值均不发布；
有多条出边时必须全部明确声明处理后才允许后继执行。ALL_SUCCESS派生的无尝试失败
也能流入显式处理者，保留FAILED和0尝试快照，不伪造业务执行或错误值。

66定向及`branch-retry-budget-full`双JDK各627库+22默认+22宿主消费者零失败/错误/
跳过，JDK21行4477/4785、分支2872/3338，覆盖率门禁通过。首轮测试误用RunEvent.nodeId
导致编译失败、0项执行，原件保留；改为已有NodeIdentity访问后新批次通过。
报告SHA-256：`9e5aefe28e6e7c6fecd110999d8efd0be991063508956876cc9f88961d2bffc5`。
这批没有修改运行时源码；补齐固定图组合证据，动态图及后续整体依赖仍单独验收。

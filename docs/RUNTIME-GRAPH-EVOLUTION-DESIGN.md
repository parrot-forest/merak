# 运行时图生成与结构演进：详细设计和执行方案

状态：用户已授权全面实施，任务T13-01至24跟踪；实现与验证以各任务真实证据为准。本文是现有交付之后的新增能力方案，不沿用既有125项
“已验证”状态证明本能力存在。本文保留初始方案及分阶段推导；当前公开API与
可编译示例见[接入指南](RUNTIME-GRAPH-EVOLUTION-USAGE.md)，逐项实现/验收以
[TASKS](TASKS.md)和[验收记录](RUNTIME-GRAPH-EVOLUTION-ACCEPTANCE.md)为准。

## 1. 需求确认与交付目标

动态图需要支持：一个节点完成计算后，返回当场生成的图结构执行计划；运行时验证
这个计划并实际执行。节点数量、任务类型组合、依赖边、分支及输入输出绑定都可以
由本次结果决定，而不是只能挑选预先声明的整张模板图。

Agent的一次模型响应可以生成新计划，执行计划，再根据执行结果继续决策或生成
下一张图。普通同步任务、异步任务和策略适配也应使用相同能力。

必须交付四种形式，共用同一运行时与图演进协议：

| 形式 | 含义 | 返回和生命周期 |
|---|---|---|
| EXECUTE_SUBGRAPH | 在当前节点位置执行新生成的子图 | 父节点进入CHILD_WAIT，子图完成后发布父结果 |
| PATCH_SCOPE | 增删或替换当前scope中尚未开始的结构 | 原子形成新修订，后续按新拓扑执行 |
| CONTINUE_WITH_GRAPH | 生成一张新的完整后续图 | 当前图本段收尾后进入新图，原runId/预算/取消继续有效 |
| REWRITE_SELF | 当前控制节点被新结构承接 | 当前Task先退出；新节点/子scope执行后接回原下游 |

“自身结构”指本次运行的执行结构。共享ActorAgentGraph定义、原始已发布图版本和
已执行历史保持不可变；每次演进产生新的运行拓扑修订。其它运行不会一起改变。

新图可以拥有全新结构，但只能使用宿主明确允许的任务能力和公共数据协议。
模型不能提交任意Java源码、反射类名、脚本、Supplier、ActorRef或执行器。
如果业务需要新增任务实现，应先由宿主注册实现与版本，然后允许计划引用。

## 2. 当前实现与实际缺口

本节是制定方案时的初始缺口基线，不是当前版本的能力判定；对应新增任务已在
TASKS逐条实施与验收。固定模板、提交前构图与本轮运行时结构演进仍按下列合同区分。

| 已有代码 | 已有能力 | 缺口 |
|---|---|---|
| MerakJob.generated / TaskGraphCompiler | 提交阶段根据参数生成整图 | 执行开始后不能返回新图 |
| FanOutDefinition / FanOutRequest | 选择预先冻结的孩子模板及本次items | Request不携带新结构 |
| LoopDefinition / LoopRequest | 固定轮次模板、动态carry与继续/停止 | 每轮不能按结果产生全新拓扑 |
| AgentAction / AgentActionCodec | finish/continue/callTools/awaitEvent/fail | 没有图计划动作与计划执行回执 |
| ExecutionCoordinator | 固定graph、ready、remaining、edges等运行状态 | 不支持拓扑修订、节点代际和结构事务 |
| GraphPlan | 只读结构与摘要，不携带完整配置正文 | 不能直接当作可恢复的新图执行文档 |
| checkpoint / StoredRun | 固定根GraphReference及运行树状态 | 缺少运行中生成的图正文和修订链 |

因此不能仅给FanOutRequest增加一个graph字段就声称完成。真正改动涉及计划数据、
异步校验、准入、协调索引、派发身份、持久状态、Agent预算及查询协议。

## 3. 总体结构

```text
Task / AsyncTask / StrategyTask / Agent模型响应
                    |
           GraphEvolutionRequest（纯数据）
                    |
           当前JobActor：身份/权限/容量初检
                    |
           原有界compiler池：解析、绑定、纯结构校验
                    |
       JobActor：目标前置条件复核 + 结构事务准备
                    |
     内存原子接纳 / 原checkpoint事务提交确认
                    |
       同一ExecutionCoordinator更新运行拓扑修订
                    |
         原WorkScope / Actor配额 / 异步执行面
                    |
         GraphEvolutionResult + 原JobHandle事件
```

不新增MerakEngine、独立Agent运行时或另一套线程池。内部将固定图与可变执行状态的
边界显式拆开，普通静态图走原快速路径，启用演进的scope使用相同协调器的版本化索引。

## 4. 第一等计划数据模型

### 4.1 GraphDocument

新增可执行、可深冻结、可持久化的GraphDocument，复用现有严格JSON解析/schema/
配置编码合同。它不同于用于元数据展示的GraphPlan.toJson()。

内容必须完整包含：

- documentVersion、节点ID和声明顺序、依赖边及端口、join和失败处理。
- 确切TaskReference(type/version)、配置正文、节点policy和输入输出schema/绑定。
- 显式导入端口、输出投影以及允许的嵌套控制声明。
- 引用其它图时使用完整GraphReference，不能使用latest或恢复时重新解析alias。
- 所用任务/图/codec/授权合同的确切版本；不包含任务实例或SDK对象。

结构可任意组合已允许能力，不要求宿主提前登记整张图。新增任务引用同时进入
本次计划的binding manifest，固定descriptor/schema/effect/recovery摘要及handler版本。
完整冻结正文参与contentHash；复用现有保留数值类型的确定性编码，不以普通JSON
排序字符串替代原来的类型/默认槽合同。

GraphDocument与GraphPlan分工：前者是执行及恢复输入，后者是编译后的只读索引视图。
可复用现有JsonGraphParser的内部纯校验与绑定逻辑，但要提取共享解析核心，避免
两个解析器对未知字段、整数类型或绑定依赖采用不同规则。

### 4.2 GraphEvolutionRequest

拟议字段：

| 字段 | 目的 |
|---|---|
| operationId | scope内稳定逻辑操作键，重送幂等 |
| sourceAttempt | 运行时赋值，模型不能伪造owner/attempt |
| mode | 四种演进形式之一 |
| targetScope / expectedTopologyRevision | 目标和乐观并发前置条件 |
| document 或 patch | 本次新图正文，或结构修改列表 |
| imports / outputMapping | 显式值和受允许历史节点输出引用 |
| continuation / completionPolicy | 回接、顺序推进、子图错误处理政策 |
| contentHash | 由库计算并核验，不信任模型声明 |

一份请求只能执行一种形式。没有内容的patch拒绝；零孩子业务使用原FanOut零项合同。
可执行图至少一个节点。请求不能在Values中的某个普通字符串键被隐式发现并执行，
必须通过显式控制API提交，避免业务JSON意外获得执行权限。

### 4.3 控制API与兼容性

拟议用法，具体Builder名称在实现前固定：

```java
// 同步任务：普通输出与图控制分别传递。
context.requestGraphEvolution(request);

// 异步任务：原worker续跑/post后，统一交给owner。
return CompletableFuture.completedStage(
    TaskOutcome.evolving(Values.empty(), Values.empty(), request));
```

TaskOutcome新增可选演进控制并保留现有公开构造器；内部可引入一个互斥ControlAction
封装减少分支，但不借此破坏公开record的旧调用方式。演进、FanOut、Loop、事件等待
仍每attempt至多一个；分支选择能否并存采用显式组合规则，不因字段增加而默许组合。

演进请求必须在节点最后一个执行任务产生，整个流水线及post成功后提交。
任务失败或post失败不会接纳图。已经产生并成功提交的图不会因模型重试被再展开。

## 5. 新子图、独立后续图与自身重写

### 5.1 EXECUTE_SUBGRAPH

节点返回本次GraphDocument。编译/接纳后创建新scope；父等待释放worker/节点Actor，
沿用原CHILD_WAIT。新scope使用同一runId、owner、deadline、状态CAS、事件序列和
资源账本，并继承经宿主收窄的能力。下游在子图完成并通过父输出schema后执行。

导入值显式冻结，子图不能任意读取父全部参数、祖先结果或Agent会话。导出按声明
投影，失败保留受限状态，不把部分私有结果自动变成成功输出。
支持FAIL_FAST及显式返回错误结果两种政策；硬预算/授权/输出限额错误不可伪装成功。

### 5.2 CONTINUE_WITH_GRAPH

“新图”不是要求用户另找一个引擎。创建新的逻辑图段，仍属于同一顶层运行：
graphSegmentId独立、节点命名空间独立、输入显式传递；完成结果和取消由原JobHandle管理。
可返回给调用节点，或在本段完成后tail-continue进入下一段，整个run只完成一次。

tail-continue必须由scope结束控制点申请；有未归属的活动兄弟或未完成效果时拒绝，
不能悄悄丢弃原图。推进由owner消息循环实现，不使用Java递归调用，累计段数有硬上限。
新段初始参数校验和准入在旧段输出发布/推进的同一结构提交中完成。

独立runId且脱离父取消的后台Job是另一项明确生命周期合同，不能隐式作为“新图”
执行方式。若宿主显式要求，可经原MerakEngine.submit创建；若要求原子创建及可靠
投递，则需要持久spawn intent/outbox和幂等创建协议，不能在Task里随手submit冒称原子。
本方案必需交付是同runId的新图段，已覆盖节点生成全新图执行计划的需求。

### 5.3 REWRITE_SELF

产生请求的Task不能在返回之前等待自己的替代图。它先结束生命周期，节点进入
演进等待；原边界节点成为一个有结果的组合节点，新生成结构在其内部执行并接回
已有下游。普通使用等价于“当场定义的组合节点”，无需宿主预先知道内部结构。

若要求在当前scope展开并替换自身的下游区域，使用PATCH_SCOPE的replaceRegion，
保留当前控制节点作为已执行历史边界，内部结构换新nodeInstanceId。
图定义可以反复自我生成，但每代消耗原累计额度、总deadline和最大演进代数。

当前已运行的方法、post、SDK请求不能被原地替换代码。需要重跑当前逻辑时，先产生
新节点实例/新尝试，遵守效果/幂等合同，已发生调用继续保留，不改写旧节点历史。

## 6. 当前scope的结构事务

### 6.1 Patch操作集

支持addNode/removeNode/replaceNode/addEdge/removeEdge/updateBindings/replaceRegion。
replaceRegion显式给出区域、导入/导出端口和下游回接映射，不能按字符串前缀猜测。
字段和任务配置更新等同于replaceNode，产生新代际，旧节点ID保留墓碑/历史记录。
禁止删除当前演进控制源以抹去申请事实；控制源自身重写使用第5.3节。

一次patch按声明整体校验/整体提交，无部分成功。候选可暂时存在缺边或重复中间态，
但最终结构必须满足全部拓扑、绑定、输出、能力和容量合同。
改变依赖必须同时更新对应值绑定及join合同；不把断掉输入替换为null。

具体例子：初始结构为`collect → planner → draft → deliver`，draft/deliver尚未开始。
planner按collect结果提出replaceRegion，删除未来的draft，新增verify/compose，并将
deliver的输入显式从draft重绑到compose，形成：

```text
collect（已完成） → planner（演进控制点） → verify（新增） → compose（新增） → deliver（原未来节点）
```

结构事务成功后，才释放planner的完成边；deliver不会因移除draft而提前运行。
planner的普通结果贡献、新拓扑和依赖更新在同一提交中可见。若verify配置不合法，
整个提案拒绝，原draft/deliver结构仍在；按显式失败政策终止或交回控制节点修正。
不允许“改了一半、先执行成功部分”。

默认只修改来源所在scope及显式授权region，不允许孩子直接改父scope/兄弟scope。
跨scope需求通过父控制边界接收提案，由父owner权限校验并接纳；不能用全路径绕过。
外部调用方注入计划也必须通过有权限的演进等待点进入同一协议，不提供可绕过owner
的公开可变Map。

### 6.2 各节点状态的修改规则

| 目标状态 | 初期实现 | 后续仍属必需的增强 |
|---|---|---|
| PENDING且未签发attempt | 可增删/替换结构 | 保持 |
| READY但未签发attempt | 在owner锁定后可撤销ready并修改 | 保持 |
| QUEUED且未越过执行门 | 先明确拒绝修改 | 实现可撤回派发租约，确认未启动后修改 |
| RUNNING / ASYNC_WAIT | 不原地改变该节点或其输入 | 可改其尚未执行的后继；替代本节点须另走取消/确认/新实例 |
| CHILD_WAIT / WAITING_EVENT / RETRY_WAIT | 不作为可随意改写的未执行节点 | 用专门控制协议终止/接续，保留已有后代/等待/重试历史 |
| 任意已提交终态 | 不删除或覆盖事实 | 新增替代节点或图段，显式引用历史输出 |

对运行节点“改后继”只修改目标未来节点的入边；不能修改运行节点已经固定的任务、
输入或attempt身份。已发出的分支结果按新目标的合法订阅接收，但不能给未选端口
伪造成功；控制声明本身若在运行则冻结。

### 6.3 防止目标提前执行

普通依赖提供天然控制屏障：未来节点依赖演进节点，它们在结构事务提交前不解锁。
对于无此依赖的独立区域，不能保证模型思考期间目标不启动。提供预声明evolutionRegion
与入口屏障：边界先进入hold，模型获得该区域及topologyRevision，再返回结构计划。

模型若基于旧快照修改已启动区域，返回TARGET_STARTED或REVISION_CONFLICT，允许其
在明确预算内重规划，不能让运行时静默取消已执行工作来制造修改成功。
后续支持prepareEvolution异步租约，以owner原子取得未来区域hold；租约有TTL、数量
和封闭期限，不占worker，不允许全图无界挂起。

### 6.4 QUEUED的派发围栏

“看到QUEUED”不证明业务未发起。为每个派发增加DispatchLease：
ISSUED → CLAIMED → FINISHED，或ISSUED → REVOKED。worker在调用工厂/任何生命周期
方法前必须原子claim，修改方必须成功revoke才能替换。二者只能有一方成功。

已CLAIMED即按已启动处理，哪怕NodeStarted消息尚未到owner；不能用消息到达顺序
推断未开始。撤回从worker队列移除旧work，停止旧Actor并释放物化额度，保留累计
attempt消耗和撤回事实。待收齐撤回确认才提交结构新修订，失败释放hold。
这部分跨工作登记与持久预派发合同，单独阶段实现，不用“重建ready队列”替代。

跨owner恢复须区分执行门与本地退出证明。只有原ISSUED已原子变为REVOKED、
从未领取、worker/写/SDK操作均为零，才可保存未领取撤回目标；Actor仍未退出时
必须保留原ended=false、actorStopped=false和原运行实际占用，不能伪造停止。
新owner交叉核原效果档案、首次QUEUED拓扑、稳定issueId、候选及预留后，生成
独立的UNCLAIMED_REVOCATION证明，记录解决epoch，确认后仍须BEFORE_COMMIT
授权和原StoreCommit确认。证明推进使用owner消息边界，不能仅在提交回调中
修改内存而遗漏下一次持久化。再次接管不重跑规划器，不重扣原预留或刷新TTL。

同owner继续等待实际Actor/worker退出并按真实生命周期回收额度。上述跨owner
执行门证明不适用于CLAIMED或任何已发起SDK的任务；这些情况仍须原任务本地
退出及效果停止/对账合同。同一普通STOP可以包含未领取撤回与在飞停止目标，
必须按每个原目标分别保存事实与证明，不能以批次名推断已退出。保存帧中两种
证明必须明确版本化，并按原
目标精确覆盖，缺失、重复、降版或与效果档案矛盾均在claim和全局准入前拒绝。

### 6.5 并发及顺序

topologyRevision只统计图结构接纳，不能复用目前每次节点状态推进都变化的revision。
同scope的patch默认严格CAS；两个不同控制节点同时申请，同一旧revision只接纳一个。
不自动merge或重基复杂patch，返回明确当前revision，调用方可重新规划。

编译可在compiler池并行，owner最终串行应用；提交前重新核对sourceAttempt、scope、
当前代际、target状态、租约、deadline、授权及累计准入。编译成功不保证最终接纳。
不受影响的节点继续工作；被hold区域暂不派发；旧结构结果不污染新代际。

## 7. 运行拓扑、身份和确定性

新增内部RuntimeTopology：保留原不可变GraphPlan，以及当前scope的不可变结构修订、
节点表/后继表/边状态、声明序索引、ready集合及墓碑。owner切换完整候选，不就地
修改共享ActorAgentGraph或把多个不一致Map依次公开。

身份建议：

- 原runId、scopePath、iteration、ownerEpoch继续有效。
- 每个运行节点增加nodeInstanceId；同显示nodeId的替换一定换实例。
- 新增scope topologyRevision、operationId及compiledContentHash。
- 派发/完成都附带实际nodeInstanceId和对应结构来源，不仅比较全局最新修订。

不能简单规定“旧topologyRevision所有消息一律拒绝”：未受影响的在飞节点仍应合法
完成。接纳按现存节点实例/attempt/lease校验，被替代代际消息才拒绝。
公开AttemptIdentity/NodeIdentity若扩展须保留构造器兼容，内部优先使用额外信封。

结果合并顺序：原节点保留原声明序，新节点按接纳修订及本次声明序取得单调序号，
子图仍按显式投影/孩子序聚合。删除节点不重排旧序号，replace取得新序号。
终态贡献不可撤销；新结果覆盖同键必须由声明顺序/显式绑定决定，不依完成先后。

join需要重算受影响闭包的真实入边及已提交状态，修订后的READY只触发一次。
ANY_SUCCESS已固定winner的节点视为不可修改；未签发尝试但已有winner的READY节点
也要拒绝改写join语义，或先由结构事务明确撤销尚未派发的决策并留事件。
删除目标使用拓扑墓碑，不伪报业务SUCCEEDED/SKIPPED，原事件与修改原因仍可查询。

新增导入边可引用已成功的祖先节点输出，但必须明确在scope可见性/授权内，且不得
产生环；不允许新增指向已启动节点的输入边来改变其已读取的数据。

## 8. 接纳协议、生命周期和幂等

结构操作阶段：PROPOSED → VALIDATING → PREPARED → COMMITTING → APPLIED，
最终可为REJECTED/ABORTED。APPLIED以后子图执行阶段另外记录，不将子图失败伪装成
“图没有接纳”。运行终态仍沿用原四终态，不新增另一套Job状态模型。

详细流程：

1. 来源任务结束，post成功；owner检查终态/取消/source attempt和唯一控制动作。
2. 冻结请求、限制字节/条数，预留有限编译登记；必要时取得目标hold。
3. compiler解析GraphDocument，绑定确切能力，做纯结构和schema校验，不执行工厂。
4. owner接收编译结果，重新核对目标/版本、授权、所有额度和冲突条件。
5. 构建拓扑、节点状态、预算、操作去重、图正文及事件的完整候选。
6. 内存模式一次切换；持久模式写原存储事务，确认前不公开APPLIED、不派工厂。
7. 以已提交拓扑派发；失效hold/回执/候选引用及时清理。
8. 子图或新段完成，按父输出合同封装；回接/继续/失败均交给原owner。

operationId幂等域为(runId, scopeInstanceId, logicalOperationId)。相同键相同hash返回
已接纳状态；同键不同内容返回IDEMPOTENCY_CONFLICT。操作表受累计预算限制，不能
淘汰旧键后绕过重复展开保护。

attempt重试不能随意换operationId使已提交效果重复发生。正常失败重试只允许发生在
结构尚未APPLIED之前；APPLIED之后父继续等待既有子运行，后处理失败不自动重做
整次展开。显式重规划使用新的逻辑操作键，并受旧子图状态、效果与预算约束。
模型响应已持久接纳后恢复不得再次调用模型生成另一份计划。

父节点已配置自动重试时，新图编译还须验证实际生成节点的递归效果/恢复合同。
计划中包含不允许重放的写能力时，不能沿用“原父Task是PURE”的声明绕过检查。
来源attempt定时器不因VALIDATING或CHILD_WAIT自动停表，累计deadline从原提交开始。

拒绝分类采用固定枚举：DISABLED、INVALID_DOCUMENT、UNKNOWN_TASK、FORBIDDEN_CAPABILITY、
REVISION_CONFLICT、TARGET_STARTED、INVALID_BOUNDARY、CYCLE、INPUT_CONTRACT、LIMIT、
STALE_ATTEMPT、CANCELLED、DEADLINE、IDEMPOTENCY_CONFLICT、STORAGE_UNCERTAIN。
诊断带有限JSON Pointer/节点标识和修订，不带完整模型正文或凭证。

## 9. 能力权限、预算与拒绝策略

宿主显式配置GraphEvolutionPolicy：允许的mode、scope/region、Task/Graph确切版本、
能力集合、效果等级、最大深度/代数/节点/边/计划字节/配置字节/输出及操作数。
每个生成节点只能继承来源能力的交集，不能声明更多权限绕过原工具授权。

编译期验证静态允许集合；实际SDK调用前仍动态授权，防止生成图中的READ/WRITE
任务绕开Agent ToolRegistry、审批或额度。Agent只允许使用经过ToolAdapter的工具
能力，或宿主显式列入plan白名单的普通任务；两者效果合同统一检查。

图文本解析和静态结构校验不执行宿主TaskFactory。schema/授权SPI如包含宿主回调，
必须在已有有界工作面执行，不能在owner线程调用任意宿主代码。动态任务注册表取
引擎固定只读能力快照，恢复时按确切版本清单重建，不临时发现classpath或更改全局注册。

计划审批绑定plan hash、目标scope、expected revision、输入hash、权限/策略版本与
有效期限；确认后任何变化必须重新审批。审批与执行之间仍可能撤权，派发前复查。
对未来工具实参不能事先确定的计划，计划审批不能替代该工具实际调用时的参数审批。

累计限制至少包含：已提交演进次数、生成节点/边总数、计划正文总字节、代际/图段/
嵌套深度、累计attempt及计划编译尝试、Agent轮数/模型token/费用/工具调用。
删除或替换节点不退还累计消耗；无效提案也消耗有限校验尝试/字节处理预算，防止
无限重规划。未接纳候选的临时全局预留要回滚，不能泄漏活动额度。

使用原worker/compiler/storage/Actor/外部请求额度；增加的是有限账本与候选登记，
不是为动态图另开线程池。编译、审批、结构提交、子图执行全部消耗原deadline。
建议默认禁用，启用后起始上限可取：单提案1MiB、1000节点/10000边、每run64次
演进、深度8；这些是待压测校准的配置建议，不能放大现有更小的共享上限。

## 10. Agent返回执行计划的完整场景

增加第六类AgentAction.EvolveGraph，包含mode/document或patch、operationId、
目标及预期修订、imports/outputMapping，解析为纯数据，复用统一控制协议。
AgentActionCodec及ModelResponse schema显式版本化；旧五动作继续接受，旧Agent
默认不获得计划权限。新增动作进入模型提示能力清单和响应schema时须由宿主开启。

例如模型在“收集事实”后输出如下结构。JSON为拟议协议示意，inputBindings的确切
字段沿用现有schema，实施时由正式schema和实际测试生成完整示例：

```json
{
  "formatVersion": 2,
  "type": "evolveGraph",
  "operationId": "research-plan-1",
  "mode": "EXECUTE_SUBGRAPH",
  "expectedTopologyRevision": 0,
  "document": {
    "documentVersion": 1,
    "nodes": [
      {"id": "search.a", "tasks": [{"type": "tool.search", "version": "1", "config": {"query": "topic-a"}}]},
      {"id": "search.b", "tasks": [{"type": "tool.search", "version": "1", "config": {"query": "topic-b"}}]},
      {"id": "compare", "dependsOn": ["search.a", "search.b"], "tasks": [{"type": "tool.compare", "version": "2", "config": {}}]}
    ]
  }
}
```

节点本身也可再返回演进请求。例如search发现新数据源后生成验证/抓取/汇合子图，
或者compare提出替换尚未执行的后续区域。递归不要求预定义这些整图，仍限制在宿主
允许能力与累计预算中；原始请求身份/父路径/代际保证隔离。

AgentController新增plan分支和after.plan，不把计划强制转换成固定工具扇出：

1. model响应按原方式结算用量并保存原会话。
2. 解析动作，校验scope可见性/能力/预算，需要审批则进入原事件等待。
3. 通过统一evolution控制节点提交计划，等待明确接纳或拒绝。
4. 计划执行结果形成有限AgentMessage，包括operationId/hash/状态及受限输出。
5. 原AgentLoop继续下一轮，模型可finish或再次规划。

无效模型计划可按宿主政策作为结构化错误交回模型修正，但必须有maxPlanRepairs及
有限错误正文；超预算/撤权/取消/总deadline按原硬终止，不被修正循环吞掉。
计划本身不能改写Agent外层控制节点、模型版本、授权器、预算账本或凭证绑定。

## 11. 持久化、重启与兼容

### 11.1 必须保存的数据

原StoredRun.graph继续标识初始根图，checkpoint追加：

- evolutionFormat、各scope当前拓扑修订/有效图hash及完整生成GraphDocument。
- 确切binding manifest、输入导入/投影和显式能力声明摘要。
- 结构操作账本、相同ID内容hash、接纳事件、节点实例代际/墓碑和声明序。
- 各节点运行状态/入边/winner/ready、子scope关系、等待/预算及恢复控制。
- 已提交图段接续与Agent计划回执，不保存SDK/Task/Supplier/凭证。

先采用有硬字节上限的内联正文和当前有效拓扑快照，复用现有RunStore事务。
不第一步就引入外部图Blob存储。操作历史受上限限制；快照压缩保留必要去重及
代际/效果信息，不能为了小而删掉“已执行”的证据。

### 11.2 原子边界

图正文、topologyRevision、节点/预算状态、operationId去重和GRAPH_APPLIED outbox
在同一次StoreCommit中提交。确认后才派发新增任务、公开新plan和APPLIED回执。
存储返回不确定时，停止owner并通过确切run/revision/operationId核实，不盲目重放。
取消与结构提交按原owner排序，取消赢后禁止新增准入，提交赢后取消必须包含新后代。

结构校验过程可在恢复时重做；已提交的模型决定和结构接纳不能重新生成。
恢复前预检所有生成图、绑定、任务版本、codec和预算；缺版本/摘要不符/撤权先于claim
和任何业务工厂明确失败。若动态授权服务不可用，不默认为允许。

公开resume在全部结构、账本及业务恢复合同通过后、全局资源准入前，调用宿主
`BEFORE_RECOVERY`授权。检查集合按已接纳操作和活动leader去重，使用源操作当时
的定义、确切policy hash、原冻结计划及当前保存拓扑修订；已完成PATCH没有活动
演进控制，也不能跳过此检查。请求attempt保留原UUID/次数/代际，epoch使用拟接管
owner；此时尚未claim，不能把该编号当作已取得所有权或SDK停止证明。

授权仍占原有界worker和工作计数，受准备总期限、授权器timeout及保存的运行/
attempt/授权/未接纳期限约束。排队过期不调用宿主，异常、拒绝或迟到允许都不
领取全局额度、不claim、不创建Task/调用SDK。BEFORE_RECOVERY是临时预检阶段，
不能伪装成可保存的owner授权阶段或持久授权凭据。Agent显式映射同名宿主阶段。

claim确认返回后、将运行交给owner前再次执行BEFORE_APPLY，覆盖claim期间撤权，
包括已完成PATCH及其它历史接纳操作。拒绝时关闭本次资源；已完成的claim不会
伪装成可回滚，数据库保留已增加的owner/revision供下次接管。原owner内执行前/
提交前授权继续保留，预检允许不构成未来任务或SDK的永久授权。

`cancel(runId)`可中止尚在准备的恢复请求，保持已读记录不变；没有取得owner时
不伪造数据库CANCELLED终态。旧句柄仍只能控制其原实例，不能取消同runId的新
接管。已知claim返回与仍在途的claim分别处理，后者继续使用UNKNOWN_COMMIT。

审批快照、区域hold及未CLAIMED派发租约恢复时按owner epoch重建，旧内存token全部
失效。已进入效果调用的节点按原REPLAY_SAFE/RECONCILE/NONE合同恢复，不因图更改
重新归类为未执行。不存在可证明“恰好一次”的任意外部写回放。

### 11.3 格式与发布兼容

新增checkpoint组件版本；如果仍可存现有BLOB，优先不改物理SQL schema。只有确实
需要新增索引/表时再做版本迁移及强杀测试，不能先假设必须加数据库表。
GraphPlan导出新增字段须升formatVersion，现有格式10及更早固定hash保持回归，
不重算旧发布图引用。根图定义hash、动态实际图hash及topologyRevision三者分开。

旧checkpoint缺演进字段解释为静态revision0；新格式旧库明确拒绝。RunStore旧SPI
保持可用，持久能力检查在接纳前完成。新生成图档案随RunArchive保留，retire不能
漏删其正文，也不能让旧事件重新创建已退休run。

## 12. 查询、审计与可观测性

`handle.plan()`继续表示初始编译计划，避免旧调用方看到含义漂移。新增拟议接口：

- topologySnapshot(scope, afterRevision)：当前有效结构及受限修改记录。
- graphEvolutions(cursor, limit)：纯元数据操作状态、源attempt、hash、结果引用。
- effectivePlan(scope)：当前有效编译计划；完整配置正文需要显式授权的宿主接口。

事件增加PROPOSED/VALIDATED/APPLIED/REJECTED/COMPLETED等固定类型，不把每节点
大图正文复制到RunEvent或日志；持久outbox只引用稳定hash和有限摘要。
event/任务诊断/MDC仍沿用原边界，指标使用固定mode/rejection类别，不以hash/runId
作为默认标签。详细图历史/结果查询分页并限字节，不做无限增长内存列表。

## 13. 主要代码改动位置

| 模块 | 改动 |
|---|---|
| merak.graph | GraphDocument、版本codec、纯编译核心、能力绑定manifest及演进policy |
| merak.api | 演进request/result/snapshot；TaskOutcome/Context受控入口，保留旧构造器 |
| internal.ExecutionActors | 新控制消息、compiler往返、hold/lease、原子候选及提交后派发 |
| internal.ExecutionCoordinator | RuntimeTopology修订、代际、边/join/ready增量重算及确定性贡献 |
| internal.WorkScope/工作登记 | DispatchLease claim/revoke与worker入场围栏 |
| internal.RunResources | 演进/图字节/边/代际累计预算与候选预留回滚 |
| internal checkpoint组件 | 新图正文、manifest、代际/操作账本及结构事务恢复 |
| merak.agent | 第六动作、schema/codec、计划权限/审批、plan执行与after.plan反馈 |
| merak.store | 原StoreCommit复用、归档/清理扩展；必要才迁移SQL schema |
| examples/consumer | 运行时未知拓扑、实际改图、自身重写、Agent规划和耐久恢复例子 |

## 14. 分阶段执行清单

以下为新增P10的初始工作分解，制定时均未实施；当前实现和验证状态只以
[TASKS](TASKS.md)及其证据裁定为准，不以本表推断完成。工时是初始未校准的工程人日，非日历承诺。
各阶段依赖前一阶段；同阶段表中明确独立部分可顺序穿插，不默认启动多个代理。

| 阶段 | 任务 | 退出证据 | 参考人日 |
|---|---|---|---:|
| E0 | 固定4模式语义、权限/状态表/JSON schema、失败优先级；以现库建立缺口反例 | 原实现无法执行运行中新结构的真实反例，兼容基线固定 | 2–3 |
| E1 | GraphDocument/codec/共享解析及确切绑定、hash、policy和有限校验预算 | 数据往返、未知字段/版本/schema/循环/大文档拒绝，工厂零调用 | 3–5 |
| E2 | 同步/异步/策略控制接线，运行中新子图和新图段 | 真实未知节点组合；单worker/单Actor、回接/取消/嵌套及JAR | 4–6 |
| E3 | RuntimeTopology、operation幂等、PENDING/READY区域patch、屏障/hold及代际 | 增删边/区域替换、自身重写、多提案冲突、join/结果确定性 | 6–9 |
| E4 | DispatchLease与QUEUED撤回；运行后继改写和停止确认边界 | claim/revoke竞态、工厂入口围栏、旧消息拒绝、无许可泄漏 | 4–6 |
| E5 | Agent第六动作、能力/审批/预算、plan反馈及有限修正 | 模型真实返回新结构→执行→下一轮，写工具不可越权 | 4–6 |
| E6 | checkpoint版本、结构提交确认、恢复/归档/清理及真实强杀 | 接纳/派发/SDK前后强杀，恢复不重问模型/不重放未知写 | 5–8 |
| E7 | 完整消费者、性能/资源、中文文档、依赖/制品及跟踪交付 | 双JDK集成、代表性长稳、独立包与所有新增任务逐项退出 | 3–5 |

执行清单细化为24项后，初始取整合计37–61工程人日；上表阶段参考与细项取整口径不相加，剩余以TASKS实时记录。E2只能称“新图执行已实现”，不能称完整结构演进已完成；
E3/E4不是可选，E6不能以“内存版先够用”从本轮必需交付移除。
真正正在运行节点的替换以取消/效果停止确认后新实例执行交付，不承诺无法实现的
Java方法原地修改。遇到无法确认停止的写操作返回明确不可替换状态。

实施启动时把本表拆成唯一TASKS中的新增任务、依赖、退出条件及证据编号，新增
阶段/范围/current队列并同步计划；旧125项和交付清单继续代表旧版本，不改写历史。
设计阶段不将这些任务标为已实现或已验证。

## 15. 必须通过的测试矩阵

### 15.1 数据与编译

- 运行时图由实际业务结果决定节点和依赖，不能偷换成预先登记整图模板。
- GraphDocument往返完整保留配置/数值类型/默认槽/schema/投影，hash跨恢复一致。
- 错版本、别名漂移、未知字段、重复ID/边、环、超深/超字节、无权任务全部副作用前拒绝。
- 持久计划拒绝匿名/不可恢复工厂；解析与编译不调用Task工厂。

### 15.2 结构与控制

- 按结果生成不同子图/新图段、嵌套再规划、三次自身重写、旧下游正确回接。
- 真实添加/删除/替换未来节点与边，替换多入口/多出口区域及显式导入导出。
- READY撤回、QUEUED claim/revoke全部关键交错；CLAIMED后没有“未执行”假证明。
- 两控制源同revision竞争只有一个提交，同键同hash重复回执、异hash冲突。
- 旧代际完成、旧owner、旧hold和过期编译结果不能激活新结构；未受影响的在飞节点仍能完成。
- 新边引用已完成输出、移除绑定、三类join、winner、分支SKIPPED传播和结果覆盖顺序。
- 取消/close/timeout分别发生在VALIDATING/PREPARED/COMMITTING/APPLIED和子图运行。
- 删除/替换不返还累计预算，无效提案不能无限校验；跨运行活动资源正确回滚。

### 15.3 Agent与外部效果

- 模型返回未知整图结构，真实执行多个工具后下一轮读取结果并完成，不只测试codec。
- 模型生成未授权写工具、越scope、自抬额度或替换外层控制器均拒绝。
- 宿主明确允许的写工具仍须通过计划审批及每次实际绑定参数审批，调用前再次核权限，
  并沿用原效果、幂等/查询和预算合同；计划审批不能替代工具参数审批。
- 审批后修改正文/参数/权限/目标修订无效；执行前撤权仍拒绝。
- 动态图内调用仍走原工具并发、token/费用/调用数和迟到实际结算。
- 格式错误计划有限修正、重复响应不重复展开，取消后迟到计划不执行。

### 15.4 持久强杀

真实子JVM分别在以下边界强杀并重启，不以mock异常替代：

1. 模型响应落盘前/后，计划冻结前/后。
2. 结构StoreCommit前/后及确认回调前/后。
3. 新任务dispatch intent前/后，worker claim前/后，SDK调用前/后。
4. 子图结果合并与after.plan会话保存前/后。
5. patch/取消/接管相邻提交，恢复版本缺失、hash不符及撤权。
6. 动态正文归档/回收前后，墓碑阻止旧事件重建。

要求已提交结构只应用一次、已提交模型响应不重问、外部写未知时不盲重发，旧版本
checkpoint照常恢复。源码/JAR消费者各有真实流程，不以组件测试代替宿主路径。

## 16. 回归效率与阶段门禁

遵循现有分层策略，不每次改动都全量：

| 改动 | 验证范围 |
|---|---|
| 文档、schema夹具、局部codec | 对应解析/往返/边界单测及相关消费者 |
| 子图控制接线 | E2用例 + 既有FanOut/Loop/异步/取消/持久相邻合同 |
| coordinator/派发lease | 全部状态/分支/join/重试/取消竞争；该阶段集中一次完整回归 |
| Agent适配 | Agent/schema/授权/预算/会话/SDK相关及实际JAR |
| checkpoint/提交边界 | 旧格式/新格式/owner/存储故障/强杀/归档回归；集成阶段完整回归 |
| 最终候选 | 双JDK完整库/覆盖率/默认和宿主真实消费者、独立构建和代表性长稳 |

新增性能基准关注静态快路径退化、1/10/100次演进、100/1000节点改图、冲突拒绝、
累积图字节、恢复正文重编译及GC后保留量。阈值先固定后测，失败原件保留。
稳定候选集中做真实60分钟混合演进/取消/暂停恢复长稳，小修先专项，只有影响长稳
所验生产行为或资源合同才重跑对应完整门槛。

## 17. 最终验收定义

完成时用户只需要原MerakEngine，就能运行如下完整流程：

“Agent第1步返回一张本次才定义的搜索/比较图；执行中一个节点再生成验证子图；
比较完成后依据结果替换尚未启动的后续区域；新结构继续运行并把结果返回Agent；
Agent再生成新图段或结束。期间可取消、暂停、强杀重启，已确认结构和效果不丢失、
不重复，旧owner和旧代际不影响新运行。”

同时通过普通Task/异步/策略入口，单worker/单Actor没有自等待死锁；资源和计划
历史有限；被禁止的修改有明确原因；默认静态图无需开启新权限或改变现有行为。
上述四模式、Agent真实计划、未来拓扑事务、QUEUED安全撤回和持久恢复全部有证据后，
才可以把本轮“运行时动态图”标记为完成。

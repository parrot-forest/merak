# Agent运行合同与同一运行时接线

`AgentJobs.job`已能生成普通MerakJob，在原Loop/分支/FanOut/事件等待中实际执行五动作；
三类模拟流程、公开JSON/HTTP适配、宿主动态授权及过程事件已实现，P7十一项已逐条退出；
Agent已接原持久入口、供应商查询恢复及真实SDK强杀，当前v13完整矩阵、跨后端接管及真实SDK故障路径已分别验收。
原owner的[任务事务状态](TASK-STATE.md)已承接实际Controller的预算、批次、intent、
操作结果及结算；Controller已移除内存AgentBudget、volatile Batch与Reservation闭包。
AgentJobs现使用可复用的确切绑定图，诊断由原run/owner所有；模型恢复SPI和claim前会话
预检已接线，默认模型仍WRITE/NONE。完整验收状态仍以EXECUTION-PLAN、
TASKS为准；不另建Agent引擎、调度队列、业务线程池或完成协议。P2–P6退出审计见
PHASE-EXIT-AUDIT；P7裁定见本文末尾，当前完整资格见RUNTIME-FINAL-ACCEPTANCE.md；以下按阶段保留的历史推导不替代2.0正式接入指南。

## 一条执行路径

Agent输入包含目标、模型确切引用/非敏感配置、允许的工具确切版本、权限范围、输出
schema及有限预算。`AgentJobs.job`创建普通MerakJob，`AgentInput.toValues/fromValues`
严格编码格式1输入；goal和初始上下文放在每运行参数`agentInput`中。控制器只持不可变
定义、工具描述和定义合同，不持输入/预算/批次/诊断等运行字段，图可跨运行复用。

```java
var graph = graphs.publish("assistant", "1", "handlers.1", AgentJobs.graph(definition), null);
var first = engine.submit(AgentJobs.job("first", graph, AgentInput.goal("第一项目标")));
var second = engine.submit(AgentJobs.job("second", graph, AgentInput.goal("第二项目标")));
```

每次创建独立MerakJob，不能并发提交同一个可变Job对象。同一发布图/版本允许不同输入，
goal及初始上下文不进入图hash/计划正文；系统规则、模型/工具/权限和预算定义参与身份。
替换全部parameters时须保留`agentInput`。发布图Job工厂不加额外30秒限制，继续遵守
图内Agent总deadline；持久准入另核对效果合同，不能仅用发布引用开启SDK重放。

外层使用现有Loop；每轮模型调用是原AsyncTask，决策验证后选择声明出口，需要
并行工具时请求原FanOut。工具子模板按确切工具版本选择预声明节点，每个节点拥有
静态operationCategory、attemptTimeout及效果合同，不让动态参数绕过类别/超时准入。
模型/工具回调只返回局部TaskOutcome，由原worker续跑、owner接纳。控制器只解释
动作数据并请求这些控制动作，不直接创建Actor、执行器、额外Job或任意拓扑。

| 结构化动作 | 原运行时接线 |
|---|---|
| Finish | 校验输出schema，产生LoopStep.FINISH |
| Continue | 产生冻结carry及LoopStep.CONTINUE，消耗下一轮硬额度 |
| CallTools | 全批预检工具版本/schema/授权及预算，再请求有限FanOut |
| AwaitEvent | 请求同一RunController的有界事件等待，等待不占业务执行或节点控制载体许可 |
| Fail | 明确失败原因/类型，进入原失败协议，不自动解释为继续 |

模型输出不得携带工厂、ActorRef、类名、脚本或内部状态修改函数。工具结果作为带
来源的数据进入上下文，不解释为新的权限、系统规则或自动控制指令。控制动作的
字段和数量必须验证，未知动作/工具版本、无效参数及越权在工具SDK调用前拒绝。

## 模型与工具SPI

ModelClient为公开异步SPI；请求包含有界上下文、允许工具的描述数据和供应商支持的
token上限，响应包含结构化动作与可公开用量。默认测试使用确定性模拟模型，不调用
付费服务；公开HTTP示例使用JDK HttpClient，凭证通过宿主提供，不写入图/参数/日志。
模型引用和handler版本参与身份；模型调用本身也可能计费，不能默认为无副作用重试。

ToolRegistry快照固定工具名称/版本、输入输出schema、读写性质、timeout、类别/并发、
幂等与取消能力及所需授权。宿主实现SDK调用、凭证供应和必要的幂等/对账；凭证句柄
不进入冻结控制数据、模型上下文或checkpoint。工具参数在预检和实际执行前检查。
原AsyncOperations仍是外部在途操作总账，未知取消不返还原额度。

每次工具调用带稳定逻辑身份和尝试身份；写工具默认不自动重试。只有声明并实际
实现幂等的写调用可按原效果合同重试；显式可恢复的单任务RECONCILE写节点每次重入须先
查询已提交intent，确认未调用且原子围栏旧请求后才可重发。普通RECONCILE声明、多任务
流水线和未知效果仍不能借此开启重试；模型或工具文本不能自行给调用添加此能力。
实际授权在调度前由宿主确定，不信任模型返回的“已授权”字段。

`AgentCallContext.operationKey()`向SDK提供原会话已提交的操作键。模型键由
run/path/node/iteration生成；工具键由已提交scatter批次键及有序slot生成，SDK和会话
共用同一键。STARTED同帧保存实际AttemptIdentity，包括attemptId、ownerEpoch及创建
修订。更换attempt或owner不把旧intent变成新授权；已保存结果可复用，未确认效果明确
失败，不自行重放。该键不替宿主实现远端幂等，不自动开启WRITE重试。

### 跨进程查询协议

模型客户端实现`ReconcilingModelClient`；工具实现`ReconcilingToolClient`且描述声明
`Recovery.RECONCILE`。`recoveryReference()`的确切引用参与图/会话合同，宿主负责在新进程
重新注册同一协议的实现。普通ModelClient仍按WRITE/NONE处理，持久预检会拒绝。

`reconcile`在原worker上运行，使用原operationKey及attemptId、递增ownerEpoch；它只能查询
供应商已有事实，不得重新调用模型或工具。三种`AgentOperationResolution`结果分别为：

| 查询结果 | 后续行为 |
|---|---|
| COMPLETED | 将供应商响应/实际用量写入原会话，复用结果，不再次发起SDK |
| NOT_STARTED | 必须原子阻止旧epoch此后产生效果；提交此证明，原重试策略安排下一attempt，共用原预留 |
| UNKNOWN | 明确UNKNOWN_EFFECT失败，不继续模型轮次，保留未知费用/预留 |

只提高ownerEpoch不能保证远端效果被围栏。宿主提供的供应商必须在相同操作键上原子检查
旧请求身份、执行效果和查询；不满足这一条件只能返回UNKNOWN。NOT_STARTED不是“暂未查到”
或“可能失败”。供应商返回实际用量超预算仍完整记账并失败，不能截断账单。

供应商发起或查询返回的`RetryableTaskException`不是未执行证明，不能借此启动下一attempt。
只有已提交NOT_STARTED事实的内部重试标记走原重试协议。查询异常、null stage、null结果或
回调登记抛错均不重新发起原调用，保留未知预留。写工具即使其Future已经异常结束，也不
表示副作用未发生；STOPPED但未确认的写效果同样以UNKNOWN_EFFECT停止后续模型调用。
只读工具的已结束失败仍可作为显式失败消息交给模型，未知计费不因此退还。

已完成响应的静态合同在结算时校验，且与恢复预检共用`AgentResponseContract`：输出schema、
允许工具/参数、静态权限、批次数及等待上限。SDK确已报告的用量完整结算；响应不合规时
只保存failureType，不把坏动作写入可恢复状态。操作阶段SUCCEEDED在这里表示响应及计量
已经确认，并不表示Agent动作成功；恢复遇到已保存失败直接INVALID_PROVIDER_RESPONSE，
不再次调用SDK或重复收费。实时宿主授权仍在原worker上的决策/实际调用处执行。
长期SDK回调只持必要schema、工具描述和静态权限，不持客户端、凭证、系统规则或运行历史。

同一在途intent可以跨三次owner接管，稳定键及attemptId不变、epoch递增；旧epoch的迟到
查询不能退款或改写新owner。查询在途被取消或超时后，已发布执行结果保持不变，同一
owner的迟到COMPLETED事实仍可经受限通道结算。engine.close后存储通道已关闭，迟到事实
不能假装已经落盘，原未知预留保留，宿主可用新引擎显式对账。

两个引擎的owner可暂时同时存活；接管用原revision/epoch CAS，旧owner在读取与claim之间
提交元数据会使新接管明确CONFLICT。宿主可在确认epoch仍未改变时有界重试，不把未知
claim结果当作可盲重试。接管成功后旧owner的SDK查询回调不能再提交，冲突使旧handle
明确失败，不得自动把旧回调升级为新epoch。

会话格式3保存查询intent；恢复不会重复预留。工厂的`ResumableTaskFactory`明确承诺按已提交
状态恢复同一在途attempt，原运行时保留其剩余期限/身份并重新取得有界执行额度。框架无法
从声明验证宿主远端的幂等性，不能据此承诺任意供应商的exactly-once。

`CheckpointTaskFactory.validateCheckpoint`在存储准备执行面、claim及任务创建之前核对输入、
窗口、会话、预算、工具批次/slot、intent与节点身份和响应schema，拒绝时不改变epoch或状态。
预算合同摘要改为递归排序对象键，修复不同JVM的Map.of遍历顺序造成相同配置恢复失败。
此前实验候选的不稳定摘要不是新格式的迁移证明，正式schema迁移仍由T09-15验收。

### 实时宿主授权

`AgentDefinition`可传入`ToolAuthorizationPolicy`，包含确切策略引用和宿主`ToolAuthorizer`。
正式Agent定义显式提供授权策略和图能力；声明的scopes仍参与校验。策略的名称/版本参与计划配置摘要，实时撤销状态留在宿主。
每批工具在DECISION、BEFORE_BATCH以及各工具BEFORE_INVOKE检查；需要审批时额外在
BEFORE_WAIT和AFTER_APPROVAL检查。整批预检失败不发起任何工具，实际调用前撤销会拒绝
对应调用；已经发起的兄弟请求遵循原取消/未知效果合同，不承诺撤销远端已有副作用。
回调在worker上运行，抛出的异常被转换为不含宿主异常消息的`ToolAuthorizationException`。
策略只能收紧本次会话已授予的scopes，不能扩权。凭证仍通过宿主SDK闭包提供。

`ToolDescriptor.cancellationCapability`显式声明UNSUPPORTED、REQUEST_ONLY或CONFIRMABLE；
模型通过`ModelClient.cancellationCapability()`声明，默认REQUEST_ONLY。仅声明CONFIRMABLE
且运行已取消时，宿主才可用`AgentCallContext.acknowledgeCancellation()`提交真实停止证明。
前两类不接受确认，真实stage完成仍释放外部在途额度；停止确认不退还未知费用。
Future.cancel不等于远端停止。取消能力参与正式Agent配置身份，不能在恢复时静默改变。

同一逻辑节点统一使用含显式generation（包括0）的`merak.operation.v2`身份，跨尝试及owner
保持稳定，不同节点代际使用不同键。会话仅写入和接受格式7，历史会话须隔离，禁止降级读取。

## 预算与上下文

会话预算独立记录预留、已发生及未确认用量。模型轮数、token、调用次数、工具数、
在途请求和墙钟预算共同约束；Loop/RunResources额度不替代模型业务预算。批量工具
先原子预留，全额预算不能被每个并发孩子重复取得。取消不退还已经花费的用量。

供应商无法事前严格限价时，费用是有可能超出的估计预算；必须记录估计与实际值，
传递供应商可用的硬上限。实际用量超预留仍记账并明确失败，不能截断报告或把差额
归零以假装未超预算。测试覆盖并发预留、取消、迟到结算、超报、预算耗尽和重复结算。

上下文区分系统规则、用户输入、检索材料、工具结果、运行元信息和artifact引用。
每项及总窗口/历史有字节上限，不保存模型隐藏推理。对外事件仅含模型/工具请求与
完成、预算变化、等待及终态元信息，默认日志不含业务参数或明文凭证。

### 过程事件与最新诊断

通过原`JobHandle.events()/observe()`读取`RunEvent.Kind.TASK_EVENT`，用`AgentEvent.from`
提取模型/工具请求与完成、预算变化、等待/恢复和终态。所有事件共享原owner序号和
attempt身份，采用原有界历史及观察者执行面，不新增事件队列或业务线程池。Agent事件
只含确切引用、调用ID、状态、异常类型和用量，不包含prompt、参数、正文、凭证或隐藏推理。
观察者可能因容量不足丢弃事件，应检查`droppedHistory/droppedDeliveries`，不能用事件流
重建可靠财务账本或将其视为耐久审计日志。

通用Task可用`context.events().emit(TaskEvent)`发布显式元数据（每条最多16KiB），或登记
`TaskDiagnostic`（每份最多8KiB）。每运行在途事件与诊断条目均受`eventHistoryCapacity`
限制；不同诊断占用同名key被拒绝，同一诊断重复登记幂等。`true`只表示成功入队，owner
仍校验当前attempt；容量不足或通道封闭返回false。源数据冻结，不接受任意对象或回调载荷。

`registerDiagnostic(key, diagnostic, onRunTermination)`另从原取消执行器预留一个动作名额，
在成功、失败、取消、超时、关闭及owner意外停止时至多收尾一次。动作始终在取消执行器
上运行；登记消息尚未被owner接纳即终止也会回收预留。重复同一诊断保留首次收尾动作。
收尾动作必须幂等：登记与终止竞争时可先于方法返回执行。登记返回false时调用方负责
自己的未登记资源；取消动作容量耗尽会抛出明确拒绝异常。

`acquireDiagnostic(key, initial, onOwnerStop)`经原owner确认返回当前run/owner同名共享
TaskDiagnostic；并发请求只保留首个source及收尾，同名namespace必须一致。回执复用原
有界CompletionViews/CallbackFuture，用户回调不在Actor执行；未接纳消息被丢弃或容量
封闭时回执明确失败，收尾槽位回收。候选source被已有source替代时，调用方负责释放
该候选附带的资源。Agent据此获取原run共享投影，正常结算不持有Controller或输入。

这是显式可重建观察合同，持久模式允许获取；旧opaque registerDiagnostic仍被拒绝。
诊断对象和收尾闭包不序列化。恢复后的等待期间诊断可以为空，实际任务按已确认状态
重新获取source后显示；旧owner诊断对象不能覆盖新source。收尾按owner生命周期触发，
包括持久suspend，不代表run业务终态或已完成财务封账。`updateIfNewer(revision, values)`
单调接纳状态修订，普通update不重置修订门槛；Agent只有状态回执确认后更新投影。

持久模式的必需封账另由初始化版本4的`FinalizingTaskFactory`参与原终态提交，不再依赖
本进程是否曾重新获取诊断。恢复等待后取消/超时/关闭、停机已过期均同事务封闭预算，
未确认效果保留原预留；`AgentEvent.latestUsage`可从handle确认业务状态读取结果。
纯转换在原有界存储执行面计算，owner接纳后随终态/outbox提交，详见[任务状态](TASK-STATE.md)。

Agent在运行根登记预算收尾，终止后取消尚未发起的预留并保留已发起请求的未知费用。
`AgentEvent.latestUsage(handle)`或`handle.taskDiagnostics()`读取最新计量，包含失败及取消。
终态事件记录发布时快照，异步收尾或迟到SDK计量可继续更新诊断，不能改写已冻结结果和
事件历史；观察终态事件不等于异步账本收尾已经结束。SDK持有的sink在节点停止后断开
owner引用，回调只保留受限结算通道、小型诊断投影与元数据，不保存发送过的上下文。

## 等待与确认

AwaitEvent使用原RunController的WaitRequest/等待快照及JobHandle唤醒入口。Agent确认已通过
实际JDBC暂停/恢复流程，审批消费的真实强杀矩阵继续补充。等待记录由原owner拥有，受总量、
事件字节和期限限制；父取消/超时封闭登记，旧run/attempt/轮次/owner/事件ID被拒绝。
普通内存提交只保证当前进程；跨重启使用显式持久入口及可恢复供应商合同。

确认动作绑定规范化工具名称/确切版本、参数内容hash、权限及有效期。批准后执行
原冻结动作，不能重新询问模型后用不同参数替代；改变参数必须重新确认。拒绝、
过期、重复唤醒和旧确认都不能发起工具。批准的动作仍要通过当时的宿主授权与预算。

## 实施与验收

1. 实现公开动作/输入/模型/工具数据合同、不可变注册快照和有界预算账本；专项验证
   不作为可运行Agent的完成证明。
2. 接入普通图/Loop/声明分支/FanOut，实际执行Finish、Continue、CallTools、Fail，
   单worker单Actor且控制命令可响应；每会话隔离，不捕获跨运行可变状态。
3. 将有限事件等待接入同一owner，再实际执行AwaitEvent和参数绑定确认；不得以
   UnsupportedOperationException或静态模拟响应代替本动作验收。
4. 提供多路检索汇总、并行工具并继续两轮、等待确认后执行模拟工具三类真实流程。
   未知工具/越权/schema/无限继续/预算/工具超时、取消与迟到均检查可解释终态。
5. 真实JAR消费者、双JDK及公开HTTP本地替身完成回归，后续P8补充恢复/owner fencing/
   效果未知与崩溃矩阵，P9补充性能和长稳。原范围全部保留。

## 合同组件验证进展

`merak.agent`已提供五动作、ModelClient/ToolClient、确切版本ToolRegistry、AgentDefinition/
AgentInput、AgentApproval和AgentUsage；输入深冻结且拒绝任意对象及默认槽。工具效果、
恢复、schema、类别、有限timeout、并发、权限和确认要求来自宿主登记快照。

AgentActionCodec的格式版本为1，严格检查字段、重复JSON键、动作、确切工具版本及有界
整数等待时长；不启用反射多态。AwaitEvent允许无工具的普通等待，CallTools要求非空批次。
审批摘要递归排序对象键，同时绑定调用ID、确切版本、参数数字类型、权限和到期时间。
摘要校验本身不消费审批；一次性消费仍须接入owner等待后验证。

内部AgentBudget原子预留整批工具，模型/工具共享估计费用和在途总量。关闭只取消尚未发起
预留，已发起或取消确认但未结算的请求保留未知用量；确认只释放并发。实际用量以
BigInteger累加，超报完整记账并封闭新预留；重复回调不重复记账。AgentWindow固定SYSTEM
消息、保留来源标签，按总UTF-8字节和条数淘汰最早历史；目标始终计入窗口，过大的新消息
明确失败。窗口不解析正文中的授权指令，也不存隐藏推理。

历史证据`agent-contracts-targeted-v2`的49项组件测试及`agent-contracts-full`双JDK各773库+
26默认消费者+26宿主依赖消费者全部通过。首轮1项JSON null错误类型失败保留，修复后使用
新批次复验。该历史批次只有组件及原有消费者，不能用它证明本轮Agent实际图接线；
新实现/消费者须对应agent-runtime批次。过程事件、动态宿主授权和P7完整验收仍保留。

## 原owner进程内等待合同

同步Task在节点末尾调用`context.requestEventWait(WaitRequest)`；异步Task返回
`TaskOutcome.waiting`。请求包含有界key、深冻结metadata、宿主固定的eventSchema、
有限timeout及maxEventBytes。等待与FanOut/Loop互斥且必须是流水线末尾动作。
owner发布`WaitSnapshot`，释放原节点Actor与worker调度许可；没有新调度器或永久Future。
如果本运行的全部活跃scope只剩事件/子运行等待，run进入WAITING；还有异步请求、重试
或就绪工作时仍为RUNNING。唤醒后的工作继续使用原run、attempt、deadline和资源登记。

```java
var request = new WaitRequest("answer", Values.empty(), outputSchema,
        Duration.ofSeconds(30), 1000);
// 节点最后一步
context.requestEventWait(request);
// 宿主通过原JobHandle取得等待身份并提交事件
WaitEvent event = waitSnapshot.event(UUID.randomUUID(), Values.of("answer", 42));
CompletionStage<EventReceipt> receipt = handle.signal(event);
```

`signal`在调用方按当次快照做schema/字节预检，再预留原有界完成发布容量后入邮箱。
owner最终核对run/path/node/iteration/attempt/token/owner/创建修订、waitId、key与有效期，
以及原等待/attempt/作业最早deadline。只有ACCEPTED表示已在当前进程接纳，不表示已
持久化或业务已成功。成功事件作为`WaitResult`放入保留output键`event`，后继任务读取。
不合法payload不消费等待，重复/旧/过期事件不重新执行；并发事件与取消只允许一次结果。
事件回执通过原CompletionViews/CallbackFuture隔离发布，业务回调不进入owner控制线程。

`maxEventWaitsPerRun`默认1024、`maxEventWaits`默认4096、`maxEventBytes`默认65536。
超额在发布等待前失败，跨Loop/FanOut共享原RunResources额度；终止和关闭幂等回收。
`resourceStatistics.activeEventWaits/eventWaitAdmissionRejections`公开当前量及拒绝数。
每个活跃等待保留完整合同；终态等待仅保留最近`eventHistoryCapacity`项。历史淘汰后旧
事件返回UNKNOWN_WAIT而不再次执行，不承诺无限历史去重或持久续读。

本入口是嵌入式宿主API，不是公开网络认证端点。宿主负责调用者认证、权限及凭证；
随机waitId用于关联和旧身份隔离，不替代授权。metadata可能包含需要确认的业务参数，
应仅对有权审批的宿主界面开放，不放明文凭证。默认描述和日志不输出payload。

真实JAR示例为`examples/consumer/src/main/java/example/EventWaitExample.java`。
等待过期、attempt超时、作业总超时、取消和close均关闭登记；Loop与FanOut中的等待
使用各自子路径/轮次，不受旧事件唤醒。跨重启等待、持久事件去重、owner接管及暂停
仍须完成P8的事务与崩溃矩阵，Agent审批消费仍须在实际控制图中接上本入口。

`event-wait-full-v2`最终候选在JDK17/21各809库测试、27默认及27宿主依赖JAR消费者
全部通过，JDK21行5590/5922、分支3782/4530，409源码/构建文件摘要一致。首轮测试
Optional访问编译失败、运行级状态刷新重复提交RUNNING转换失败均保留；修正后44状态
专项及完整回归通过，未修改原严格状态机合同或降低门槛。

## 实际图接线细节

1. `AgentJobs.graph`冻结完整确切版本控制图，`AgentJobs.job`以参数保存每运行输入。
   原owner会话按run隔离。轮次模型节点只把结构化action放入output；
   决策节点按五动作选择声明出口。Finish/Continue及工具结果最终产生唯一LoopStep。
   工具分支和审批后工具分支可以各自请求同一个冻结工具模板，避免ALL_TERMINAL在全部
   输入SKIPPED时仍执行造成错误。只有确实需要汇合工具失败时声明handledFailureInputs。
2. 工具子模板按允许的确切版本预声明静态节点，各有category、timeout及效果合同；
   全批预检后原子预留，在调用前再校验宿主权限/schema。FanOut并发窗口取本批涉及工具
   的声明及会话在途/并行限制，不能让无关低并发工具限制所有批次。失败工具返回明确
   带来源的失败数据，不把失败输出合入成功结果。
3. AwaitEvent带工具时，等待前生成AgentApproval及hash/期限，批准后执行原冻结动作；
   没有工具时作为普通事件等待，将事件数据以RUNTIME来源加入下一轮。凭证及新的宿主
   权限不来自事件文本。CallTools遇宿主requiresApproval声明也必须先进入确认等待。
4. carry显式编码有界上下文/淘汰计数，系统来源仍与固定宿主规则核对；Session账本跨轮
   共享。SDK回调只捕获受限结算入口、必要schema等小元数据，不捕获Controller/整份历史。
   AgentCallContext使用原AsyncTaskContext.control()的轻量取消控制视图，避免SDK永久保留大载荷。
5. SDK发起后同步抛错使用明确的UncertainAsyncOperationException合同。原Pipeline普通
   发起失败仍维持旧合同；显式未知异常保留AsyncOperations原额度直到真实停止确认。
   Agent适配器不能用Future.cancel冒充远端停止，也不能自动返还未知费用。分别验证
   同步发起失败、晚到完成、取消确认、原额度和业务用量不被重复释放。

## 嵌入方式

`AgentJobs.job(name, definition, input)`返回一个普通MerakJob，提交给已有MerakEngine，
仍返回同一个JobHandle。工厂固定传入的AgentInput；通用Job参数不会替换目标或授权。
每次编译创建独立AgentController会话和预算，复用Job/Definition不会共享跨运行可变状态。

```java
ModelClient model = (request, control) -> CompletableFuture.completedFuture(
        new ModelResponse(new AgentAction.Finish(Values.of("answer", 42)),
                new ModelResponse.Usage(4, 4, 0)));
AgentDefinition definition = new AgentDefinition(
        new TaskReference("example-model", "1"), model, Values.empty(), "Host rules",
        new ToolRegistry(), Set.of(), Set.of(), ConfigurationSchema.anyObject(),
        AgentLimits.defaults(), ToolAuthorizationPolicy.declaredScopes(), Optional.empty());
JobHandle handle = engine.submit(AgentJobs.job("answer", definition, AgentInput.goal("question")));
MerakJobResult run = handle.await();
if (run.isSucceed()) {
    AgentResult result = AgentResult.from(run.result());
}
```

Finish验证输出schema，Continue只追加ASSISTANT来源数据，CallTools全批预检后原子预留，
AwaitEvent无工具时接收普通事件、带工具时等待绑定hash的确认，Fail提交有界错误码。
requiresApproval工具即使被CallTools直接选择，也自动进入原等待；确认字段禁止替换参数。
批准/拒绝只消费原等待一次，之后执行原冻结调用；工具结果正文不改变系统规则或权限。
原Loop节点maxElapsed保证Agent墙钟硬上限，外层Job超时放宽或设为无限仍不能延长它。

模型节点使用`model`外部类别并声明WRITE/NONE，避免默认安全重放；工具节点使用静态
登记的类别/timeout/效果合同。会话并行窗口还服从原引擎Actor/外部类别/总量额度，
一个Actor许可下多个异步工具会串行发起，不能为了Agent绕过该额度。

工具的普通已结束失败可以作为明确TOOL失败数据交给下一轮；失败输入不携带伪造成功值。
无法确定外部效果的异常和Future取消导致UNKNOWN_EFFECT或明确失败，工具超时给出
TOOL_TIMEOUT，不自动再次询问模型以掩盖未知操作。原外部额度保留到真实完成、宿主停止
确认或引擎关闭时记录abandoned。供应商同步发起抛错及null stage按未知处理，不假设未发送。
工具正常响应按登记费用记已花费的估计用量；失败无计量时保留未知预留，不宣称实际账单为零。

AgentResult包含成功输出、已花费/预留/未知用量及上下文淘汰数；失败运行使用原
MerakJobResult、最新TaskDiagnostic及已接入的AgentEvent过程事件观测。系统规则在图计划中仅保存
摘要，模型/工具版本、非敏感配置、权限和有限预算纳入原计划；内部工具及合同字段规范
排序，独立JVM和不同工具声明顺序不能改变相同配置的计划身份。

## 示例与HTTP

`examples/consumer/src/main/java/example/AgentExamples.java`提供三类实际模拟流程：
双来源检索与汇总、并行工具后Continue再Finish、确认后执行一次模拟写工具。使用真实
Merak JAR及原调度器，没有付费模型或外部业务写入。

`JsonHttpModelClient.java`是JDK HttpClient的公开JSON/HTTP接入示例。宿主提供endpoint、
HttpClient及bearer token供应函数；凭证仅进入HTTP头，不进入ModelRequest、计划或日志。
请求包含model确切引用、goal、来源上下文、非敏感配置、工具schema/效果/确认声明、输出
schema、`max_total_tokens`、估计费用预留及剩余轮数/工具调用数。供应商须实际支持总token
上限，不能把仅output上限伪称总上限；供应商限制不足时使用保守预留，实际超报仍记账失败。

响应格式如下，拒绝未知字段/动作、重复JSON键、浮点或负用量及超大响应：

```json
{
  "action": {"formatVersion": 3, "type": "finish", "output": {"answer": 42}},
  "usage": {"inputTokens": 4, "outputTokens": 4, "estimatedCostMicros": 0}
}
```

请求及响应均有1MiB总字节上限；响应使用有界BodySubscriber，不先无限读入内存。
传输错误和本地Future.cancel不证明远端已停止；没有远端确认时保留原额度，关闭标记
abandoned。默认回归只调用本机临时HTTP替身，验证真实头/请求和成功、未知动作、重复键、
负计量、超大响应及HTTP错误；没有调用付费模型或依赖私有SDK。

## P7逐项退出裁定

2026-11-30在P6全部依赖退出后，按EXECUTION-PLAN逐条复核以下十一项。没有新增引擎、
私有SDK依赖或另一套预算所有者；实际Controller使用原TaskStateAccess和唯一RunController。

| 任务 | 实现与直接验证 | 裁定 |
|---|---|---|
| T08-01 | AgentInput/Definition/Jobs、InputData/Runtime/Boundary、同发布图并发不同goal | 已验证；输入按run参数保存，有限预算/终止明确 |
| T08-02 | AgentAction/Codec、Controller决策及原Loop/分支/FanOut/WaitRequest | 已验证；五动作均实际执行，非法动作在SDK前拒绝 |
| T08-03 | ModelClient及公开JsonHttpModelClient、本机HTTP替身/真实JAR | 已验证；严格协议、有界请求响应、默认无付费调用 |
| T08-04 | ToolRegistry/Descriptor、CancellationCapability及BoundaryRuntime | 已验证；确切版本/schema/效果/恢复/并发/期限/类别/权限 |
| T08-05 | AgentAuthorization各调用边界及DurableAgentRecovery数据边界 | 已验证；动态撤销、文本不扩权，宿主凭证不落盘 |
| T08-06 | AgentBudget/Session/Controller/SDK结算及持久查询恢复 | 已验证；预留/已发生/未知独立，迟到实际用量不丢弃 |
| T08-07 | 原owner会话CAS、批次预留/并发结算/超报/退款 | 已验证；不同孩子不各拿全额预算，超报完整记账失败 |
| T08-08 | AgentApproval/hash/权限/有效期及JDBC审批暂停恢复 | 已验证；原冻结调用一次，新epoch及重复消费围栏 |
| T08-09 | AgentWindow/Input/Message来源、条数/UTF8/GC及真实落盘检查 | 已验证；公开来源保留，模型私有状态不序列化 |
| T08-10 | 原有界TaskEvent/RunEvent/Diagnostic与run/owner修订 | 已验证；模型/工具/预算/等待/终态可观察且脱敏 |
| T08-11 | 实际JAR三类AgentExamples及公开HTTP/耐久消费者 | 已验证；检索汇总、并行继续、审批后模拟写均有结果断言 |

本次分层证据：

- `p7-current-contracts`：JDK21直接相关18类228项通过，包含五动作、越权/未知/schema、
  预算/轮次/工具期限、并发结算、动态撤销、40轮取消、过程事件、窗口/GC、坏会话及
  实际Agent模型/工具查询与审批暂停恢复。SHA-256：
  `1e45bed7da9e6a713ae7372dcd23c6434d930647c1000d39005f2693985760f4`。
- `p7-jar-host-jdk21`：真实二进制/sources/Javadoc及host-versions消费者16项通过；
  Agent合同/本地HTTP/耐久Agent使用安装JAR。SHA-256：
  `614f6b3c3bc5942d81c8c30049d48dacb43a79739ae4dfa5ac7927ae8df8342a`。
- `agent-durable-data-boundary-v2`：35项通过，其中新增公开JDBC流程把含宿主凭证和
  私有推理状态的SDK对象留在宿主；真实运行/暂停/恢复只保存公开goal、检索材料和artifact
  引用，检查checkpoint、过程元数据、outbox和两个ZIP条目均无私有哨兵。首轮StoredEvent
  访问器误写导致编译失败，0测试，原报告保留。SHA-256：
  `b45ec1993945f1c6c6bb5ea418b192e8fa1fa99f0711a3ccc90e435870f52d04`。

逐条要求和阶段门槛已满足，剩余工作记0；报告成功本身不代替此裁定，不跨批次相加为
总测试数，本次没有执行全库或最终双JDK。P8完整退出及P9最终交付仍是必需任务。

## 当前边界与剩余

- 供应商费用无法事前严格限制时采用保守预留和可超出的估计预算，实际超报完整记账；
  供应商token/费用硬上限须由宿主适配器和实际服务共同实施。
- 模型/工具只有提供实际查询及旧请求围栏能力，才能将恢复结果判为NOT_STARTED并重发；
  普通WRITE/NONE不自动升级为可重放。UNKNOWN明确失败并保留未知预留，不承诺任意
  外部系统exactly-once。任务真实强杀/接管矩阵继续按P8独立验收。
- 宿主客户端/凭证/诊断闭包不序列化。宿主主动放进公开参数、SYSTEM、工具结果或artifact
  内容的数据仍属于业务数据，不由框架推断其秘密属性；不要把凭证放入这些公共数据面。
- 原TaskStateAccess随attempt停止而封闭，settlement受限通道只结算已有键，结束后自动
  移交同epoch终态存储；不授权新预留/start，不改写已交付结果。未知费用不因停止而清零。
- P8宽转换事件上限、存储消息缓冲/暂停取消竞争、完整集成裁定继续实施；P9最新性能、
  指标/可观测性、10000短运行、2000取消、60分钟长稳、依赖审查与最终独立制品仍待退出。

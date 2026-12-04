# 原 owner 的任务事务状态

`MerakTaskContext.state()` 和 `AsyncTaskContext.state()` 返回本次 attempt 的
`TaskStateAccess`。它把任务需要跨节点/轮次保存的显式数据交给原 JobActor 管理，复用
原存储事务、完成发布执行面和恢复流程。没有新的执行引擎、任务调度器或线程池。

## 读写与可见性

```java
// AsyncTask.executeAsync(context) 中，先提交预留，再执行后续动作。
return context.state().compareAndSet("session.v1", 0, Values.of("reservedTokens", 17L))
        .thenApply(update -> {
            if (!update.applied()) throw new IllegalStateException("Session already exists");
            return TaskOutcome.waiting(Values.empty(), Values.empty(),
                    new WaitRequest("approval", Values.empty(),
                            ConfigurationSchema.anyObject(), Duration.ofMinutes(1), 1024));
        });
```

实际编译的公开 API 用例见[独立 JAR 消费者](../examples/consumer/src/test/java/example/DurableRuntimeConsumerTest.java)。
同步任务也可使用该通道，但阻塞等待会占用原 worker；网络调用流程应组合异步 stage，
不要在 Actor 控制面执行阻塞操作。默认延续使用现有有界 `merak-callback-*` 执行面。

- `read(key)` 返回 `TaskStateSnapshot(revision, data)`。不存在时 revision=0、data 为空。
- `compareAndSet(key, expectedRevision, next)` 成功返回 applied=true，修订恰加 1。
  冲突返回 applied=false 和当前快照，不改状态，也不自动重试或重复业务副作用。
- key 是本 run 共享的名字，1到256个ASCII字母、数字、下划线、点或连字符。建议包含
  数据格式版本。不同 run 相互隔离，同一 run 的 Loop/FanOut 子作用域共享状态。
- 数据只接受命名 JSON 标量/对象/列表，拒绝默认槽、null、任意 Java 对象及超限数据，
  发送前深冻结。响应和查询快照不可变，不保存业务函数、诊断对象或 SDK 客户端。
- 状态没有删除入口，修订不会因删除重建而回到0。空数据也可作为已存在的状态保存。

普通 `submit` 的成功回执表示原 owner 已接纳；`submitDurable` 的成功回执须等到完整
运行树、状态和元数据 outbox 的同一事务提交确认。JobHandle 的
`taskStateSnapshots()` 在持久模式只显示最后确认的不可变帧，不能读到候选状态。

成功写入沿用原 RunEvent 序号，产生 `merak.state/STATE_CHANGED` 任务元数据事件，
只包含 key 和状态修订，不包含状态数据正文。读操作及 CAS 冲突不会产生更新事件。
公开状态查询本身会返回宿主明确保存的数据，因此不应在其中放凭证或 SDK 对象。

该 API 不执行业务事务函数。需要批量更新多个业务字段时，将它们放在同一个值文档
中一次 CAS；计算和校验在任务的 worker/回调中进行，owner 只核对身份、修订及封闭数据。
收到 CAS 冲突后，调用方按当前快照重新计算，并自行设置重试/截止上限。

## 身份、容量与取消

每次请求绑定创建通道的原 run/path/node/iteration/attempt/epoch。只允许原 owner
仍拥有的 QUEUED/RUNNING/ASYNC_WAIT attempt 访问；旧尝试、等待/子图控制中的旧父
任务、终态任务和分离通道不能更新状态。任务或通道停止后清空发送引用，SDK 即使保留
旧通道，也不能继续持有可用的 owner 发送入口。

状态条目数和本 run 未结束的状态请求数分别受 `eventHistoryCapacity` 限制，每条状态
数据受 `maxEventBytes` 限制；跨所有子作用域累计。整个持久 checkpoint 还受
RunStore 的快照及事务字节上限约束，超限失败，不截断数据或淘汰修订依据。
状态请求使用已有有界完成/回调容量，无法预留时明确拒绝，不退回公共无界线程池。

`TaskStateException` 只公开 UNAVAILABLE、CLOSED、STALE_ATTEMPT、LIMIT 或 DATA，
不携带状态正文或宿主 cause。存储失败则沿用 `DurabilityException` 的结果未知/冲突等
合同，不把事务异常解释成肯定未写入。

取消/暂停在存储仍挂起时先结束未确认的状态回执，后续外部调用不因一个迟到确认而
继续执行。事务可能已经写入，状态仍以数据库真实结果为准；取消不能撤销此前已经
发出的世界效果。收到成功回执之后，任务在真正发起 SDK 前还须核对取消及权限。
发出请求后不等待回执便结束任务的写法，不构成已接纳保证。

## 持久与恢复

状态保存在原 owner checkpoint 的可选 `taskStates` 字段中，每个条目显式记录修订和
数据；旧 checkpoint 没有该字段时恢复为空。已有 reader 不能理解新字段时明确拒绝，
不静默丢弃状态。该扩展没有改变原运行/节点/等待身份，也不重置资源与时间预算。

恢复在 claim 前校验名字、条数、字段、非零修订、数据类型和字节；失败不接管旧 owner，
也不留下部分状态。新的 JobActor 加载同一份数据，已完成节点无需重新创建状态。
真实强杀测试在状态事务 commit 前/后分别退出子 JVM，恢复后的同一逻辑操作先读
已保存记录，再决定是否创建预留；两种情况最终都只有一次状态修订和一份预留。

这不是外部效果幂等协议。单纯读取预留数据无法证明 SDK 是否执行过，调用方仍需
稳定操作键、明确 intent、已提交结果和幂等/对账能力。两引擎接管后的旧 owner 即使
尚有活跃通道，其状态写入仍被存储 epoch/CAS 拒绝，不能改动新 owner 的已提交数据。

## Agent 预算组件

原 `AgentBudget` 已增加内部显式 checkpoint/restore，继续使用同一个账本实现。
预留使用单调稳定ID；保存模型/工具调用数、实际/预留token与费用、封闭状态，以及每份
PLANNED、ACTIVE、ACKNOWLEDGED预留的确切工具、并发、额度和未知标记。
SETTLED预留不再占用未结算表，高水位ID和累计调用/已花用量保留，不能重新获得预算。

恢复重新计算预留金额、在途数、未知数和工具并发，并与保存计量核对。预算合同变化、
工具版本/费用/并发不一致、重复ID、无效阶段、坏字段/计量等被拒绝。费用超报后的实际
BigInteger数值及sealed状态也保留，不能截断后假装未超限。恢复只处理显式数据，不运行
工厂或反射创建业务对象，错误不附带载荷/cause。

实际AgentController现已将预算、批次、稳定操作intent和结果接入该状态；没有第二份
内存预算权威。**AgentJobs已有可复用确切版本图，但尚未交付Agent跨重启恢复。** 预算及
intent确认后才回worker调用SDK；响应/实际用量保存后再完成原节点。审批消费、未知
效果对账、claim前会话语义预检及对应强杀验收继续实施。

## Agent 会话候选与操作关联

包内`AgentSessionState`继续使用原AgentBudget，把账本与操作表/批次一起编码为版本2
显式数据；`AgentSessionAccess`在原TaskStateAccess的`merak.agent.session.v1`键上提交。
实际AgentJobs所生成的唯一Controller已全面使用它，移除了预算、volatile批次和预留
对象闭包。版本1仍可读取并晋升，但不会伪造其中不存在的actual attempt证据。

每项操作保存稳定key、请求摘要、reservationId、确切ToolCall（工具时）、阶段、公开
响应/计量和超报标记。批次记录有序slot的键与内容摘要，重复提交同一批次返回原预留；
更换数量、顺序、参数或版本被拒绝。已结算操作仍保留关联，不能因预算删掉SETTLED
预留而重新收费。操作数受maxTurns+maxToolCalls约束，批次数受maxTurns约束，文档
字节仍受原状态键和整个checkpoint限额约束，满额失败而不淘汰幂等依据。

| 阶段 | 含义与约束 |
|---|---|
| PLANNED | 原子预留存在，尚未允许SDK发起 |
| STARTED | 发起意图已登记；只能从PLANNED转换一次 |
| UNKNOWN | 无法确认效果，保留未知费用及尚未确认的在途额度 |
| STOPPED | SDK已确认停止，释放并发；没有实际计量时仍保留费用 |
| SUCCEEDED | 响应与实际计量在同一候选；重复相同响应不重复记账 |
| CANCELLED | 确定未发起的预留释放，但保留原操作身份与累计调用数 |

已STARTED操作不能仅因重新读取而再start。恢复调用者应使用已保存结果，或按确切
外部合同进入查询/未知处理。SUCCEEDED表示已记录响应；如果供应商超报，响应与完整
实际费用仍一起保存且budgetExceeded=true，账本sealed，运行不能冒充预算内成功。
close释放确定未发起的预留，已发起请求转未知，晚到真实用量可在数据模型上继续结算，
不会因取消退回实际费用。工具超报后封闭其它未发起模型时，零用量结算仍保留已超报值。

候选转换在任务执行面计算，CAS冲突按新快照重算，最多128次；转换函数必须无SDK等
副作用。仅成功回执后才可继续后续动作，存储失败/取消不授权SDK。状态的业务语义
恢复核对操作/预留一一对应、连续ID、账本累计计量、阶段、工具参数、批次有序摘要及
数据合同，拒绝坏文档，不附带正文/cause。**当前这层会话校验发生在状态访问时，尚未
接入Agent图的claim前预检；不得与通用TaskStates的claim前结构校验混为一谈。**

SDK通过`AgentCallContext.operationKey()`取得已提交会话操作键；模型使用节点实例键，
工具直接使用已提交批次+slot键。版本2的intents同帧保存实际AttemptIdentity，核对运行、
节点、尝试、epoch及创建修订；模型键必须与节点对应，混run或孤儿intent拒绝恢复。
SDK取消后原状态通道封闭，终态普通commit继续拒绝。现在可通过新增的显式
[终态对账入口](TERMINAL-TASK-STATE.md)保存迟到实际用量；AgentSessionAccess遇到该
通道先封闭会话候选，保留实际费用并拒绝新预留。实际Controller的SDK回调已自动使用
跨attempt settlement；正常响应、超报、取消后的迟到响应继续经原owner或终态同epoch
后端结算，结果和控制终态不变。不能据此宣称供应商跨进程效果恢复已经实现。

准备取消或最终授权拒绝时，当前调用的原子门禁证明SDK尚未执行，按已提交的实际
attempt核对后释放该操作的零用量预留；其它尝试的intent不能被退款。原子门禁开始SDK
后取消只能记未知，真实结束或SDK确认前仍保留原外部额度。普通错误确认本次外部请求
已结束，但没有实际用量时保留未知费用。已完成SDK的结算通道及时关闭，未知请求的
通道仅用于后续停止确认/实际计量。诊断带已提交修订防止慢回执回退，不决定业务准入。

现在诊断也不存于Controller：原owner的`acquireDiagnostic`返回run/owner共享source，
版本化Agent图可跨run使用；不同目标/上下文作为`agentInput`参数传入，同图引用不变。
AgentWindow格式2携带goal，模型操作摘要包括它；AgentInput格式1拒绝未知字段及
SYSTEM/ASSISTANT/TOOL/RUNTIME初始来源。图定义合同不再包含某次运行输入。
普通持久图的真实暂停/恢复测试验证从确认状态重建诊断及旧source隔离；恢复等待期间
瞬态诊断可为空，实际任务获取后重建。不把这解释为Agent预算已在无任务恢复/取消时
可靠收尾，供应商效果与会话claim前预检仍须完成。

`agent-controller-session-lifecycle`126项及`agent-controller-session-cross`205项JDK21
相关测试通过；新增实际AgentJobs核对SDK键/attempt与owner状态、并行工具计量、取消
后迟到响应、类别拒绝、intent后撤权及取消退款、十轮通道回收，另有v1晋升、真实attempt
JDBC往返及6种坏intent。该候选未运行双JDK全量；历史full报告保持原候选口径。

新增测试直接使用原JobActor/JDBC及公开suspend/resume：同一预留跨暂停恢复复用、
会话结果已提交但节点失败后重试不再次执行合成调用、八个FanOut孩子并发结算，以及
存储失败/取消门禁；另有JDBC数据往返、深冻结、超报封闭和17类关联损坏用例。
这些是会话组件测试，尚未包含公开AgentJobs的跨进程SDK效果恢复和新增强杀验收。

`agent-session-contracts-fixed`的104项专项全部通过。原`agent-session-contracts`有1项
真实错误：工具超报后，释放未发起模型的零用量结算因总账已经超限再次抛错，打断会话
封闭。修复保持原账本已记录的费用及sealed，继续封闭其它未发起项。`agent-session-initial`
与`agent-session-v2`分别是原始泛型推导及测试Option API编译错误，零测试，不计通过。
原件均保留；`agent-session-v3`的84项成功是添加该超报反例之前的限定候选。

最终候选`agent-session-full`在JDK17/21各通过1222项库测试、42项默认真实JAR消费者、
42项真实host-versions消费者，零失败/错误/跳过。489个候选文件及全部归档摘要一致；
JDK21行7800/8165、分支5896/7433。原35个运行时强杀实例继续回归，本批没有新增实际
Agent强杀边界。完整报告SHA-256：
`9d37b21d3658b23ef64d2318a4c2f2067e126caa63705c4d9af920890eae4011`。

## 验证范围

专项包括公开状态查询/回执栅栏、两个 run 隔离、动态孩子并发 CAS、暂停恢复修订不变、
状态提交失败、取消/暂停阻止后续调用、两引擎旧owner拒绝、损坏恢复先于claim、容量与
深冻结、通道分离，以及预算 JDBC 往返、未知/超报/漂移和15组坏数据。
`DurableRuntimeCrashTest`新增状态事务前后两个实际子JVM强杀场景，原有场景继续保留。
所有批次及完整回归结果由 TASKS/current.json 绑定，局部成功不替代完整 Agent 验收。

`task-state-full`在JDK17/21各通过1190库测试、42默认真实JAR消费者、42真实
host-versions消费者，零失败/错误/跳过；485个候选文件及全部归档摘要一致。
JDK21行覆盖7649/8015、分支5734/7229。完整报告SHA-256：
`b6a3b64a859ef7d3f23d570208e9c3d97b8a4c7c1b52ecbdaa120e3127e3f848`。
本批保留35个真实运行时强杀实例（30种边界及5次嵌套重复），新增状态事务前/后两个
场景。首次`task-state-initial`请求不存在的AgentRuntimeIntegrationTest，实际43项通过
仍因缺失测试判失败；后续批次使用真实AgentRuntimeTest，原失败报告保留。

## 跨 attempt 的受限结算通道

任务可以在原状态通道仍有效时调用`context.state().settlement()`，取得独立的
`TaskStateAccess.Settlement`。它只用于记账，`isSettlementOnly()`恒为true；原attempt
结束后仍可更新已经存在的业务状态键，不重新开放旧任务的执行、分支或输出权限。
预留/intent依然要先用原通道提交，创建结算通道本身不创建状态、不证明SDK已执行。

```java
TaskStateAccess.Settlement billing = context.state().settlement();
// 先确认既有状态/预留，再发起SDK；其回调只做数据结算。
return externalResponse.thenCompose(response ->
        billing.read("usage.v1").thenCompose(before ->
                billing.compareAndSet("usage.v1", before.revision(), response)))
        .whenComplete((receipt, failure) -> billing.close());
```

示意代码中的`externalResponse`返回已校验的完整候选Values；业务方还须核对操作身份、
实际计量和幂等重复。可实际编译执行的公开API流程见
[真实JAR消费者](../examples/consumer/src/test/java/example/DurableRuntimeConsumerTest.java)。
不要在取得结算回执后开始新的SDK请求；该通道不是执行授权。

| 生命周期 | 数据权威与行为 |
|---|---|
| 原attempt已结束，run仍活动 | 由原JobActor串行处理，核对run/epoch及既有键CAS；不要求旧动态作用域仍存在 |
| 取消/结束提交尚未确认 | 有界保留待移交结算，不因一个候选终态提前返回成功 |
| 已确认持久终态且本机owner结束 | 清空owner发送引用，自动转交同epoch的terminalTaskState及原存储执行面 |
| 已结束内存run | 清空owner发送引用，只保留有界状态数据；纯元数据CAS在调用线程执行，不创建线程 |
| suspend或持久失败 | 未完成请求明确失败并封闭入口，不自动转移到新的epoch |

仍活动时产生`merak.state/STATE_SETTLED`元数据事件，同checkpoint/outbox确认后回执；
只记录键和修订。旧attempt的成功/失败、节点状态、输入、等待和控制结果不被改变。
已持久终态后的审计与旧handle语义沿用[终态对账合同](TERMINAL-TASK-STATE.md)。
内存终态不生成耐久outbox；后续`handle.taskStateSnapshots()`可读最新记账，已经返回的
不可变快照不变。内存纯元数据回执无须依赖已经关闭的引擎线程，因此保留的结算通道
可在engine.close后记录迟到事实。持久通道在引擎关闭后明确UNAVAILABLE，不自行启动
存储线程或新引擎；已进入写入的未知结果继续按UNKNOWN_COMMIT处理。

每run未关闭的结算通道数与未确认状态请求数分别受eventHistoryCapacity限制，数据
沿用原字节/键数量限制。close释放通道登记、拒绝新请求并清空引用；不能嵌套创建更多
通道，不能新增状态键。close不证明已经入队/提交的业务状态被回滚，也不代表SDK停止。
暂停恢复只保存业务数据及修订，不序列化结算能力；旧通道绝不自动升级到新owner。

AgentSessionAccess对受限通道的每个候选禁止新增模型/工具预留和start；仍可对既有操作
记录未知、停止、实际用量或封闭。终态移交时先封闭原AgentBudget；若移交发生在记账
CAS回执期间，则基于新确认帧重算封闭，重复的已报告用量不重复收费。

`AgentSdkSettlementTest`通过原节点流水线先提交预留/发起意图，再在原worker调用真实
ModelClient SPI；取消后SDK future完成，经受限通道自动保存普通/超报费用，run仍为
CANCELLED，内存和持久各覆盖两种计量。它验证的是SDK流水线适配，**公开AgentJobs的
当时唯一AgentController尚未全面迁移**；后续实际Controller迁移见上文。该历史适配不能
冒领完整Agent审批或跨进程效果恢复。

`settlement-channel-recovery`131项专项通过；另含100轮移交/close竞争、两个阶段的候选
封闭切换及暂停恢复修订不变。`settlement-channel-full`在JDK17/21各1277库测试、44默认
真实JAR消费者和44真实host-versions消费者通过，零失败/错误/跳过；496候选及全部
归档摘要一致。JDK21行8001/8375、分支6128/7749。原37个运行时强杀及10个存储强杀
保持，本批未增加Agent真实效果强杀场景。报告SHA-256：
`372522e0f340e988654853f17dc4445873b244a6196ed8596a6cdd839a39c4a8`。

## 持久终态前的纯数据封账

确切版本任务工厂可实现`FinalizingTaskFactory`。原owner准备持久终态时，把只读
`TaskCheckpointView`及实际终态交给原有界存储执行面，工厂的`finalizeCheckpoint`返回
`Map<String, Values>`候选更新。它不能创建任务、调用SDK或产生外部副作用；代码语义
由确切任务版本、配置及handlerVersion固定，回调本身不进入checkpoint。

更新只能涉及已存在的业务键，每个键只能由一个工厂负责；不能新增、删除、重复声明
或绕过数据/字节上限。工厂看到的输入是同一确认边界的只读快照，不按工厂顺序串联
业务修改；重复使用同一个绑定只调用一次，多个绑定声明同一键明确拒绝。无变化的
数据不增加键修订。普通内存submit不具有持久checkpoint，不调用此合同。

计算完成后原owner核对全部预期状态修订，再接纳候选数据及STATE_RECONCILED审计。
新的业务状态、运行终态、原执行结果和outbox通过原StoreCommit同事务写入；handle
的完成、状态、用量及事件仍在提交确认后发布。序号同时更新日志、身份及outbox。
异常、非法返回或容量失败明确使持久完成stage失败，不发布伪造终态成功；超时及
提交结果未知继续遵守原UNAVAILABLE/UNKNOWN_COMMIT边界。

suspend不是业务终态，不调用封账。恢复后一直等待、没有任务重新获得诊断对象时，
取消、deadline、关闭和停机期间已过期同样走原终态封账，不依赖临时诊断回调。
Agent初始化工厂的确切版本现为4：关闭尚未发起的预留，保留已发起且未确认的费用，
不开始新操作。它不等于远端请求已经停止；迟到事实仍按原终态受限对账合同处理。

`AgentEvent.latestUsage`优先展示可用的最新诊断；没有诊断，或诊断尚未封闭而已提交状态
已封闭时，读取handle确认状态中的业务用量。因此恢复等待的终态可直接查询封账数据，
不为此创建任务、诊断对象或另一套账本。升级初始化版本须重新发布对应图/handler合同，
不能用新工厂冒充历史确切图版本。

`terminal-finalization-integration`在JDK21通过188项相关回归，包含12个实际SDK/审批/
封账强杀、11个实际Agent恢复流程、6项通用纯收尾合同、任务状态/结算/预检及原持久入口。
`terminal-finalization-jar-jdk17`用当前二进制/sources/Javadoc制品通过8项独立JAR消费者。
这些限定批次不替代完整双JDK最终回归或剩余持久矩阵。

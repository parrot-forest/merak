# 持久运行时真实强杀回归

## 当前候选新增H2 LOB反例（2026-12-08）

统一运行时当前候选的Java17完整回归中，AgentGraphCrashTest第4个参数用例在读取独立
模拟供应商数据库后的Connection.close触发GeneralError，底层为H2 2.4.240的
LobStorageMap.doRemoveLob断言；该类46项中1错误。Java21的同类46项通过。
原始XML、失败数据库和trace已单独保存。完整回归仍在执行，本段不授予完整候选资格。

复制同一失败数据库，只加载H2自带JDBC Shell即可读到MODEL/epoch=1和297字符响应，
随后关闭连接复现同一断言，不需要Merak类。当前公开H2 2.5.252读取另一份相同副本也
失败；两版本各40轮新建纯JDBC强杀未再次触发，尚未定位产生LOB引用不一致的精确交错。
这证明失败可脱离框架复现，没有证明更换驱动能够修复新产生的数据库。

未修改供应商表的CLOB类型、关闭断言、降低强杀时点或删减场景；项目测试依赖继续保持
2.4.240，生产制品仍不携带H2。独立诊断与原件摘要见
[H2 LOB复现报告](evidence/pluggable-runtime-h2-lob-review/report.json)。后续成功批次不覆盖此失败。

## 结构演进派发准入强杀（2026-12-02）

`merak.internal.DurableDispatchCrashTest`新增四个真实子JVM窗口。先用公开引擎
保存尚未确认的RECONCILE写attempt，再由第二个owner恢复，父进程在以下边界
确认原子门闩并强杀；第三个owner从真实落盘状态恢复，不手工构造checkpoint。

| 窗口 | 强杀后的本地证据 | 再次恢复的判据 |
|---|---|---|
| 派发提交前 | 保留原帧，工厂及SDK零新增 | 原身份接管，先查询再写 |
| 已提交、回执返回前 | 新epoch的ISSUED及附加额度同时落盘 | 未调用的执行来源仍保留 |
| 工厂进入后、下一提交前 | 落盘仍为ISSUED，真实工厂调用已发生 | 不将ISSUED解释为“从未执行” |
| 外部效果提交后、下一提交前 | 落盘仍为ISSUED，独立供应商库效果为1 | 只查询已完成结果，不再次调用写SDK |

供应商替身以runId和attempt UUID定位操作，事务化保存owner围栏、完成结果与
FACTORY/QUERY/SDK/EFFECT计数。每个场景核对本地revision、outbox序号、原总期限、
逻辑尝试数1、原执行epoch档案与附加记录数。恢复后原epoch1/2迟到写和旧查询
被拒绝，实际效果始终1。供应商库与运行库独立，不依赖本地提交推断远端效果。

首次夹具误用Vavr Option的方法造成编译失败，原0测试报告保留；修正后四个
窗口全部通过，批次`evolution-dispatch-crash-entry-v2`。本节不验收完整结构事务、
原本地栈未退停止协议、其余新增强杀窗口或最终长稳，仍按T13-18至24推进。

## 原运行时强杀

`DurableRuntimeCrashTest` 启动真实子 JVM，使用公开 `MerakEngine` 和文件 JDBC 存储。
测试在选定操作的 JDBC `Connection.commit` 前或返回后阻塞，父进程确认边界后调用
`destroyForcibly` 并等待子进程退出。随后重新打开同一数据库，重建相同版本图，再通过
公开 `resume` 恢复。测试不会在强杀前正常关闭引擎，不使用另一套执行器模拟状态转换。

## 场景与判据

| 边界 | 提交前强杀 | 提交后强杀 |
|---|---|---|
| 首次状态/outbox | 没有运行记录、没有任务调用 | revision 0 状态与事件同时存在，原 run 可接管 |
| 根节点 QUEUED/派发 | 保留上次 READY | 在途纯读按原重试策略恢复，不在确认前派发 |
| 根节点完成 | 未提交纯读可按剩余尝试重做 | 已完成贡献及节点不重跑 |
| WAITING | 未提交请求可按原策略重建 | 已提交 waitId 和任务不重复创建 |
| 输入事件消费 | 未消费 eventId，恢复后可发送 | 去重、等待消费和快照/outbox 同时存在 |
| 成功终态 | 按在途策略处理未提交后继 | 存储成功不可接管重跑 |
| suspend | 持久记录没有暂停标记 | 标记、完整树和状态同时存在，原身份可恢复 |
| claim | epoch 不变 | epoch/revision 各增加一次，后续恢复继续增加 |
| cancel | 未确认取消仍可恢复执行 | CANCELLED 不伪装为暂停或可重跑 |
| 总 deadline | 停机消耗原预算，恢复即超时 | TIMED_OUT 保持且无后继调用 |
| 未确认写完成 | 外部合成效果已产生，恢复明确不重放 | 已提交完成不重做，后继正常执行 |
| FanOut 等待 | 原窗口、子项及剩余尝试恢复 | 已提交等待任务不重跑、输出仍按原序 |
| Loop 等待 | carry、轮次和剩余尝试恢复 | 不重置循环累计额度，不重复完成轮次 |
| FanOut 中嵌套 Loop 等待 | 完整动态树恢复 | 活动子图身份和等待保持 |

共 28 个不同边界场景，另重复运行嵌套恢复 5 次，总计 33 个测试实例。
每个场景还核对当前快照的日志序号与持久 outbox 最后序号相等，输入事件消费符合事务
结果，最终状态正确；文件调用计数区分已经提交的完成与允许重试的在途读。未知写的
合成外部效果写入独立文件，数据库没有完成记账时不得再次调用写任务。

这证明当前未知写的保守失败行为，没有证明稳定幂等键或效果对账已经完成。Agent
会话/预算/审批、工具intent/效果，以及异步/重试/内部聚合和完整时钟故障等剩余边界的
强杀矩阵继续按原计划实施；不能把当前28种边界外推为所有持久转换都已覆盖。

## 首次事务修复

初次实现先创建快照，再提交 outbox。`durable-runtime-crash-probe-v2` 的 14 个强杀
场景中，首次 create 后强杀明确留下状态而没有对应 outbox，不能作为事务接纳。

现在 `StoreCommit.initial(run, outbox, receivedIds)` 表示 expectedRevision=-1，要求
新运行 revision=0、epoch=1。JdbcRunStore 在同一事务插入运行、outbox、去重依据和
计量；已有 run 返回 CONFLICT，字节/容量/SQL 失败回滚新记录。普通 commit 仍恰加一次
修订。首次已经过期也可一次写入 TIMED_OUT 和终态事件，无中间可恢复假状态。
正常 create(initial) 保留原 API，作为无事件初始化的便捷入口。

## 准备与关闭修复

`durable-preparing-close-probe-v2` 的 24 项中有 2 项失败：close 时仍在等待 load/claim
的准备回执没有及时结束。现在每轮准备登记有独立身份，close/ActorSystem 终止/准备
超时都先封闭登记，释放作业标记并结束回执；后到读取不能 claim。已进入 claim 后无法
确认结果则返回 UNKNOWN_COMMIT，宿主重新 load，而不是断言旧 epoch 没变。

同 run 下一轮恢复的准备和活动记录，只能由拥有该轮身份的回调清理；上一轮超时后的
迟到回调不能移除新登记。单存储线程受控队列验证旧回调先返回、新一轮随后 claim，
其准入始终占用并能正确完成。提交前后 claim 抛错的真实数据库结果分别保留并可核查。

## H2 驱动反例

扩大到嵌套恢复后，H2 2.3.232 在频繁连接关闭的自动压缩中触发断言，已成功提交的
revision 14/epoch 2 随后变为 revision 4/epoch 1。`durable-runtime-crash-retained`
保留 33 项中的 1 失败、6 错误，5 次重复嵌套恢复均复现。数据库和 driver trace 已
单独本地归档（原反例编号`h2-232-restart-corruption`），与上游4123/4247/4249相符；当前候选的实际强杀结果见[最终资格](RUNTIME-FINAL-ACCEPTANCE.md)。

当前主库和 JAR 消费者的测试驱动改为公开 H2 2.4.240。生产 Merak 没有引入 H2 依赖，
DataSource 仍由宿主提供；JdbcRunStore 在任何 schema 语句之前拒绝已证实不安全的
2.3.232，错误为 UNSUPPORTED_DATABASE_VERSION。没有禁用压缩、修改连接生命周期、
放宽强杀时点或降低断言。独立选型探针仍保留当时的 2.3.232，旧证据不改写。

`durable-runtime-crash-h2-240` 共 130 项全部通过，包括 33 个实际运行时强杀、10 个
既有存储事务强杀、28个公开持久集成以及存储/生命周期回归。

`durable-runtime-crash-full`完成JDK17/21完整复验，各1151项库测试、41项默认消费者
和41项真实host-versions消费者，零失败/错误/跳过。478个候选文件及全部归档摘要一致；
JDK21行覆盖7500/7863、分支5590/7047。报告SHA-256为
`78db6c27ba4acc84983347113f012056a99c05a23ac7e46de3bbab40d66aea7e`。
该批不自动关闭Agent/完整效果与剩余强杀矩阵、schema回收及P9门槛。

## 其它保留的失败

- `durable-preparing-close-probe` 使用了采集器不支持的方法选择器；Maven 原始日志有
  2 项真实失败，XML 没有被采集，故报告明确失败。正确类选择的 probe-v2 固定同一反例。
- `durable-preparing-close-fixed` 请求了不存在的测试类；实际 28 项通过仍不算有效批次。
  fixed-v2 使用真实测试类后 33 项通过。
- `durable-runtime-crash-probe` 为夹具枚举名称编译错误，未运行测试，修正后另建 probe-v2。
- `durable-runtime-atomic-initial` 的 102 项中 1 项夹具错误：父进程看到了尚未写完的边界
  文件。改为写临时文件并原子移动后，atomic-initial-v2 的 109 项通过。
- `durable-runtime-crash-expanded` 的 124 项中 1 项嵌套恢复冲突；diagnostics 的 33 项有
  6 错误，retained 进一步保存实际文件和压缩日志，最终以 H2 2.4.240 新批次复验。

所有原始失败仍存在，不用修改报告摘要或缩小场景来代替修复。

## 后续任务状态边界

`task-state-full`新增原owner任务状态CAS提交前后两个实际强杀场景。恢复先核对原
状态区是否已提交，再按原纯读重试合同执行未完成节点；两种结果均只创建一份预留、
保留revision1，不重复记账。状态及STATE_CHANGED元数据outbox在同一事务。
当前矩阵为30种边界及5次嵌套重复，共35个实例；Agent真正的预算预留、审批消费和
外部效果仍需对应接线后补充强杀，不能用合成状态预留替代实际Agent用户流程。

## 终态业务对账强杀

`TerminalStateCrashTest`新增2个独立的实际引擎/JDBC子JVM强杀实例，针对显式
`terminalTaskState`对账的commit前/后。父进程先用公开引擎完成原run，然后在子进程
重开引擎、不发布已结束图，由新入口修改已有业务状态；只有reconcile事务进入
Connection.commit边界才写原子门闩文件，随后父进程强杀。

重新打开同库后，提交前原状态键和outbox不变；提交后键修订与审计outbox同时增加，
原结果、终态与epoch均不变，resume仍拒绝。原35个运行时实例继续保留，因此当前是
37个实际运行时强杀实例（其中2个为终态对账），另有10个原存储事务强杀。
这些还不是公开AgentJobs真实SDK/审批/效果intent的完整强杀矩阵。

## Agent模型与工具的真实SDK强杀

`DurableAgentCrashTest`在独立子JVM执行实际AgentJobs，供应商替身使用独立H2文件数据库
原子保存operationKey、epoch、效果及调用计数。SDK提交后、本地完成尚未返回时写原子门闩，
父进程destroyForcibly，重新创建引擎/注册表并通过公开resume恢复原run。

模型和工具分别覆盖COMPLETED、NOT_STARTED、UNKNOWN六个场景。COMPLETED只查询且结算
实际用量；NOT_STARTED原子围栏旧epoch、按原策略新增attempt而共用原预留；UNKNOWN明确失败
并保留未知费用。供应商计数断言效果恰为一次、调用次数与事实一致、已提交模型不重跑。
这验证确定性替身的协议，不代表未经验证的真实供应商拥有远端幂等或围栏。

`agent-sdk-crash-fixed-v2`在JDK21完成133项相关回归，含上述6个真实强杀、7个两引擎恢复、
28个公开持久入口及预算/业务预检/会话/分支重试/诊断回归，零失败/错误/跳过。
该限定批次不替代双JDK最终全量或完整P8矩阵。

首轮强杀全部暴露预算摘要不稳定：Map.of跨JVM随机遍历导致合同不匹配。diagnostics批次
确认原owner快照能还原、失败来自会话预算合同；修复为AgentData的排序摘要。fixed首轮
90项中1项过早断言异步封账，修正为等确认后再读持久账本，失败报告均保留。

后续`agent-approval-crash-initial`复验上述6个场景并增加4个实际Agent审批强杀：等待建立
事务前/后、批准事件消费事务前/后，共10项全部通过。消费前恢复原等待并要求新owner
确认，消费后使用原已批准动作；供应商效果与调用各一次、模型共两轮，eventId消费
与事务结果一致。该批只新增测试，生产实现与133项相关回归候选一致。

`agent-reconciliation-jar-consumer`完成当前二进制、源码、Javadoc制品构建，运行7项真实
JAR消费者：新增三态模型恢复及既有持久入口/任务状态/终态对账。只在JDK21限定验证，
没有运行库全量；宿主版本兼容与最终双JDK完整集成仍保留。

## 恢复等待后的封账事务强杀

`terminal-finalization-integration`包含新两个子JVM边界：先用实际AgentJobs进入审批等待并
暂停，子进程恢复后不执行任何新任务，取消运行，在真实终态StoreCommit前/后强杀。
前者仍为未封账的可恢复等待，下一owner恢复并取消后封账；后者已是CANCELLED且预算
已封闭，封账与终态不出现中间持久状态。两个边界均核对日志/outbox最后序号相等，
模型只调用一轮、工具零调用。连同前述10个SDK/审批场景，本类当前12项全部通过。

同批188项相关回归另含恢复等待后取消、总deadline、engine.close和停机过期，均在终态
回执后直接读取已提交封账；关闭时终态对账通道已经封闭也不丢失必需收尾。纯收尾在
原终态提交前执行，不能拿异步诊断最终可见来替代这一事务保证。

`agent-recovered-wait-close-initial`真实复现3种未封账，后续67项复验通过；通用合同首轮
5个反例错误地用await期待普通业务失败结果，并误选不存在测试类，原报告保留。
正确合同是持久完成stage异常且原数据库不发布成功；v2的73项及最终188项按此验证。

## 坏模型响应结算后的强杀

`AgentInvalidResponseCrashTest`在独立子JVM运行实际AgentJobs，模型返回带已知用量、但
违反最终输出schema的Finish。在原JDBC事务已提交failureType及计量、节点完成尚未确认
时写原子门闩并强杀；父进程重建图/引擎后通过公开resume接管。

恢复通过业务预检，使用已有失败记录得到INVALID_PROVIDER_RESPONSE；模型实际调用计数
仍为1，已知5 token及1费用只结算一次，未知预留为0，最终FAILED且预算封闭。不以提前
终止测试或回避恢复预检来掩盖坏响应；源码格式错误的首轮0测试报告保留。

`agent-invalid-response-crash-v2`为上述新强杀及27项查询故障/接管/生命周期流程，共28项
全部通过。此前`agent-query-response-contracts-v2`270项Agent相关回归保留原12个强杀。
生产实现一致，但两批证据覆盖范围各自裁定，测试数不相加为完整度。

查询失败首轮16项有6失败：4个实现问题暴露额外attempt及未知写效果继续模型；另2个是
测试在非worker调用供应商发起方法，误触线程断言。修复并独立测试epoch围栏后134项通过。
坏模型响应首轮21项中1失败，确认坏动作仍被保存；共用静态响应合同后270项相关回归通过。
查询在途取消/超时/关闭以及迟到事实由38项限定回归覆盖，JDK17当前JAR9消费者另通过。

最终`agent-query-concurrent-owners-v2`在当前生产实现上通过30项：29个模型/工具查询
故障、生命周期和接管流程，加1个坏模型响应强杀。新增两个同时存活owner场景让旧查询
在新owner完成后返回，旧提交必须明确CONFLICT且存储记录完全不变。首轮接管在旧owner
最后元数据提交时发生合法CAS冲突，原30项中1错误保留；复验显式等待查询进入ASYNC_WAIT，
并只对尚未改变epoch的准备阶段冲突作有界重试，不吞掉已接管或未知提交的失败。

## 异步、退避与待发布聚合

`DurableAsyncRecoveryCrashTest`新增28个真实子JVM场景，每项在选中checkpoint的JDBC
commit前/后强杀，再用公开resume恢复；不手工构造持久运行树。

| 选中边界 | 独立判据 |
|---|---|
| 只读异步在途 | 新attempt按原重试声明执行，原已完成祖先只调用一次 |
| 写异步在途 | 即使声明IDEMPOTENT也不盲目重发，明确UncertainAsyncOperationException |
| 只读/写异步完成 | 提交后复用已保存结果；提交前只读可重试、未知写失败 |
| 只读已无剩余尝试 | 不因重启获得免费attempt，任务只调用一次 |
| RETRY_WAIT | 失败记录、退避时钟及累计attempt保留，下一调用为attempt2 |
| 第二次QUEUED/派发 | 提交后该attempt尚无完成证明，恢复消耗attempt3；不会把次数重置为1 |
| FanOut待发布聚合 | 非空、空批、FAIL_FAST失败、COLLECT_ALL逐项失败分别校验 |
| Loop待发布聚合 | 前两轮不重算，第三轮未提交时才允许按原策略重做；carry/历史与丢弃数保持 |
| 异步执行期限停机耗尽 | 读取已保存的确切执行deadline，等实际到期后恢复，返回EXECUTION且无新调用 |
| 退避期间重试总预算停机耗尽 | 不重置预算、不创建新attempt；已提交退避返回RETRY_BUDGET |

内部聚合先保存CHILD_WAIT及`pending`，控制对象与活动子scope已经移除；该事务提交后
强杀不能重算父任务或已完成孩子。提交前最后一个尚未确认的纯孩子可消耗剩余尝试重做。
失败聚合保留真实失败事实，不能为了得到终态成功而丢弃失败子项。每项核对恢复epoch、
原绝对deadline、调用/attempt次数、祖先贡献、最终快照与outbox序号，以及本地资源回收。

原进程中已结束、但失败结果尚未提交的attempt，可能保留其完成时钟；停机耗尽预算后
恢复可以保留中断失败原因，但仍不得再调用或增加attempt。测试分别检查执行期限与
重试预算，不把排队期限误称为执行期限。

`durable-async-outbox-crash-v3`在JDK21通过32个新增强杀（本节28项和下一节4项）。
首轮24项有2个夹具失败：主节点完成时同事务已将后继置QUEUED，夹具却未声明后继的
安全重试；明确策略后原24项通过。v2共97项有3个新增期限断言失败：两个误把queueTimeout
设为attemptTimeout，一个对已结束attempt强求统一超时原因。修正为正确期限和“不新增
调用/尝试”的合同后另建v3，原始失败报告保留。此批没有修改生产运行时。

## outbox接收与ACK之间的崩溃

`DurableOutboxCrashTest`先用原引擎生成真实等待/暂停状态及outbox，再由独立子JVM
转发事件到另一个真实文件数据库。分别在接收方事务与源ACK事务的提交前/后强杀，共4项。
接收成功而ACK未提交时，恢复确实收到同一eventId的重复交付；接收方以自己的唯一键和
事务去重，最终每个原事件只产生一份接收记录。

新owner接管后旧epoch的ACK/prune均拒绝，新owner可继续逐页交付、ACK和清理。
随后再用公开引擎恢复原等待，接受事件并成功结束，原等待任务调用仍为1次。
该测试证明的是“Merak至少一次outbox + 宿主接收方事务幂等”的组合，不是跨两个
数据库的分布式事务，也不代表任意没有幂等能力的外部系统能获得exactly-once。

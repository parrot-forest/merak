# 运行时快照组件与恢复边界

当前实现为原协调器及其动态控制状态提供内部纯数据快照，并已接到原 JobActor 的内部
导出和恢复入口。普通运行仍通过唯一
`MerakEngine`、`JobHandle`、`JobActor` 和 `ExecutionCoordinator` 执行。
公开 `submitDurable`、`suspend`、`resume` 已将这些组件接入原 owner 自动提交栅栏，
使用方法与已确认视图见[公开持久入口](DURABLE-RUNTIME.md)。普通 submit 仍执行内存任务。
Agent 事务状态、效果对账及完整运行时强杀矩阵继续进行，T09 尚未全部退出。

## 原 owner 的运行树接线

`ExecutionActors.Checkpoint` 是内部协议，经过原 Guardian 转给正在运行的 JobActor。
owner 在一条消息边界捕获作用域链接、协调器镜像、活动控制器、已冻结 activation、
尝试/重试/等待/续跑时钟、资源、完整只读节点历史、等待表和事件日志。
捕获后由原有界编译执行器进行封闭数据编码，控制线程不运行 JDBC 或宿主对象序列化。
协调器及 FanOut/Loop 合同摘要也延后到导出编码时计算；普通图提交不为未来可能的快照
预先计算摘要。临时捕获器只在本机传递，最终持久数据中没有 Supplier 或业务工厂。
导出请求有数量限制；运行先结束或 owner 停止时，尚未完成的内部导出回执明确取消。
编译执行面被占用时，原 owner 仍能消费外部事件和发布普通内存运行的终态。

FanOut/Loop 聚合完成后使用显式的 `DeferredCompletion` 队列，队列中的完成内容也进入
快照，避免控制器已经退出而父节点尚处于 CHILD_WAIT 时丢失这次内部转换。
这里只保存 owner 已登记的内部聚合消息；尚未被 owner 接纳的业务回调仍属于在途操作，
不是已经提交的业务结果。内部聚合消息进入自动 checkpoint；实际进程强杀验收仍待补齐。

内部 `restoreSubmission` 在 Actor 外完成格式、图引用/名称/参数/超时、作用域、逻辑身份、
控制器窗口、activation 冻结输入、时钟、等待表和额度校验，生成原 Guardian 可接收的
Submit。恢复仍使用同一个 JobActor、ExecutionCoordinator、FanOutState 和 LoopState；
没有另外的恢复调度器。恢复资源失败会释放本次已预留额度，预检过程不调用任务工厂。
从历史 FanOut/Loop 声明重新推导已准入的全部直接节点及循环累计轮次，包含尚未开放的
FanOut 子项，不能通过缩小账本重新获得预算。历史已完成节点和动态控制快照保留。

原 owner 安装恢复状态后，重新检查总期限、attempt、等待、续跑及重试预算，再安排原
定时器和 ready 队列。完成节点和已发出等待请求的任务不重新执行。在途读操作只有明确
REPLAY_SAFE 且原重试策略允许时才进入下一次 attempt；次数和总预算继续累计。
当前未知的在途写操作明确失败为 `UncertainAsyncOperationException`，不会因为宿主声明
IDEMPOTENT 就推断幂等键及效果 intent 已经实现。后续仍须补齐写工具的稳定 intent、
幂等与对账流程，不能把当前保守失败当作最终效果合同完成。

`CheckpointFailure` 只重建内部诊断包装，保存原异常类型、节点终态、超时标志和已裁定的
重试类别；不反射实例化原 Throwable。历史失败输入仍保留原 failureType，异常正文不落盘。

## 已实现的数据

| 组件 | 保存内容 | 恢复行为 |
|---|---|---|
| ExecutionCoordinator | 图定义摘要、参数、节点及最新 attempt、已完成输出/结果、边终态、ANY_SUCCESS 胜者和冻结输入、ready 顺序、协议修订/序号/累计接受与拒绝数 | 导入原协调器，保留逻辑身份；完成节点保留旧身份，活动 attempt 只更新 owner epoch |
| FanOutState | 封闭批次、原输入顺序、业务 key、子项 token/路径/参数、已完成输出、活动窗口、失败类型及精确输出计量 | 沿用原批次，不重新准入全部节点，不重新生成 token，不开放已经结束的子项 |
| LoopState | carry、output、当前轮次与 token/路径/参数、有界历史/丢弃数、阶段及累计准入 | 沿用当前轮次，不重复准入；历史字节及资源账本必须一致 |
| RunResources | 累计准入节点、已消费 attempt 记录、活动等待额度、按父节点累计的循环准入 | 恢复时重新校验本机额度；失败回滚先前预留，物理 Actor lease 不保存 |
| EventJournal | 序号、有限历史、历史/投递丢弃及观察者失败计数、终态、确切图引用、显式任务元数据 | 恢复本身不发布事件、不重新注册观察者；显式订阅后先读原历史，新事件继续递增 |
| NodeSnapshotIndex 等待表 | waitId、原 attempt、key/metadata/schema、绝对过期时间、等待终态与已消费 eventId | 只给活动等待更换 epoch；历史接纳身份保持不变，与已恢复的节点状态逐条核对 |
| DeadlineBudget | 绝对截止时间、保存时墙钟、剩余纳秒、有限/无限标记 | 扣除停机时间，并以原剩余额度和绝对期限中较小者恢复 |
| AttemptDeadline | 排队/执行/已结束阶段、累计耗时、阶段期限、明确超时原因、原策略 | 不重置排队/执行预算；完成时钟保持冻结，重试总预算由同一恢复账本传入 |
| ContinuationDeadline | 续跑门槛 UUID、排队/开始/取消/到期状态及原绝对期限 | 不重置续跑排队预算，已开始或取消的门槛不会恢复成排队 |
| OwnerCheckpoint / IndexCheckpoint | 完整活动运行树、冻结 activation、内部聚合消息、历史节点/控制诊断和各类时钟链接 | 预检后交给原 Guardian/JobActor，已结束子作用域只恢复只读历史，不重新调度 |

`CoordinatorCheckpoint`、`CheckpointValues` 和 `JournalCheckpoint` 只转换封闭的标量、
列表、对象和显式的值文档。`Values` 的命名槽与默认槽分别保存，实际 JDBC 往返保留类型。
快照不包含 Task 实例、Supplier、任意 Throwable、线程、ActorRef、订阅回调或 SDK 客户端。
异常只保留允许的类型名称或明确枚举，不反射恢复类，不重建宿主异常正文。

## 身份与损坏处理

根作用域与活动子作用域仍共享原协议和节点索引。恢复只接受更大的 owner epoch，保留
runId、节点路径/轮次、attempt UUID/次数及创建修订。旧 owner 回调不得推进恢复状态。
完成节点的旧 epoch 是历史身份，不能为了统一数字而改写。

已接受 completion UUID 的进程内集合不跨 epoch 保留，但累计计数保留；跨进程外部事件
去重由原 owner 的 RunStore 事务完成，不能用该计数代替持久幂等依据。

恢复核对图定义摘要、声明的 FanOut/Loop 合同、ready 与节点状态、边来源、汇合胜者、
attempt 身份、子项路径/窗口、历史与累计资源。FanOut 明确记录哪些子项输出已经计入
字节额度，结束时自动取消的子项不伪装成已完成输出；恢复重新计算精确字节数。
等待表与事件历史先完整校验，再写入目标索引/日志；错误不留下半张表或创建订阅。

未知格式、损坏或不一致数据抛出 `InvalidCheckpointException`，只公开 DATA、GRAPH、
IDENTITY、STATE、LIMIT 原因，不携带 checkpoint 正文、解析 cause 或宿主异常消息。
失败不能退化为重新执行任务。当前内部格式未承诺历史版本迁移，正式持久运行接线时
仍需完整 codec/图/handler 预检与迁移合同。

## 时间政策

运行期间使用单调时间裁定预算。持久快照同时保存墙钟绝对期限和保存时剩余额度，恢复
后重新锚定本机单调时钟。停机时间消耗额度，墙钟前跳不会延长期限。

进程持续运行时，NTP墙钟回拨不清空仍有效的单调预算。快照以当时单调剩余量计算
新的墙钟期限，并与先前绝对上限取较早值；同时从上次已保存剩余量扣除单调流逝量，
因此即便先前发生过前跳，随后的回拨也不会恢复已经扣除的额度或推迟已保存上限。
这与恢复阶段无法确认停机期间时钟变化的情况不同。

发现恢复时墙钟早于保存时间，有限预算直接到期，交由原 owner 走超时路径；无限预算
仍是无限，已经到期的有限预算不能因零值约定变为无限。反复导出只允许保持或收紧已有
绝对期限，不能产生一个新的完整预算。公开暂停恢复也已测试运行/等待/attempt 到期，
停机后不重执行等待任务；实际进程强杀与 Agent 预算恢复仍需独立验收。

## 验证与剩余工作

专项报告保存于 `docs/evidence/`，失败批次不会覆盖：

- `coordinator-checkpoint-targeted` 首次编译失败；`coordinator-checkpoint-targeted-v2` 114 项通过。
- `dynamic-checkpoint-targeted` 测试泛型编译失败；`dynamic-checkpoint-targeted-v2` 125 项通过。
- `runtime-checkpoint-metadata-targeted` 夹具过期/节点状态错误，且错误指定不存在的测试类；
  `runtime-checkpoint-metadata-targeted-v2` 修正后 140 项通过。
- `checkpoint-accounting-targeted` FanOut 终态精确输出计量及相关组件 116 项通过。
- `attempt-checkpoint-targeted` 98 项测试本身通过，但请求中包含不存在的测试类，报告正确
  判为失败；`attempt-checkpoint-targeted-v2` 使用真实测试类，106 项全部通过。

测试包含真实 JDBC 往返、15 组随机 DAG 的反复恢复对照、ANY_SUCCESS 冻结输入、分支跳过、
重试/等待/活动子窗口、循环父重试累计额度、资源准入回滚、损坏快照拒绝、事件续号及
受控墙钟和单调时钟。组件测试不调用任务工厂来伪装一次业务恢复。

最终 `checkpoint-components-full` 对同一 464 文件候选完成 JDK 17/21 全回归；每个 JDK
均通过 1067 项库测试、39 项默认真实 JAR 消费者及 39 项 `host-versions` 消费者测试，
零失败、错误或跳过。实际宿主依赖树为 Jackson 2.18.3、SLF4J 2.0.16。JDK21 覆盖行
6773/7113、分支 4872/5989。报告 SHA-256：
`e383fe38d94fed1f70fdf6f53da768660d23f738ce9e49999c9c5cd024ff7655`。
该批验证组件与既有库/消费者回归，没有证明尚未接线的公开持久运行用户流程。

后续专项已验证原 Guardian/JobActor 跨 ActorSystem 的内部恢复，而非单独模拟状态机：

- `owner-checkpoint-initial`：180 项既有与组件回归通过。
- `owner-checkpoint-integration`：92 项通过，含原 owner 的普通等待、FanOut、Loop、嵌套
  子图、重试等待和未知在途操作；快照经生产 JdbcRunStore 往返与 claim 后恢复。
- `owner-checkpoint-validation`：170 项中 1 项失败；损坏等待额度暴露内部异常分类。
  修复后 `owner-checkpoint-validation-v2` 170 项通过，失败原件保留。
- `owner-checkpoint-repeated`：191 项通过，包含同一 JDBC 记录的提交及两次 claim、三个
  原 owner 接续执行，不重跑完成的 FanOut 子项，保留原次序及累计额度。
- `owner-checkpoint-final-targeted`：198 项通过，含 ANY_SUCCESS 冻结输入、运行/等待/
  attempt 期限到期、导出执行面隔离、导出取消、不可编码对象拒绝及相关回归。
- `owner-checkpoint-lazy-targeted`：178 项通过；移除普通已发布图提交中的快照摘要预计算，
  协调器和动态控制合同均在捕获后的独立编码阶段计算，原 owner 恢复和动态图专项通过。

上述 JDBC 创建/提交/接管由测试显式驱动，证明内部 owner 恢复接线，尚未证明引擎自动
保存状态。它们在同一个 JVM 内重建 ActorSystem，没有替代完整运行时的子进程强杀矩阵。

调整摘要计算时机前的 `owner-checkpoint-full` 在同一 468 文件候选上完成 JDK17/21 完整回归；每个 JDK
均为 1086 项库测试、39 项默认真实 JAR 消费者和 39 项 `host-versions` 消费者，零失败、
错误或跳过。包含 15 项 owner 恢复集成测试和 4 项续跑门槛恢复测试。实际宿主依赖为
Jackson 2.18.3、SLF4J 2.0.16；JDK21 行覆盖 7183/7534、分支覆盖 5301/6641。
报告及其全部归档文件、候选文件摘要均已核对。报告 SHA-256：
`bdb9d5e42862bd61b3aa4f692f6fb73a0448d2e3997f081d90e884bb6e6b5237`。

延后摘要后的最终候选使用新批次 `owner-checkpoint-full-v2` 复验，JDK17/21 仍各通过
1086 库测试、39 默认及 39 实际 `host-versions` 消费者，零失败/错误/跳过。468 候选文件
及全部归档摘要一致；JDK21 行 7181/7532、分支 5295/6637。原批次保留，不覆盖历史。
最终报告 SHA-256：`4e1419ea67c038b02bb2101f75352d08e683953de5efb90fe18eb9d187e67209`。

公开API接线后的`durable-runtime-full`已在JDK17/21各通过1108库测试、40默认及40
真实host-versions消费者，零失败/错误/跳过。包括22项公开持久运行测试：自动提交栅栏、
查询/派发/事件确认隔离、FanOut/Loop/嵌套恢复、两引擎接管、持久去重、准备及读写超时、
关闭落盘、坏codec不claim和运行/等待/attempt期限恢复。JDK21行7486/7849、分支5567/7029。
完整报告SHA-256：`29364460b2d5f0ab08f3613fe60c741f5690de93fbd7fb5208ccbf0d2980ec25`。

随后实际子JVM强杀暴露首次create/outbox空隙，已修复为StoreCommit.initial原子创建。
H2 2.3.232关闭压缩断言及已提交状态回退已固定原始数据库/trace；主库和JAR测试驱动
换为公开2.4.240，生产schema前拒绝已知不安全232。130项专项通过，包含33个实际
运行时强杀测试、10个存储强杀、公开API及存储/生命周期，详见
[强杀边界及保留失败](DURABLE-CRASH-TESTS.md)。

下一步接入Agent会话/预算/审批及效果intent，补异步/重试/内部聚合及新增Agent/效果等
剩余强杀边界，完成完整版本/损坏/容量/关闭竞争、schema迁移回收及最终交付验收。

原owner新增可选`taskStates`数据区，显式保存每个run共享键的CAS修订和冻结数据。
成功回执及查询经过原存储确认，恢复校验先于claim；旧checkpoint没有该区时为空，
不改变原字段及调度身份。状态事务前后真实强杀已加入既有矩阵。AgentBudget组件的
显式预留/计量快照也已完成JDBC往返专项，但AgentController会话/预算/审批/效果尚未
接到该数据区，不能把通用状态合同或预算组件当作可运行Agent的耐久验收，见
[任务事务状态](TASK-STATE.md)。

会话候选继续使用同一AgentBudget及原TaskStateAccess，显式关联稳定操作key/请求摘要、
预留ID、确切工具调用/有序批次、阶段、响应和实际用量。原owner/JDBC测试验证重复预留
复用、结果提交后节点重试无重复合成调用、八子项并发结算、暂停恢复及失败取消门禁。
`agent-session-full`在JDK17/21各通过1222库+42默认+42实际host-versions消费者，零
失败/错误/跳过，489候选及全部归档摘要一致。报告摘要为
`9d37b21d3658b23ef64d2318a4c2f2067e126caa63705c4d9af920890eae4011`。

原AgentController还未全量使用这份会话，仍持内存budget/batch；会话语义校验还未进入
claim前预检，actual attempt/intent、SDK节点键与批次slot键需统一。模型仍WRITE/NONE，
未知写的恢复尚不派发对账任务。取消/终态后的真实用量不能再走旧TaskStateAccess，且
RunStore终态拒绝commit；必须补明确持久对账合同，不能直接放开终态图状态修改。
后续仍需唯一控制器版本图、审批消费、实际SDK幂等/查询与强杀验收；全部原范围继续。

后续批次新增显式`terminalTaskState`终态记账入口，原状态通道及普通commit继续封闭，
专用StateReconciliation只准一个已存在键与一条审计/outbox增量，原结果/控制树/旧handle
不变。使用原有界存储/完成执行面，读取阶段超时/关闭不能迟到写入，已开始提交明确
UNKNOWN_COMMIT。会话组件先封闭账本再保存迟到实际费用/超报，但实际AgentController
自动SDK路由、非终态run内已停止attempt的计量、实际intent/确切图仍须接入。

`terminal-state-full`在JDK17/21各1261库+43默认+43实际host-versions消费者通过，
494候选及归档摘要一致，报告SHA-256为
`e24305e31dbdbbbe030d36f6421e5ec3eded884775c16c7257ac539819268ea0`。
147项专项包括15类执行/结果/旧审计篡改拒绝、两真实引擎子JVM提交前后强杀和2迟到
会话计量流程。运行时强杀现37实例；本批没有交付AgentJobs的跨进程SDK效果恢复。

## 运行时拓扑快照组件（2026-12-01）

本节说明运行时图演进的组件合同。生成结构的OwnerCheckpoint、操作去重、审批/
预算事务及恢复现已接线；对应公开流程见实施记录。组件往返只证明自身合同，
不单独证明公开入口或完整持久组合已经验收。

协调器格式2追加 `topology` 与 `branchSelections`。owner现在统一调用
`captureCheckpoint(true)`，保存所有活动scope的revision0身份；旧内部静态组件
入口仍能读写格式1，历史未保存的实例UUID不能倒推。恢复过格式2的scope后续
保存继续使用格式2，不能丢回格式1。没有新增运行引擎或跳过持久准入围栏。

`topology` 是版本1的纯数据：

- `revision`：结构修订，与 owner 协议修订及事件序号分开。
- `nextDeclarationIndex`：只增声明序的下一值。
- `active`：有序节点标识、实例 UUID、声明序与 generation。
- `retired`：实例 UUID、声明序及完整旧 NodeSnapshot；未执行节点保留 PENDING/READY，
  撤回任务保留真实 CANCELLED 和旧 attempt，不伪造业务成功。

恢复要求 active 集合/顺序匹配已由宿主确切重建的有效图，generation 匹配节点状态；
所有活动及退役实例 UUID、声明序均唯一，声明序完整覆盖累计实例，单节点代际从0
连续递增，活动实例必须为最新代际。revision0 不允许退役历史；图修订不能超过
同帧的协议修订。退役快照必须属于同一 run/path/iteration，attempt 不能来自未来
owner 或协议修订。所有校验在初始化目标索引前执行，拒绝不会留下半张图。

RuntimeTopology的节点身份及墓碑均为纯数据，查询索引共享不可变身份表，不持有
Node定义、Task工厂或宿主回调。生成正文及binding manifest由owner格式保存和预检；
恢复不能根据墓碑中的任意类名反射工厂。

`branchSelections` 明确保留成功分支节点的已提交出口集合，并与源节点、允许端口和
已保存的边状态交叉校验。格式1没有该字段时，使用已保存的边状态重建等价选择，
保证恢复后再次 PATCH 重算未来输入时，不把未选中的历史分支改成成功输入。
ANY_SUCCESS 的 winner/冻结输入和原 ready 队列沿用既有格式及校验。

活动 attempt 恢复时保留 ID、创建修订和节点代际，仅更换为新 owner epoch，不因
恢复而自动派发。完成/退役事实保留原 owner。旧 owner 与旧 generation 的完成消息
继续被原协调协议拒绝。初始根计划可由 owner 与当前有效图分别传入恢复，保证
`handle.plan()` 和当前拓扑查询含义分开。

捕获时同时冻结图定义引用、节点/边状态与拓扑身份。摘要的实际编码仍在既有独立
执行面进行；捕获后再次改图不会改变较早捕获的定义 hash 或拓扑。所有正文仍受
原有 JSON/存储字节上限约束，不增加无界历史、线程池或数据库表。

本轮已保留删除/连续替换丢失身份的反例，以及恢复后再次改图丢失分支选择的反例；
对应修复验证包含 JSON/JDBC 往返、三代替换、删除后重建、旧实例拒绝、活动 attempt
接管、revision0 根/子 scope、字段/身份/序号篡改与原静态恢复相邻回归。最新候选及
准确通过范围见任务清单关联的原始批次，不与旧候选测试数相加。

宿主可通过原 GraphLimits 允许较长的节点标识。新解码器不另设256字符限制；
活动定义依旧经过原图校验，快照仍受原JSON字符串及总字节限制。已验证300字符
活动节点和退役节点的恢复，不以默认限额拒绝宿主原本允许的图。

## 活动演进控制与Owner格式3

发生演进的Owner使用格式3：scopeHistory之外增加版本化evolution区，冻结原操作
正文/接纳档案和最新查询索引；控制列表使用EVOLUTION类型。旧静态1、未使用演进
能力的2仍保持原字段。带演进资源账本的数据不能删除evolution并降版恢复。

EvolutionControlCheckpoint只保存纯数据阶段：FOLLOWING、COMPILING、AUTHORIZING、
AWAITING_APPROVAL、EXECUTING；附原源图修订、候选manifest/递归成本、授权阶段及
保存时钟、完整原审批绑定。运行时Future/Actor/图对象不编码。每个未结束操作与
一个leader严格对应，跟随者不再预留结构或创建scope；活动路径与接纳档案一一核对。
恢复编译只读原请求，已接纳定义按原档案重建，不重问规划器。

活动根/孩子使用重建的有效图，并保留初始计划；CONTINUE深度不额外增加。审批
只对确切的CHILD_WAIT演进控制放行，普通等待仍必须WAITING_EVENT。保存的原
授权时钟会扣除停机时间；审批waitId、metadata/hash/schema和原到期时间不改变。
消费后的审批绑定随控制保留，有限历史淘汰不等于重新申请授权。

RunResources内部restoreDeferred仅准备本地元数据，admitRestored在Owner全部校验
后获取全局额度；普通组件restore仍直接准入。未准入状态不能再次导出。预检失败
关闭不碰其它run计数，最终准入失败回滚。Owner3跨操作重算提案/字节/结构/段数/
重写/深度/代际，失败提案也保留已花正文成本。hold额外校验尚未纳入此格式，存在
该消耗或撤回控制时仍拒绝导出，不返回一份无法恢复的快照。

130、246、259相关批次分别通过，包含真实JDBC和原ActorSystem重建。当前同候选
JDK17专项308、JDK21全库2228和重建真实JAR83通过，三批源码一致，8批605归档
摘要及632候选文件核验一致。最初四模式
48中4错误和导入编译失败0测试均保留。公开submitDurable仍拒绝演进，需补hold/
撤回恢复、已接纳图的接管授权复查、生成Agent合同预检、原StoreCommit及真实强杀。

## 完成正文、控制声明及实例资源核账

内部CompletionCheckpoint复用同一EvolutionRequestCheckpoint保存演进请求。无演进
时保持原7字段，追加演进时严格核互斥控制、typed值、默认槽及原期限；不保存任务、
工厂、Actor或Future。解码须显式提供保存协议epoch和新owner，旧事实不因claim
跳号得到更宽范围。完整活动EvolutionExecution仍未接入Owner导出。

固定FanOut/Loop控制在准备成功后立即记录ControlOrigin，零孩子和未创建scope
也有声明来源。Scope档案格式2保存kind/source/definition/parentRevision/depth/
depthLimit/templateHash，严格限制控制数并逐项对照Index历史。旧scope档案格式1
仅在全部拓扑revision0时按确切原定义补来源；不从已改图的当前同名节点猜测历史。
所有历史控制token跨类型和retry唯一，退役父按完整路径/轮次/代际核验。

Owner2预检先核全部scope/历史定义，再从档案实际累计实例及退役attempt核账。
FanOut补`expectedChildren × 原模板直接节点数 - 已物化孩子初始节点数`；Loop按
原NodeIdentity/definition累计账本只补一次未物化节点。所有loop历史started之和
须等于该账本轮数；PATCH代际已经进入真实实例数，不能重复加、也不能删除后退款。
这一步在全局资源准入前执行，旧普通Owner1保留原路径，迁移后复核新档案。

当前JDK17相关257、JDK21全库2191和重建真实JAR83全部通过，三批源码一致。
9批报告587归档摘要及当前630候选文件核验一致。包含零孩子JDBC两种档案、损坏拒绝、循环跨retry、不同
物化数量、四模式内存实例核账及原协调器停止/PATCH退役控制父的JDBC重建。
失败、夹具编译错误和误选测试类的0测试报告均保留。活动演进树/审批/hold、完整
演进成本跨操作重算与同StoreCommit仍待；本节不证明生成拓扑已可跨Engine恢复。

## 演进操作及查询索引的快照组件

原 EvolutionOperations 已保留每次冻结 GraphEvolutionRequest 和首调用源 attempt，
操作仍由原 owner 预留/接纳/结束，没有增加独立调度器。新纯数据格式保存逻辑 scope、
完整请求、proposalHash、policyHash、源 attempt、原状态、accepted、可选回执及固定
失败原因。它是后续 OwnerCheckpoint 的组成部分，当前未单独开放生成结构持久准入。

请求格式单独版本化，保留四模式的 GraphDocument/GraphPatch、确切参数数值类型和
默认槽、expectedTopologyRevision、holdId、failurePolicy 及原绝对 admissionDeadline。
不能用 AgentActionCodec 替代：模型动作不允许携带宿主 hold、默认槽等运行时字段。
正文保留在快照中供重编译和归档，不能复制到公开操作页或过程日志。

捕获返回不可变的延迟编码映像。捕获后即使操作继续接纳、失败或完成，较早映像也
仍表示原消息边界。回执保持原冻结结果，失败只保存枚举，不序列化宿主异常类实例、
消息、cause、SDK 或回调。手工创建且缺源身份的内部旧登记不能导出为可恢复档案。

恢复先做整份纯数据校验：版本/字段、run/scope/源 epoch、请求摘要、操作数量、状态
与 accepted 关系、回执身份/mode/hash/失败原因及唯一逻辑键。非终态操作的原 attempt
重新归属新 owner；已完成/失败历史保留原 owner。恢复不调用模型/任务工厂，也不自动
重新展开；同键同 hash 继续命中原操作，同键不同参数/期限/权限摘要仍冲突。

原 EvolutionJournal.Image 也可导出版本化的最新状态索引。恢复保留更新序号和游标，
逐条核对相同消息边界中的操作账本，包括数量、源身份、mode、三个摘要、阶段、
accepted、结果可用性和固定原因。序号有序且有界，缺项/重复/超前/错配拒绝；恢复
不会重发过去阶段或重计事件指标。已接纳操作后续完成时从原序号继续发布更新。

真实 JDBC 组件测试覆盖四模式及提议/已接纳/完成/拒绝/失败/取消回执、两次接管，
保留 Integer/Long/BigDecimal/BigInteger 与默认槽，错误正文不进入查询或异常诊断。
严格字段/摘要/身份/状态/容量破坏矩阵及原内存幂等流程一并验证。

## 真实接纳顺序与绑定预检

原操作账本有接纳档案时导出格式2：每条操作增加可选 `admission`，顶层保存最后
`admissionSequence`。未接纳操作没有档案；已接纳操作即使之后失败或完成也保留。
序号按成功接纳分配，不按提案登记或编译完成时间推算，不因幂等跟随者重复分配。
没有档案的旧组件格式1仍可读取，不能凭空补出确切绑定信息。

档案只保存纯数据：序号、目标scope、PATCH前后修订、确切GraphBindingManifest、
递归定义节点/边/模板深度和当次新增物理实例数。非PATCH目标path绑定首调用者
attempt ID；PATCH绑定原scope和请求修订，按接纳顺序检查同scope修订连续。
全局序号必须唯一且从1连续，接受标记、档案数量及成本须一致。

编译器为PATCH保存新绑定任务及引用图的合同，definitionHash对应当时编译候选；
实际拓扑的实例与声明序仍由CoordinatorCheckpoint保存。新绑定遍历遵循图的声明
顺序，不依赖Set迭代种子。原CompiledPatch七/八参数构造入口保留。匿名代码图
仍可内存PATCH；保留匿名节点时不伪造manifest，导出可恢复档案会明确拒绝。

重编译组件从传入的源图查找源节点的确切policy，再编译已保存正文；核对policyHash、
manifest、定义hash、递归成本及非PATCH输入schema和实例数。合同或成本变化在任何
工厂之前拒绝，不调用模型，不反射宿主类名，异常不附带原正文或私密cause。
调用方仍须按完整scope档案及接纳顺序传入当时源图，不能把最终根图传给所有历史操作。

四模式真实JDBC、两次接管、接纳与提案乱序、已完成/失败档案保留、延迟捕获、
序号/字段/身份/成本破坏及能力/定义变更预检已有组件回归。当前候选JDK17相关297
与重建JAR全部消费者83通过；两批源码一致，没有将之前2093全库沿用为当前全量。

仍必需接入活动演进控制、完整scope档案与父修订，再与预算、拓扑及outbox一起
提交。以上组件测试不能替代Engine实际暂停恢复、强杀和归档验收；原持久演进入口
及不完整OwnerCheckpoint围栏继续保留。

## Scope来源与退出历史

原NodeSnapshotIndex的scope索引现在记录纯数据Origin：路径、迭代、类型、父attempt、
定义名/ordinal、创建时父拓扑修订、深度/深度上限、handler版本和可选演进模式。
记录不持Scope、协调器、Task、Supplier、SDK或控制器。根、固定扇出/循环及生成
scope都在原注册点登记，退出后沿用原索引保留，不另建执行引擎。

ScopeHistoryCheckpoint在同一边界冻结初始/有效GraphPlan、拓扑身份及当前节点和
退役代际。编码只输出初始/有效定义hash、Origin、拓扑和节点事实；计划对象只在
延迟编码的内存映像中使用，正文由原操作账本保存，不把工厂序列化为类名。
捕获后取消或改变活跃状态不会改变较早映像。累计物理实例和attempt包含已结束
scope及退役代际，计数本身还不能替代完整资源账本交叉验算。

Owner格式2保存scopeHistory，适用于声明了演进能力或实际产生过子scope的运行。
普通单scope且未启用演进的Owner仍可用格式1，其活动Coordinator保存revision0
身份。实际用过演进或停止的运行沿原更高版本。恢复先核对scope来源、节点/
拓扑、父代际及完整Index历史，再
准入资源；已结束scope重建只读历史索引，不重新执行父任务或孩子。当前Owner2
负责固定scope历史，已发生结构演进的控制树由后续演进字段及准入合同校验。

旧Owner1若没有演进字段，依旧解释为静态revision0。存在扇出/循环历史的普通
静态图和带演进能力的旧图都从确切固定模板推导已物化scope来源，再保存为新格式；无旧实例UUID时
不会伪称保留了未保存的UUID，升级后的身份可跨下一次恢复稳定。未知来源、非0
修订/代际或非终态的退出scope不能通过推测变成可执行状态。

ScopeDefinitions按操作的真实接纳顺序重编译正文，保留每个scope的定义修订历史。
固定子scope从Origin.parentRevision对应的父图解析；生成scope必须对应已接纳的
原操作/源attempt/mode和深度合同。PATCH重放沿用原拓扑的定义比较，保持保留节点
顺序，替换及新增代际追加；删除后重建不重置generation。最终初始/有效hash、
活动声明顺序、代际、拓扑修订和实际累计实例数均与档案交叉核验。

组件/原Owner测试覆盖已结束固定scope的真实JDBC恢复、旧格式升级后再次恢复、
四模式实际内存来源捕获与纯定义重建、连续替换/删除/重建/绑定修改，以及物理
成本的有效格式篡改拒绝。最新专项148通过；当前全库/JAR结果以独立批次为准。
四模式内存档案重建测试仍断言完整Owner演进导出被拒绝，不能据此宣称新图已
能跨Engine耐久恢复。

固定控制的零物化来源、退役父诊断及实例/attempt核账已按前节接线，并有257相关
回归。完整接线仍须保存活动演进控制、审批/授权/hold与待合并结果，核对跨操作
完整演进成本，再接原StoreCommit和生成图真实强杀，不能把组件预检当耐久运行。

恢复的epoch上界显式使用同帧根Coordinator保存的ownerEpoch，不从待接管epoch
减1推算。连续JDBC claim但未写新快照时，新的owner编号可能跳过多个值，不能
因此允许较晚epoch出现在旧来源、已结束节点或退役事实中。非终态节点的latest
attempt须属于保存的协议owner，完成历史可保留更早owner；接管后再按原规则换主。
两项真实claim跳号反例曾错误通过，原35项批次中2失败保留；修复后JDK17/21各149
相关和同源码真实JAR83通过。此前2144全库属于修复前候选，不沿用为当前完整回归。

## 有效图与业务恢复合同（2026-12-02）

`resume`首先核原GraphReference、冻结参数及结构元数据，随后在原
`ExecutionActors.restoreSubmission`内重建运行树。结构、历史、停止合同及资源
账本全部交叉核验之后、`RunResources.admitRestored()`之前，对活动scope的当前
有效图、递归FanOut/Loop模板及冻结编译候选调用`CheckpointTaskFactory`。
全部纯合同通过才领取全局额度，再进入公开`RunStore.claim`。错误仍脱敏为
`INVALID_CHECKPOINT`，没有SDK、Task工厂或owner变更。

新提交的`restoring=false`业务校验只用于新提交；恢复不再次调用初始根图旧任务的
初始合同。已被PATCH替换或删除的定义仅供历史、效果及停止证明使用，不能以旧
业务校验拒绝当前有效运行。未接纳候选与当前有效图分别核验，候选不伪造已执行
的业务状态。尚未编译的审批请求保持原请求阶段，不当作已有编译候选。

`TaskCheckpointView`仍是整次运行的只读视图：`parameters`保留根参数语义，
`scopeParameters`提供真实活动scope的冻结参数；`ownerEpoch`及活动节点的attempt
属于同一保存owner，不能把新接管epoch混入原事实。准入前纯校验不得创建任务或
产生外部效果，宿主恢复codec及业务状态可在自己的版本化合同内核验。

`scopeParents`补充已验证运行树中的确切父关系，key为子scope路径，值为
`TaskScopeParent(attempt, definition)`。它包含已经结束的scope，使业务预检能核对
生成工具批次的原父尝试、私有组合版本及所属模型轮次；不能只凭路径或节点名
认定其权限。父attempt保原UUID/次数/代际/修订，epoch不超过视图保存owner；
旧Owner迁移若从拟接管控制状态重建父关系，只在视图中回映到原保存epoch。
该Map不可修改，不包含任务、工厂或执行权限。原七参数构造器继续可用，父关系
为空；宿主应按自己的checkpoint版本选择是否要求这项新合同。

Agent会话按真实`agent.loop`父尝试识别轮次、按本轮`scatter`父尝试识别固定工具
scope；生成工具批次另按`scopeParents`核私有组合、确切工具版本、原模型轮次及
`tool.invoke`意图。生成计划入口及生成任务的普通参数，包括同名`messages`字段，由其各自
合同校验，不被误解为Agent窗口。模型/批次/反馈/工具意图仍须属于这些真实身份，
窗口、会话合同、预算及返回值继续严格校验。

新增行为覆盖四模式的有效图/冻结候选、PATCH旧合同、未执行模板codec、公开拒绝
零claim及另一运行额度保持，以及真实Agent四模式两次JDBC接管后消费同一等待，
模型与生成任务不重跑、预算不重扣，损坏会话/预算准入前拒绝。实际原始批次与
最新全库/制品结果见[实施记录](RUNTIME-GRAPH-EVOLUTION-IMPLEMENTATION.md)。
这不退出未确认DISPATCH、原栈停止围栏、完整公开持久结构事务、强杀竞争及退休
验收；这些仍属于T13-18至21及最终资格的必需工作。

## 动态权限与公开恢复准备（2026-12-02）

公开`resume`在上述纯恢复合同之后、`admitRestored`和`RunStore.claim`之前，执行
`GraphEvolutionAuthorization.Stage.BEFORE_RECOVERY`。所有已接纳计划及尚未完成的
活动leader按原操作去重，源policy来自源修订，正文/hash/目标修订与保存事实绑定。
历史PATCH已经完成、没有活动EvolutionExecution也仍检查；不从当前同名节点猜测
旧策略。Agent映射为`AgentGraphAuthorizationRequest.Stage.BEFORE_RECOVERY`。

回调使用原worker及WorkScope，不在owner或存储线程直接执行宿主授权，不新建池。
授权器只判断权限；拟接管epoch不是已claim凭据。原准备总期限和保存的运行/
attempt/授权/未接纳期限持续消耗，不因新owner刷新。worker队列过期不会调用
授权器，迟到允许不能继续准入或claim。新阶段不写checkpoint，伪造保存阶段拒绝。

拒绝、回调异常或授权期限过期返回脱敏`PREFLIGHT`；worker满为`OVERLOADED`。
准备阶段取消/关闭为`UNAVAILABLE`，保持数据库原记录；claim仍在途时保留原
`UNKNOWN_COMMIT`规则。`cancel(runId)`中止准备不等于写入该运行CANCELLED终态。

claim确认后、注册活动运行前再作`BEFORE_APPLY`检查，覆盖claim过程中撤权。
拒绝后释放本次资源，但已确认claim不回滚；数据库保留新epoch/revision，下次
恢复继续原计划。原owner执行前/提交前保护继续有效；没有重复模型、规划器、
已完成任务或已接纳预算。此为公开恢复边界，不代表新提交的完整持久动态图事务
已经开放；混合历史树、普通STOP围栏及最终资格仍由正式计划逐项验收。

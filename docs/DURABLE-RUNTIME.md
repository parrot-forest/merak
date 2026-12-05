# 原运行时的公开持久入口

`MerakEngine` 可借入 `RunStore` 和 `GraphRegistry`，在原 Guardian、JobActor 和
ExecutionCoordinator 中保存、暂停及恢复运行。默认 `submit` 继续执行内存任务；只有
显式调用 `submitDurable` 才进入持久路径。没有第二个执行引擎，也不由存储组件调度图。

## 运行时改图

四种GraphEvolutionMode沿用同一公开持久入口。原compiler校验版本化任务恢复声明
与宿主checkpoint合同，生成正文/manifest、拓扑、操作账本、累计预算和outbox进入
同一StoreCommit；新增工厂及SDK仍等待dispatchAfterCommit。句柄查询只展示确认帧。
普通prepare/release及入口屏障遵守同一确认边界；接管重建token但不刷新TTL。

入口屏障被消费时，接纳操作格式3和待提交候选格式6保存本次编译移除的区域名称，
恢复按确切原定义重编译并核manifest，旧无此上下文的格式保持原编码。不能删掉
该上下文、降版或换成未知区域来复活屏障。活动操作的源逻辑身份保持，执行epoch
随接管更新；已完成操作继续保留历史epoch。

终态提交前，原存储执行面从冻结的接纳档案和scope历史重建确切任务绑定，覆盖
生成图及历史修订的FinalizingTaskFactory。收尾只修改原有业务状态键，不执行Task
或SDK，也不长期持有退役工厂。未确认终态前继续读取前一确认帧。

公开专项覆盖四模式1/3/9节点、两次Engine接管、提交失败/响应丢失、取消/暂停/
总期限竞争、租约、损坏上下文claim前拒绝、生成任务收尾及真实Agent审批/反馈。
这不是完整动态图交付验收：普通STOP原本地栈未退的跨owner合同仍有入口限制，
其余设计强杀、复杂组合、退休、性能/真实60分钟长稳及独立交付继续跟踪。

## 接入与版本合同

宿主提供公开 JDBC 驱动、DataSource、版本化任务注册和确切图版本。当前 SQL 合同以
H2 2.4.240 验证，H2 仅为测试依赖；其它数据库还需通过同一合同。引擎启动在独立存储
线程初始化并校验 schema，存储不可用或初始化超时则启动失败。

```java
var graphs = new GraphRegistry();
var reference = new TaskReference("approval", "1");
var descriptor = new TaskDescriptor(reference, ConfigurationSchema.anyObject(),
        TaskDescriptor.Effect.PURE, TaskDescriptor.Recovery.REPLAY_SAFE);
var tasks = new TaskRegistry().registerVersion(descriptor, config -> context ->
        context.requestEventWait(new WaitRequest("approve", Values.empty(),
                ConfigurationSchema.anyObject(), Duration.ofMinutes(5), 1024)));
var graph = ActorAgentGraph.builder()
        .node("wait", List.of(), tasks.bind(reference, Values.empty())).build();
var published = graphs.publish("approval", "1", "handlers.1", graph, null);

try (var store = new JdbcRunStore(dataSource)) {
    var options = DurabilityOptions.using(store, graphs);
    try (var engine = MerakEngine.createAndStart(
            MerakConfigurator.defaultConf(), new ExtensionRegistry(), options)) {
        var handle = engine.submitDurable(MerakJob.of("approval", published.graph())
                .withTimeout(Duration.ofMinutes(10)))
                .toCompletableFuture().get();
        // 等待条件出现在 handle.waitSnapshots() 后，可由宿主发送对应 WaitEvent。
        engine.suspend(handle.id()).toCompletableFuture().get();
    }
    try (var engine = MerakEngine.createAndStart(
            MerakConfigurator.defaultConf(), new ExtensionRegistry(), options)) {
        var restored = engine.resume(runId).toCompletableFuture().get();
    }
}
```

上例 `dataSource` 和要恢复的 `runId` 来自宿主。实际完整编译、发送事件和结果断言见
[独立 JAR 消费者](../examples/consumer/src/test/java/example/DurableRuntimeConsumerTest.java)。
跨进程恢复前，宿主必须重新提供相同图引用、handler 版本及版本化任务工厂，不能只保留
原进程的 GraphRegistry 对象。注册表保存发布定义，不会自动重建宿主 SDK 客户端。

持久提交预检图的确切引用、定义摘要、递归子图及任务效果/恢复声明、参数 schema 和
可编码性，预检不创建任务。不接收匿名任务、未知效果/恢复合同或 ExtData；任意闭包及
业务对象继续使用普通 `submit`。输出在 worker 上冻结为显式数据，编码失败不能发布成功。
仅声明 IDEMPOTENT 尚不代表稳定幂等键和效果对账已实现，见下文剩余工作。

## 接纳与提交确认

`submitDurable` 返回 `CompletionStage<JobHandle>`。只有初始快照和对应 outbox 事务
确认后才交付 handle；首次事务结果未知则 stage 异常结束，不发出虚假接纳。
新运行使用 `StoreCommit.initial` 在同一事务创建 revision=0、epoch=1 的完整快照、
outbox 和去重依据，消除先 create 后 commit 的中间状态。首次就超时的运行也一次提交
终态和事件。事务前/后真实子 JVM 强杀与容量回滚验证见[强杀回归](DURABLE-CRASH-TESTS.md)。

每个 owner 消息推进候选状态，在提交期间暂停处理普通业务消息，并有界缓冲消息。
取消、暂停和总期限仍可被 owner 接收。确认前不会派发新任务，也不会公开候选节点、
等待条件、事件、事件 ACCEPTED 或完成结果。只读 `CommittedRunView` 负责发布已提交
视图，不拥有调度状态；原 owner 的候选状态不能通过 JobHandle 查询泄露。

同一次事务保存完整 owner checkpoint、消费的输入事件 ID 和 RunEvent outbox。存储
revision 每次事务恰加 1，与协调器的逻辑 revision 分开；后者继续随事件/checkpoint 保存。
输入 eventId 在后续等待以及恢复后仍去重，重复事件不会消费新的等待。

## 暂停、接管与关闭

- `suspend(runId)` 提交 suspended 标记和完整运行树后停止本机执行，stage 成功表示本机
  owner 已停止并释放额度。旧 handle 的 completion 以 `RunSuspendedException` 结束，
  查询保留已提交的非终态快照；暂停不伪装成成功或取消。
- `resume(runId)` 先校验 checkpoint 和图，预留及核对恢复资源，再 CAS claim。坏快照
  不接管原 owner。成功时保留 run、路径、轮次、attempt 和 waitId，活动身份更新 epoch。
  已完成节点和已经发出等待的任务不会重跑；FanOut 窗口、Loop carry/历史及累计额度继续。
- resume 可以接管其它引擎尚未停止的 run；旧 owner 下一次提交受到 revision/epoch 栅栏
  拒绝，不能发布这次候选结果或派发后继。栅栏不能撤销已经发出的外部操作。
- 同一引擎不能重复恢复本机活动/准备中的 run；已持久终态返回 TERMINAL_RUN，不重跑。
- `JobHandle` 绑定接收时的 owner 实例。同一引擎暂停后恢复仍使用原 runId，但旧句柄的
  `cancel()` 返回 false，不能取消新 owner；旧句柄只读数据仍属于旧已提交视图。
  `signal` 继续按该视图检查身份、重复和终态，不会把合法旧事件交给新 owner。
  当前没有引擎级持久终态结果读取接口，宿主仍可通过 RunStore 读取记录。
- 默认 `close` 请求取消活动运行并提交终态；显式暂停须先等待 `suspend` 成功。存储故障
  或关闭预算耗尽时 close 可失败，不能据关闭请求推断数据库中一定已有取消终态。

恢复时缺失图、完整引用/handler/任务/config漂移、坏参数/codec、修订或epoch溢出，均在
claim及工厂创建前返回`INVALID_CHECKPOINT`。外层StoredRun的runId、状态还必须与请求及
内部owner匹配，不能先接管再发现不一致。实际存储load故障仍为`UNAVAILABLE`；该分类
仅围绕本地图/数据重建，不把读取故障伪报成坏数据。反例、修复及真实JAR验证见
`durable-resume-preflight-*`、`durable-resume-envelope-*`和`durable-preflight-jar-jdk17`。

暂停释放本机登记，恢复在claim前重新准入节点、累计attempt和等待量。另一运行占用
等待额度时恢复明确`OVERLOADED`，原记录不变，部分准入回滚；额度释放后可重试resume。
拥有和借入线程池的组合流程见`DurableResourceOwnershipTest`及P2退出审计。

运行、等待、attempt、重试与续跑时钟沿用原快照合同。停机消耗预算，恢复不重新获得
完整 timeout；有限预算恢复时遇无法确认的墙钟回拨保守到期，已过期等待不重执行任务。
持续运行进程中的校时回拨按单调时间扣减，不重置快照剩余量，不增加绝对截止上限。

## 容量、线程和故障

`DurabilityOptions.using` 默认 2 个存储线程、1024 个执行登记容量、256 条 owner 缓冲
消息、128 条单次提交事件和 10 秒操作期限。可显式配置，仍受 `StoreLimits` 的事件、
事务、快照及保留容量约束；超限明确失败，不截断记录或丢弃幂等依据。一次转换产生的
事件必须容纳在同一事务中；调整运行时批次容量时也须匹配存储端限制。

存储 I/O、快照封闭编码都运行在 `merak-storage-*` 有界执行面，不进入 Actor、业务
worker 或观察者线程。准备中的持久运行与内存/活动运行共用 `maxActiveJobs` 准入。
准备读超时或引擎关闭后，迟到读取不得再 claim 或创建本机 owner；每轮准入持有独立
身份，上一轮迟到回调不能移除同run的新准备/活动登记。已进入 claim/commit 的操作
可能在超时后完成，不能把超时等同于数据库回滚。

`DurabilityException` 只公开 runId 和原因，不附带宿主存储异常正文/cause：

| 原因 | 含义 |
|---|---|
| PREFLIGHT | 图、任务或参数不满足持久合同 |
| OVERLOADED | 有界执行、消息或事件容量不足 |
| CONFLICT | revision/owner CAS 失败 |
| UNAVAILABLE | 读取/准备/存储执行不可用 |
| UNKNOWN_COMMIT | 写入已开始但无法确认其最终结果 |
| INVALID_CHECKPOINT | 缺失/漂移的图或handler、坏参数/codec、身份/状态不一致等不兼容恢复数据 |
| MISSING_RUN / TERMINAL_RUN | 记录缺失或已经结束 |
| NON_TERMINAL_RUN | 终态业务状态对账被用于仍活动/暂停的运行 |

存储失败停止本机 owner，公开视图保留最后确认状态，completion/回执异常结束。事务
异常不自动重试；owner保留首次确定的故障原因，之后处理的排队回执使用同一分类，
消息容量溢出不会随后被误报为普通UNAVAILABLE。宿主应重新读取 run、revision、epoch
和 eventId 判断真实持久状态。
引擎关闭只回收自己创建的存储执行器，不关闭借入的 RunStore、DataSource 和注册表。

outbox 的 eventId 由 runId 和原事件 sequence 稳定生成。观察者只是本机通知；引擎不
自动 ACK outbox。宿主可分页读取、投递、按 eventId 去重，再用当前 epoch 确认及有界
清理。ACK 不能与任意外部接收方构成共同事务，不承诺外部效果 exactly-once。

## 终态业务状态对账

`terminalTaskState(runId, ownerEpoch)`允许对已有业务状态做显式CAS记账，供取消后实际
用量等迟到事实落盘。原结果、图执行和旧handle确认帧保持；普通commit/claim仍拒绝
终态。该入口不创建owner或调用图工厂，借用原有界存储/完成执行面，事务保存单键修订
与对应审计outbox。读取超时/关闭封闭迟到写入，已开始写入无法确认返回UNKNOWN_COMMIT。
详细边界与真实JAR/强杀验证见[终态对账](TERMINAL-TASK-STATE.md)。实际AgentController
已用原会话与settlement自动路由迟到用量，显式记账不授权新的SDK调用。

## 分层验证

任务可通过[TaskStateAccess](TASK-STATE.md)在同一个owner中保存显式会话数据；每键
CAS修订、冻结值及STATE_CHANGED元数据一同进入原checkpoint/outbox事务，回执与
JobHandle.taskStateSnapshots等待确认。旧owner/取消/暂停写入和坏状态恢复已专项验证，
并加入实际状态事务前后强杀。实际AgentController已使用显式会话格式3保存预算、批次、
intent、操作/查询结果和用量，claim前校验会话与图；宿主模型/工具查询SPI接入原worker。

`durable-runtime-timeouts` 69 项专项通过，含公开持久 API、原 owner 和资源/事件回归。
覆盖提交阻塞期间的可见性、取消、读写前后失败/超时、两引擎接管、恢复后去重、动态图、
准备准入与迟到回调、损坏 codec 预检、关闭落盘及三类期限。双 JDK 和真实 JAR 完整
回归单独归档，不能跨批次相加为完成度。`durable-runtime-full`在JDK17/21各1108库测试、
40默认和40真实host-versions消费者全部通过，零失败、错误和跳过。

新增`durable-runtime-crash-h2-240`的130项全部通过，含33个实际运行时强杀测试（28种
边界及5次嵌套重复）、首次原子提交、准备close/迟到回调及claim前后失败。H2 2.3.232
的关闭压缩回退原件保留，当前JdbcRunStore在schema前拒绝这个已证实不安全的版本。
最终`durable-runtime-crash-full`双JDK各1151库测试、41默认及41真实host-versions消费者
零失败/错误/跳过，478候选及全部归档摘要一致；详见[强杀回归](DURABLE-CRASH-TESTS.md)。

后续实际Agent SDK/审批/终态封账/坏响应，以及异步/退避/内部聚合/停机期限和outbox
接收/ACK强杀分别按[崩溃矩阵](DURABLE-CRASH-TESTS.md)归档；schema迁移和历史清理见
[保留合同](RUN-RETENTION.md)。这些证据与本次容量/控制边界共同用于下述P8裁定，
不跨批次相加或把历史全量当成最新源码全量。

## 容量与控制顺序

事件批量和存储消息缓冲均有硬上限。单次展开超出maxEventsPerCommit时，候选不对外
发布，也不派发未提交的孩子工厂；已确认帧不被局部候选覆盖。消息缓冲溢出明确
OVERLOADED、封闭本机owner和待处理回执，不消费尚未提交eventId，原记录可显式resume。
容量允许时按owner消息序处理，第一个合法事件消费等待，后续事件明确终态拒绝。

取消/暂停/完成由提交边界决定，cancel返回true仅表示本机已接纳请求：

- 事件提交仍在途时，owner已经观察取消，取消优先于尚未提交的暂停请求，确认后不派发
  暂存的后继；已提交事件仍可ACCEPTED，随后提交CANCELLED，记录不是suspended。
- 暂停帧已经进入StoreCommit后收到本地取消，原暂停提交仍按其实际结果确认；若成功，
  句柄以RunSuspendedException结束，记录保持可恢复的非终态。取消不改写已捕获事务。
- 业务完成与暂停并发，已提交终态或暂停只能有一个结果。暂停后resume可复用已保存
  完成或按原安全重试合同消耗剩余尝试；旧句柄不控制新epoch。

## P8逐项退出裁定

2026-11-30在P7十一项依赖退出后复核T09全部十五项；生产继续只有JDBC事务快照主实现，
H2是已验证数据库，不把单owner恢复宣称为多机调度或任意远端exactly-once。

| 任务 | 实现与直接证据 | 裁定 |
|---|---|---|
| T09-01 | JDBC/Akka Persistence选型探针、双JDK及ADR009 | 已验证；选定唯一JDBC主实现，默认内存不带驱动 |
| T09-02 | JdbcRunStore真实事务/CAS/容量/分页、文件库强杀及H2回退反例 | 已验证；H2 2.4.240，旧不安全驱动在schema前拒绝 |
| T09-03 | ActorRuntime/StorageDispatcher、启动预检/准备关闭/迟到/借入所有权 | 已验证；I/O隔离，首次确认才交付handle |
| T09-04 | StoreCommit完整owner/预算/等待/outbox/输入ID，真实提交前后强杀 | 已验证；候选不发布，事件批量/消息溢出及控制竞争已补齐 |
| T09-05 | OwnerCheckpoint完整scope/轮次/输出/时钟/资源/会话及类型封闭编码 | 已验证；恢复原树，不序列化Actor/线程/凭证/闭包 |
| T09-06 | DurableGraphValidation/CheckpointTaskFactory/Agent会话纯预检 | 已验证；缺图/部署漂移/坏参数/codec/身份先于claim和工厂拒绝 |
| T09-07 | 原owner实际恢复及异步/退避/FanOut/Loop/模型/工具强杀 | 已验证；已完成结果复用，未知读受原策略，写先查效果 |
| T09-08 | revision/epoch CAS、双实例竞争/重叠owner/旧查询/旧句柄围栏 | 已验证；旧owner不可写/ACK/prune或控制新owner |
| T09-09 | 完整WaitEvent身份/schema/期限/重复及审批消费前后强杀 | 已验证；乱序/旧epoch拒绝，持久输入ID不被内存历史淘汰 |
| T09-10 | Agent会话intent/稳定键/实际attempt及三态查询SPI | 已验证；SDK提交确认后发起，COMPLETED复用/NOT_STARTED先围栏 |
| T09-11 | 模型/工具查询故障、坏响应计量、旧owner迟到及UNKNOWN实际强杀 | 已验证；UNKNOWN明确失败/保留费用，普通Retryable不是未执行证明 |
| T09-12 | 同事务outbox、稳定sequence/双向ID、两文件库接收/ACK四个强杀 | 已验证；至少一次投递+宿主幂等，非跨库共同事务 |
| T09-13 | 绝对deadline/单调锚点、受控前跳/回拨及真实停机过期 | 已验证；回拨保守到期、累计时间不重置 |
| T09-14 | close取消/显式suspend/resume、恢复等待封账/强杀及控制顺序专项 | 已验证；确认帧与结果一致，存储未知不虚报已落盘取消 |
| T09-15 | schema1→2迁移、完整扫描/固定归档/分批退休/墓碑及图/artifact规则 | 已验证；原BLOB不改写，坏清理整批回滚，无静默重跑 |

本次补充批次：

- `durable-capacity-control-boundaries`首轮33项有2失败：9孩子没有超过16事件的夹具阈值，
  以及溢出后排队回执丢失OVERLOADED分类。原始报告保留；改为17孩子并修复保留首故障。
- `durable-capacity-control-boundaries-v2`：75项通过，含33持久流程及资源、句柄、等待、
  结算相关回归。SHA-256 `67806b95214af1e29fdf3ff3ca3cee502246d7fc9b361757a0be118005268bb0`。
- `durable-capacity-control-ordering`：35项通过，新增暂停已提交/取消的确切顺序，以及
  16次完成/暂停竞争，核对持久winner、pending结果复用和剩余attempt。
  SHA-256 `b508dd9c9b819bc5ac7b5641e32d55e0c477cf618070adeb4dab9f1cb75de427`。
- `p8-capacity-jar-jdk17`：最终本批源码的真实二进制/sources/Javadoc及host-versions消费者，
  持久运行/存储/Agent共14项通过。完整报告及摘要由进度证据固定。

结合TASKS逐项列出的既有分析/存储/强杀/版本/保留及真实JAR证据后裁定十五项，
剩余工作记0。此次未跑全库；P9最终双JDK集成、性能、10000短运行、2000取消、
60分钟长稳、安全依赖审查和独立交付仍是未完成必需项。

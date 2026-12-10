# P10实施保存与后续接线

> 历史说明：本页只记录相应旧候选、日期和批次；旧类型、构造器、命令及当时未完成状态均不属于2.0现行用法。当前接入见[运行时指南](PLUGGABLE-RUNTIME-GUIDE.md)，当前资格见[最终验收](RUNTIME-FINAL-ACCEPTANCE.md)。

本页为T13历史续接日志，以下“当前/待办/进行中”、旧构造器和兼容格式均指记录时点。
T18已撤销旧API/构造器及持久格式兼容要求，现行合同见[统一运行时API](UNIFIED-RUNTIME-API.md)，
当前接入见[运行时指南](PLUGGABLE-RUNTIME-GUIDE.md)，状态见[TASKS](TASKS.md)。
历史149项及1.0发布只证明其自身来源；原制品和保存点由
releases/1.0.0-SNAPSHOT/manifest.json记录，不能作为当前2.0候选的最终制品。

仓库为独立ActorAgentGraph项目，历史实施分支，任务状态以当前验收记录为准。
T13-01至24全部必需。当前149项、130已验证；旧125项不证明新增动态图已经完成。
任务状态以TASKS为准，证据不可跨批次相加；保存点只保存跟踪，不保存源码/数据库。

## 当前续接点（2026-12-02，子图合同退出）

T13-05按C05-01至08逐项退出，原运行时修复硬失败被RETURN_OUTCOME清除、已接纳
原因丢失、输出限额误分类、全图缺参准入及接纳前错误回执漏输出校验。Agent单计划
容器传播固定硬错误，启用计划的图hash改变，未启用图hash保持；中文合同见
GRAPH-EVOLUTION-BUDGET及RUNTIME-GRAPH-EVOLUTION-ACCEPTANCE。

当前生产候选JDK17/21完整各2997、JDK17重建host-versions真实JAR122全部通过。
新增49/6/12/4/24矩阵及旧准入期限5项、已接纳失败档案16项都有原始证据；公开
两引擎暂停/恢复不是强杀。旧期限断言不符合硬失败合同导致v2各1失败，之后只改
测试，v3完整复验成功；初始采集限时过短的143部分报告及所有其它失败均保留。
21测试批次2803原件/1380XML核验通过，当前1125原件的退出审计重验T13-03/04/05。

所有本轮测试进程结束，无待续接Maven。生产/POM及精确方法由
docs/evidence/evolution-subgraph-exit-audit/report.json固定，完整目标仍active。
下一步T13-06正式计划：canContinueWithGraph目前只看节点终态，先实测局部超时或
已结束子scope有未结束SDK时的tail边界；如成立，初次准入及编译/授权返回都核本
scope效果。需要的是已结束，不可直接复用“停止且无写效果”而禁止正常完成WRITE。
该风险还没有红例或修复，不冒称T13-06完成；随后继续所有剩余结构/停止/Agent/
持久/最终覆盖率/性能/真实60分钟长稳/独立交付要求。完整执行方案见EXECUTION-PLAN。

## 历史续接点（2026-12-02，跨阶段效果档案）

本轮新增AttemptEffectCheckpoint与Owner4.effectHistory，按原attempt保存逐SDK事实、
正常完成写、原绑定与完整覆盖。当前Owner固定格式5，旧Owner在资源前拒绝；
旧unknownThrough豁免区间和缺失效果重建路径已删除，完整明细缺失不能当作无效果。
原实际SDK执行epoch与接管元数据epoch通过Hold5.stopAliases显式映射，旧失败
attempt保持FAILED/TIMED_OUT，不为了租约恢复改写取消。原AsyncOperations内
SDK完成/取消确认采用一次锁内快照，避免采样矛盾。正式分解见EXECUTION-PLAN。

新增红例已复现写完成进入重试后接管错误确认停止；读/写在RETRY_WAIT、事件等待、
FanOut后代及旧格式拒绝的矩阵已接。安全读停止后可再次保存/接管；原无lease
未确认SDK跨两次JDBC接管保持纯事实。坏档案和alias拒绝早于全局资源准入。
本阶段不包含历史未确认SDK的新停止请求自动查询；当前仍明确拒绝，必须继续
使用原版本/意图处理器接线，不能将该拒绝当作最终设计。原本地栈未退窗口仍待。

矩阵194通过后追加原子SDK采样，最终同645文件源码JDK17相邻318、JDK21全库2321
及JDK17重建JAR完整消费者85全部通过。14批673份归档摘要及源码逐一核验一致；
9315/63534/97287会话均已取回终态，无本轮测试运行。旧288/85和2289只属旧候选。
本批提交包含八个源码/测试、中文合同/正式计划/实施记录/TASKS/current及14批
原始证据，再建立唯一跟踪保存点/离线页。T13-18/19进行中，完整目标active。

下一步历史未确认SDK新停止与本机/档案StopLineage跨先前重试后代规则一起接线，
原操作意图不能被新尝试覆盖；随后原栈围栏/跨owner容量/退休、内部DISPATCH及
完整持久结构事务、生成Agent/codec/权限预检、公开Engine/强杀/最终资格/独立交付。
同一逻辑attempt重建不能伪造新业务attempt，也不能靠删档案满足容量。

## 前一候选（2026-12-02，SDK停止恢复自动事务边界）

本批代码在原ExecutionActors与StopRecoveryCall中接准入修订、逐目标证明修订及
提交后prepare回执。真实公共Engine/H2矩阵覆盖读/显式无效果取消写、两道提交
阻塞、写前/写后响应丢失、超时后迟到提交及接管、取消/暂停/TTL、两目标部分
提交后仅查剩余目标；旧SDK不重发，已提交证明不重查。
worker/类别排队至过期的实际缺陷已由5中2失败复现，调用前期限检查修复后通过。
最终JDK21相关288与JDK17重建JAR完整85全部通过，同643文件源码无漂移；9批115
归档文件摘要核验一致。全部失败报告保留，最新两个测试会话52850/37708均已
取回终态，无本轮测试运行。本轮未跑全库，旧2289不是当前候选的全库证据。

本轮提交应包含四个源码/测试、中文合同/正式计划/实施记录/TASKS/current及9批
原始证据，然后生成唯一跟踪保存点/离线页。T13-18/19仍进行中，目标active。
下一步优先原本地worker未退出窗口与无当前lease历史效果档案，再内部DISPATCH/
临时nodeReservation/revokedDispatches/BEFORE_COMMIT、生成Agent/codec/权限预检、
完整原StoreCommit/公开Engine、真实强杀/归档退休/最终资格/独立交付。
停止hold重连只允许确切source/修订/目标集合，不能据此放开新的持久PREPARE。

## 前一候选（2026-12-02，STOPPING SDK对账）

本轮新增StopRecoveryTaskFactory/Request/Context/Status、StopRecoveryCheckpoint及
StopRecoveryCall，接原TaskBinding/Actor/worker/异步额度及STOP累计校验来源。
本地worker/pipeline/Actor已真实退出、SDK尚未确认的STOPPING可保存Hold4及
Coordinator4；保留停止目标原epoch、原TTL/稳定签发身份，源任务换epoch重建等待。
原Owner纯预检在全局资源前核handler/任务版本/configHash/位置和SDK意图。实际
查询不创建原Task、不重发旧SDK；PENDING/UNKNOWN/EFFECT_OBSERVED与无效果确认
分别处理，已恢复证明再次接管后复用，不重查SDK。公共合同见SDK-STOP-RECOVERY.md。

原相邻189通过。新入口166中2夹具外部Future未结束的关闭失败保留；保存待确认
快照后显式确认/结束原夹具SDK，未放宽资源断言。修正166、扩大231、预算/坏数据
333及最新含确认后再次保存334分别通过。同候选JDK21全库2289及真实JAR完整
消费者85全部通过，三批643文件source-snapshot一致，8批657归档摘要和当前源码
逐一核验无漂移。基线50398句柄已不在进程表，原189终态报告完整；23502/74762/
64374/52290/45276/40013/52050测试进程实际退出，无测试运行。旧2273/83只属前候选。

下一步本地worker未退出窗口及无当前lease的完整历史效果档案，然后内部DISPATCH/
临时nodeReservation/revokedDispatches与BEFORE_COMMIT、生成Agent/codec/权限预检/
原StoreCommit/公开Engine/真实强杀/归档退休/最终双JDK/性能/60分钟长稳/独立交付。
仍拒绝尚无本地执行停止证明的快照及公开持久演进；T13-18/19进行中，目标active。
自动durable停止查询准入/预算、逐目标证明及prepare等待者回执的StoreCommit确认
仍待实际阻塞事务验证：须有对应owner修订，不能只追加dispatchAfterCommit而无
提交触发，也不能把后续图消息被缓冲当作回执已提交。该缺口已列入正式计划。
提交应包含本轮全部源码、成功/失败证据、中文合同/计划/TASKS/current，再保存
跟踪及离线页。为加载新SDK文档名单，进度服务已重载为PID38096，仍绑定
127.0.0.1:8782；页面/API及新文档链接均200，未外机实测。

## 前一候选（2026-12-01，已确认停止证明）

普通活动hold源码/证据已提交5560f0ae，保存点及离线页86d99b71。本轮继续实现
CONFIRMED STOP：原worker/pipeline/Actor与逐SDK完成或显式无效果取消确认保存为
纯值，绑定原attempt与原目标集合。活动hold格式3保存stopTargets/stopProofs；完整
集合交叉核、来源/代际/effect/stopContract/后代祖先关系均在全局资源前检查。已停止
attempt的历史epoch保持，只为活动控制换新token，不刷新原TTL或增加签发费用。

入口141、扩大227分别通过；最新加入停止集合完整性及FanOut→Loop→SDK后代后，
JDK17相关255、真实JAR完整消费者83及JDK21全库2273全部通过，三批634文件
source-snapshot一致，6批588归档摘要及当前源码逐一核验无漂移。所有测试会话
71044/65776/59177/24643/87586已实际退出；首次只选ConsumerTest的JAR41单独保留，
完整83为v2实际选择*Test的批次。上候选2267仍只证明上候选。
本轮源码为AttemptStopProof/EvolutionHolds/ExecutionActors/ExecutionCoordinator/
HoldCheckpoint/OwnerCheckpoint与两个测试类；正式计划、实施记录、TASKS/current
和本交接文档同步维护，提交保存时包含全部原始证据。

下一步优先STOPPING的实际SDK恢复定位与停止处理器，完整合同已写入正式计划：
只能对账/查询/取消原操作，结果区分无效果停止/仍待确认/有副作用/未知，处理器
缺失须claim前拒绝，不调用普通executeAsync盲重发。RETRY_WAIT/READY/事件/子控制
的历史效果档案、临时nodeReservation/dispatchHold/revokedDispatches及BEFORE_COMMIT
继续接线，然后生成Agent/codec/权限预检、原StoreCommit/公开Engine/真实强杀/
归档退休/最终双JDK与性能/60分钟长稳/独立交付。STOPPING及内部DISPATCH、公开
持久演进仍拒绝；T13-18/19保持进行中，完整目标保持active。

## 前一保存候选（2026-12-01，普通活动hold）

下面“已有实现/最新验证/优先下一步”为早期历史记录，不能照其旧服务PID或旧待项
直接操作。最新候选与剩余边界以本节、TASKS、EXECUTION-PLAN和current.json为准。

最新普通活动hold及未领取/已领取REGION已接HoldCheckpoint2活动镜像，原关闭历史1
继续保留。原Coordinator3保存heldBy/claimedHolds并在Owner全局资源准入前交叉核，
READY及已决EXE/SKIP的PENDING成员均受保护。恢复为同一签发身份生成新token，
原expiresAt/双时钟剩额与停机消耗保留，不新增签发数。原普通旧token不可用于改图，
新token实际可执行；冻结PATCH控制格式3保存稳定holdIssue，原proposalHash和请求
保持，通过内部关联新token跨两次JDBC接管，规划器只执行一次。普通控制格式1与
无hold的REAUTHORIZING格式2保持兼容。

109中4原导出错误，0测试枚举/Set导入/变量重名错误，以及188中2个未完成外部
Future的夹具关闭失败均保留。接线156、修正188及最新含READY/SKIP的JDK17相关323
全部通过；真实JAR83及JDK21全库2267全部通过，三批634文件源码快照一致且无漂移，
11批609归档摘要一致，95870/13831测试会话均已实际退出，旧2258不沿用。

下一步先接STOPPING/CONFIRMED、临时nodeReservation/dispatchHold/revokedDispatches
及BEFORE_COMMIT，不能将旧lease不存在或关闭档案的stopped attempt当作SDK停止证明。
普通外部PREPARE的Future不写入快照，应按原任务恢复合同重建等待，已冻结内部
PATCH则保留阶段/纯意图/原时钟。之后生成Agent/codec/权限claim前预检、原StoreCommit
确认后派发、公开Engine/真实强杀/归档/双JDK完整资格/性能/60分钟长稳/独立交付。
公开持久演进仍拒绝；STOPPING/CONFIRMED的活动表及控制临时预留仍明确拒绝导出。

前候选关闭hold历史已接Owner3演进信封2，原资源预算3保存holdIssues并交叉核数量。
PREPARE/STOP/DISPATCH/REGION签发记录纯来源、成员UUID/声明序/代际、批次/原策略
额度、停止目标/转移lease及开闭事件序号；恢复按事件重算活动准入，再核确切来源/
保存epoch/图修订/成员真实实例与策略。关闭后不复活旧lease、不退累计额度，恢复
后可继续签发且事件号连续；区域直接释放/领取后释放/过期后也能JDBC接管。
101中1原导出GRAPH错误与0测试类型编译失败保留，修复146、生命周期179、矩阵183
及最终JDK17扩大362相关、JDK21全库2258、重建真实JAR83全部通过，三批634文件
source-snapshot一致，8批603归档摘要及当前源码核验无漂移。所有测试会话21942/
45981/90071/57524/93068/87959/32114/7004均已实际退出。之前2243全库属于接管
授权候选，329属于额外校验候选。

该历史候选时，活动Entry/Barrier仍由closedCheckpoint拒绝，原Coordinator活动hold/barrier与控制
临时预留/QUEUED撤回围栏保留。下一步在纯历史之上保存活动镜像、原双时钟TTL及
成员状态，为新owner建立新token而不增加签发计数；关闭档案的停止attempt不是
SDK停止证明，不能据此把STOPPING恢复成CONFIRMED。原请求/提案hash仍须保持。

前候选额外PREPARE/STOP校验来源已接EvolutionBudget格式2和Owner3：累计序号/原source/
实际图修订/policyHash，恢复在全局资源前核scope/代际/保存epoch与revision上界/
确切策略和校验上限。无提案的失败申请与混合已接纳子图均可JDBC接管，不退已花
次数；旧没有来源的额外计数仍不能通过完整Owner导出。该候选时活动/累计hold仍拒绝。
测试夹具通道遗漏98中1失败、补通道后98中1导出GRAPH错误，以及错误测试选择器
0测试批次全部保留。接线134/167及最新JDK17/21各329相关、重建真实JAR83通过，
三批632文件source-snapshot一致；8批121归档摘要及当前源码核验无漂移。所有测试
会话57897/1812/99526/60794/39503/12690/71544均实际结束，本轮没有跑全库。

原Owner3已接完整活动演进控制、操作/查询档案、原审批绑定/消费和延迟全局资源准入。
本轮修复实际编译基线，并清空已完成预检的临时Recovery.definitions；字段清空不等于
退役工厂GC完成。已接纳非PATCH图在新owner复用BEFORE_APPLY授权，祖先放行前保护
ready/在飞恢复/延迟完成和事件消费。REAUTHORIZING控制格式2可再次保存/恢复，
沿用保存授权期限，不重新接纳/扣结构账本。事件暂存有界且尚未ACCEPTED，不落盘，
跨owner需调用方重送，停止时所有本机未接纳回执结束。

编译基线红例83中4失败1错误、授权红例87中3失败1错误保留；修复111、入口185、
扩大191及含在飞恢复/重试允许撤权的195分别通过。该历史候选195和JDK17重建真实
JAR83及JDK21全库2243全部通过，三批632文件source-snapshot一致，8批587原始归档
摘要及当前源码核验无漂移。测试会话1394/75994/47442均已真实结束；旧64902也已
取回191通过的最终输出。两批旧2228/308结果只属于上个活动控制候选。

下一步按EXECUTION-PLAN的hold闭环推进：

1. EvolutionBudget额外validate来源已如上接线，captureCheckpoint改为要求
   accountedValidations，Owner恢复逐条核验；失败申请额度不会因接管重置。
   累计签发/关闭历史与准入消耗已如上接入，旧issuedCount围栏由关闭档案完整校验
   替代；普通活动租约进展见上节，停止中的活动租约仍拒绝。
2. EvolutionHolds的纯历史不包含可执行许可；Coordinator自己的活动holds/barriers
   普通保护已接线，需继续保存停止阶段和实际效果证明，恢复重建
   新epoch门槛。STOPPING不能因原内存lease丢失就推定SDK没效果。
3. EvolutionExecution临时nodeReservation/dispatchHold/revokedDispatches仍拒绝导出；
   补原资源/停止证明与BEFORE_COMMIT之后再接同StoreCommit确认，公开beginEvolution
   和accessEvolution的durable拒绝目前必须保留。
4. 生成Agent/任务/codec/权限须claim前预检；再做公开Engine四模式/共享/嵌套/审批/
   取消、真实强杀、归档退休、同候选双JDK/JAR/性能/60分钟长稳与独立交付。

当前进度服务PID79649，绑定en0的127.0.0.1:8782，页面200，未外机实测。
状态API为/api/status。地址变化时核对所属PID，不按端口停止未知进程。
完整目标保持active，T13-18/19保持进行中，不能把显式JDBC原Owner矩阵当公开Engine
自动持久结构事务已经验收。

## 已有实现

GraphDocument、冻结GraphEvolutionPolicy/manifest、evolvingNode及TaskOutcome/Context已
接原JobActor/compiler/childScope。原run实际生成1/3/9新图、3次自身重写、32图段接续
及同步/异步/策略入口有专项和真实JAR；持久收到演进仍明确拒绝。

GraphPatch支持七类纯数据操作：add/remove/replace节点、add/remove边、updateBindings、
replaceRegion。schema信封/深冻结/类型保真摘要；严格解析器parseOverlay保留匿名原工厂，
只解析新增/替换节点，最终调用原图withNodes完整验证。原图不需要序列化成文档，也不
使用假业务占位任务解决边界依赖。GraphEvolutionRequest保留原五参构造器，patch模式
document为null，统一contentHash/documentBytes供owner使用。

ExecutionCoordinator.graph现在是有效图，RuntimeTopology不可变候选接入原活动图/边/
ready/winner/selectedInputs索引。prepare纯校验，completePatch在owner接纳中切换新拓扑
及源结果，复用原propagate/join；只为受影响节点重建历史边，无关在飞attempt跨修订
仍可完成。Scope.graph()读取有效结构，重试/FanOut/Loop/恢复查询不再读旧提交图。
历史branch选择被保留，不能给未选分支伪造输出；已冻结branch端口仍受原图验证约束。

JobHandle.topologySnapshots按scope路径提供当前plan/revision、活动及退役UUID实例/声明序。
退役PENDING/READY实例保留原状态，不假报成功。NodeIdentity增加generation，保留旧
四参构造器和零代际编码/Agent SDK键；替换或移除后重加产生新代际，旧身份拒绝。
CheckpointValues和Agent intent编码保留generation，但完整动态图恢复并未因此实现。

DispatchGate.Lease接原Pipeline/owner，ISSUED/CLAIMED/FINISHED/REVOKED由同一每run围栏
裁定。worker在factory/pre/业务前领取；owner先检查整批目标，再资源准入、整体撤回
和结构接纳。只有首次QUEUED可撤回，旧work经原Actor stop取消、真实停止后回收许可。
NodeStarted消息是否迟到不影响领取判断。QUEUED退役记录CANCELLED并保留签发历史。

## 最新验证

- evolution-patch-data-overlay-v2：34相关通过；首轮1错误已修复，原件保留。
- evolution-patch-runtime-v2：48相关通过；首轮3失败1错误为合同夹具问题，原件保留。
- evolution-patch-generation：117相关通过，含连续两次revision/generation、原身份/Agent/
  checkpoint/API与必需参数缺失不接纳。
- evolution-dispatch-claim-revoke-v2：104相关通过，含1000次竞争及真实WorkScope队列。
  原首批误选AsyncTaskTest，0项执行；实际类AsyncTaskIntegrationTest，保留失败。
- evolution-owner-queued-revoke：23相关通过。真实节点Actor已派发，借入worker在领取前
  暂停，原owner撤回/替换，旧factory零调用、替代成功及许可归零。
- evolution-topology-dispatch-full-jdk21：被采集器300秒上限中断，不是业务通过；原
  maven/source/部分XML已保留，失败报告根据真实超时异常补录。
- evolution-capture-timeout：修复采集器后配置1秒实际超时，exit124/success=false，0项
  业务测试；工具现在支持--timeout及整个Maven进程组超时退出。
- evolution-topology-dispatch-full-jdk21-v2：1616项，5个工厂释放失败；诊断索引错误持有
  可执行RuntimeTopology。已改TopologyIndex纯UUID/声明序/计划元数据，不持有定义或工厂。
- evolution-topology-retention-fix：原释放相邻30通过；evolution-topology-data-only新增
  动态原/生成工厂payload回收守卫共31相关通过。
- evolution-topology-dispatch-full-jdk21-v3：JDK21当前全库1617项全部通过，0失败/错误/
  跳过。evolution-patch-jar-jdk17：JDK17重建binary/sources/Javadoc及host-versions真实
  JAR消费者33通过，含1/3/9未来区域替换。二者不等于最终双JDK库全量或新增全部能力。
- 当前无仍运行的测试会话。进度服务PID91558保留。
- 607add85已提交上述拓扑/派发及原始证据，尚未推送。随后已继续实现EvolutionOperations
  编译前预留与同内容等待/成功失败回执。operation-receipts首轮夹具编译失败0测试保留；
  v2共32相关通过，operation-failure-cancel共37相关通过。后续候选未重新全库。

## 优先下一步

1. 当前全库和JDK17消费者已完成并登记，勿重复无变化候选；继续操作幂等/hold实现，
   按新改动做局部回归，跨模块稳定后才集中全量。RuntimePatchExample是真实JAR示例。
2. T13-09预留已接：EvolutionOperations.Entry为VALIDATING/ACCEPTED/COMPLETED/FAILED，
   key=(scope,operationId)，绑定proposalHash及policyHash。EvolutionExecution分首次执行
   leader与等待者；编译前预留，同内容等待或复用回执，异内容冲突。补丁回执在原
   dispatchGate接纳中登记。源输出失败不抹掉已执行图回执；post失败不预留。首次调用
   者取消会取消整个逻辑操作并给等待者失败，单独跟随者退出不取消首次操作。
   新proposalHash信封显式保留named/default字段顺序，3个新JVM摘要一致。继续补更多
   局部超时/取消/编译迟到，region hold/TTL/上限及上下文revision查询。最终预留/回执/
   源结果/拓扑还须同持久事务；现在持久模式依然拒绝。不能假设模型思考期间READY不派发。
3. T13-03/08/10/11：补完整scope/region权限、拒绝分类和矩阵。compiler失败目前统一
   INVALID_DOCUMENT，UNKNOWN_TASK/FORBIDDEN_CAPABILITY等尚需统一；补schema/配额/多目标/
   关闭/超时/取消/重试竞争。运行节点保持冻结，只修改未来后继。
4. 静态快速路径成本：当前每scope初始化RuntimeTopology/UUID，可能增加静态内存和时间。
   需按原性能基线测量，再考虑仅启用演进时创建版本化索引；不能删掉最终性能验收。
5. 原RunResources中接完整演进累计账本，不能只留JobActor本地计数。AgentAction第六动作、
   允许任务组合、审批hash/计划快照、原工具预算和模型响应接纳尚未实现。
6. T13-18至21：正文/manifest/拓扑/去重/资源同事务、重建、真实强杀、归档全部必需。
   当前beginEvolution及captureCheckpoint遇演进明确拒绝持久模式，不得直接放开。
   NodeIdentity/Agent intent codec有代际不等于持久结构恢复；还要存UUID/声明序/墓碑。
7. 最终稳定候选才做双JDK全入口/宿主依赖、覆盖率/静态成本、60分钟混合演进/取消/
   暂停恢复长稳和独立源码/制品交付。旧DELIVERY-MANIFEST只绑定旧125项，不能改成新增
   范围已完成。

## 运行环境和命令

JDK21：/opt/homebrew/Cellar/openjdk/21/libexec/openjdk.jdk/Contents/Home。
JDK17：/opt/homebrew/Cellar/openjdk@17/17.0.8.1/libexec/openjdk.jdk/Contents/Home。
公开缓存通过MERAK_MAVEN_REPOSITORY指定；Maven固定.mvn/settings.xml。

`python3 -B tools/capture_tests.py --output docs/evidence/唯一新批次 --jdk JDK路径 --repository 缓存路径 --test 实际测试类 --timeout 900`。
消费者使用`--consumer --consumer-profile host-versions --test ConsumerTest`，重建当前
binary/sources/Javadoc，仅跑消费者，不重复库全量。全库选择`--test '*Test'`。

进度服务保留PID91558、127.0.0.1:8782，状态API为/api/status（不是/api/state）。
未外机实测，不按端口杀进程。状态变更后sync-plan/check/checkpoint/唯一名称export。
源码与所有成功/失败原件应一并提交保存，后续任务继续外部active目标。

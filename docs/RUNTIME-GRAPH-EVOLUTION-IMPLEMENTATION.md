# 运行时结构演进实施记录

> 历史说明：本页只记录相应旧候选、日期和批次；旧类型、构造器、命令及当时未完成状态均不属于2.0现行用法。当前接入见[运行时指南](PLUGGABLE-RUNTIME-GUIDE.md)，当前资格见[最终验收](RUNTIME-FINAL-ACCEPTANCE.md)。

> 本文为T13历史实施记录；其中的旧签名、兼容及当前字样只属于记录时点。T18已取消旧API和格式兼容；现行合同见UNIFIED-RUNTIME-API.md，当前状态见TASKS.md。

当前验收：双JDK各4494/同build覆盖率/1509方法、默认宿主各330及C03至C22
需求审计完成；当前fa85fe57制品正式成本和10000/2000后另计时3600.081秒长稳
通过C23。C24当前源码ZIP独立构建及两组各330、中文文档、精确扫描及交付审计
通过，149项全部已验证。最终制品及不可变保存点见最终交付清单；以下为实施过程记录。

## 2026-12-03 C12正式退出及派发资格负载补充

当前双JDK完整库各4187/宿主JAR186全部通过，采集进程均已退出；同build覆盖率
行96.35/96.34%、分支80.04/80.01%，源码/exec/class绑定一致。C03至C12审计
核1257原件，C12八条语义已逐项核代码和断言，当前仅新增退出T13-12，149项/
137已验证。首次误写14提交竞争而XML实际32被审计拒绝，纠正后新批通过。

资格工具新增独立未来hold及QUEUED撤回持续负载，使用宿主借用executor执行前
门闩，原worker领取前阻住目标，owner完成撤回与代际提交后才放行；旧工厂0、
替代1且许可归还。初版四业务worker全阻塞导致异步续跑也无法完成，15秒超时
夹具原件保留。新5秒混合325运行/21取消/13次双运行接管通过，372操作和6份
直方图原件核验通过，最新25格成本每格预热1/采样1启动验证通过，工具38项通过。
它们仍非正式资格：四模式文件JDBC持续恢复轮换、正式三JVM成本、CPU回退解释、
10000短运行/2000取消/真实3600秒和独立交付全部待办。

## 2026-12-03 当前候选扩大恢复与资格工具证据

在已完成生成工具批次两次恢复的4项基础上，新增四模式乘三种供应商事实的12项
在飞工具恢复：COMPLETED只复用响应，NOT_STARTED先保存原子围栏事实再允许重发，
UNKNOWN保原费用为不确定并终止，不再问模型。原工具稳定键/原attempt/确切参数
在新owner查询，正常进入下一轮后再次暂停/接管保完整账本和wait期限，旧epoch
事件拒绝，迟到旧SDK响应不改变终态。首16中8误把正常后续节点/attempt增长判为
恢复重复扣账，修正为结构预算不变、真实执行计数递增、下一等待点再次接管全账本
不变，全部16通过。当前重建binary/sources/Javadoc的host-versions全部186通过。

普通路径按顺序完成三个独立JVM，12场景7200延迟样本/分位数及分配，45原件和
329个Java源码/实际JAR/POM/公开依赖摘要通过审计。测量使用首174消费者对应
二进制，之后只补消费者/工具/文档，生产未漂移。它不是新动态图最终成本资格。

扩展资格工具真实执行一次含七种操作的原子PATCH，四模式各1/10/100次连续
演进和100/1000节点生成图；CONTINUE位于段末尾并由新段返回循环推进结果。
扩展5秒冒烟299运行/21取消/13次双运行接管通过，346操作日志及6直方图原件
来源审计通过，明确final_qualification_passed=false。23格成本每格预热1/采样1
启动验证通过，正式采样尚未运行。旧15秒完整状态比较冒烟的接管实际为50次，
纠正此前current误写48，不修改原报告。

首次Java工具误用Vavr Option.orElseThrow编译失败及CONTINUE带未结束后继的
INVALID_BOUNDARY、成本首批错误JAR路径均保留原件。资格审计首轮夹具漏建路径
导致5错误，修正后工具38项全部通过；合成档案只验证审计拒绝合同，不当业务证据。
TopologyCosts新增可控预热/HotSpot编译日志，并保存编译当次工具源码副本，单JVM
启动验证通过。128节点capable CPU回退仍未解释，不宣称性能问题已解决。

全库首次误设1200秒而历史同规模需34分钟，主动结束各1339局部通过的两批，
退出143与原件保留。现按3600秒采集上限运行JDK17/21完整库；结果未收齐前不
退出C12。最终资格仍须补持续QUEUED撤回、独立未来hold、四模式文件JDBC恢复
轮换及正式成本/10000短运行/2000取消/真实3600秒，之后再做独立源码交付。

## 2026-12-03 生成工具批次恢复与旧格式父身份修复

最终资格工具冒烟暴露真实公开恢复缺陷：Agent已完成生成工具图并进入下一轮事件
等待，再次resume却因INVALID_CHECKPOINT失败。四模式实际JAR反例4错误保留。
AgentCheckpointValidation原先只认可固定scatter工具批次，现从已验证scope档案
向业务预检提供确切父attempt及私有组合definition，匹配原模型轮次、工具版本、
batch及tool.invoke意图；不根据节点名猜测权限，不执行模型、工具或工厂。
AgentGraphPolicy统一私有组合命名，保留原hash和旧TaskCheckpointView构造器。

StopRecoveryViewCheckpoint有父关系时使用格式2并严格限额及档案交叉验证，无父
关系仍输出旧格式1。48项真实恢复帧正反例涵盖缺失/伪造父身份、代际、组合、轮次、
意图、参数和私有节点；四模式实际JAR两次公开接管保原wait/期限/预算，已完成的
模型及SDK不重发。资格冒烟1072运行/84取消/52接管通过，仅15.44秒混合，不能
作为最终长稳；最新工具已改为比较完整taskStateSnapshots，仍需当前JAR复验。

扩大97项首次有2个旧Owner1活动子scope恢复错误。迁移从已重绑定的控制状态生成
父关系，而预检view必须使用保存epoch；现与savedNodes一致，仅把拟接管epoch回映
到sourceEpoch，保留原UUID/次数/代际/修订。原97项失败保留，v6全部97通过。
此前typed JSON夹具/StoredRun codec/重载编译及0测试错误均保留原件。
当前重新执行JDK17/21完整库及全部host-versions JAR；早于本修复的4137全库和
170消费者不能证明当前生产候选。T13-12至24及最终性能/长稳/交付仍未退出。

## 2026-12-03 C12双目标停止竞争与原错误传播修复（进行中）

新增108场景，两个真实已启动SDK，READ_ONLY或显式WRITE无效果取消合同，两种
确认顺序，根/FanOut孩子/Loop体，交叉正常替换及确认前后取消/关闭/CAS/TTL和
撤权。一个确认只维持STOPPING/revision0/零新工厂，全部确认才可两个新代际；
旧UUID/attempt/取消事实保留，失败不部分接纳，迟到确认/输出不复活结构。

首轮48失败：36是夹具错误地用isFailed判断精确FAILED（原API也包含CANCELLED），
另12在停止确认前另一操作先提交的场景，实际收到诊断RejectedExecutionException。
修正夹具后的诊断批保留12失败，确认生产原因：Request.accept中的operation抛
REVISION_CONFLICT，外层finally先关闭ticket，原reply被通用诊断结束错误抢先完成。
组件覆盖SNAPSHOT/PREPARE/RELEASE三入口；首轮重载编译错误0执行保留，修正后
6中3失败。修复在accept内部先完成原异常再抛出，保owner清理和容量归还顺序；
重复请求仍拒绝，下一个请求仍可领取同一容量。新矩阵与通道共114通过。

新增实际JAR4读/写、根/FanOut场景，两个SDK只确认一个时另一图事务推进修订，
最后确认必须保原REVISION_CONFLICT、原UUID/代际和零替代工厂，全部通过。
当前双JDK全库及全部宿主JAR正在运行。此次改动生产EvolutionChannel，C11及
之前全库/成本仍属前候选；等待当前完整报告并逐条审查C12后才能退出本项。

## 2026-12-03 C11在飞后继、运行分支与恢复验收

新增RuntimeInFlightSuccessorPatchTest共108场景：同步、异步、事件等待、FanOut、
Loop、重试等待六种实际在飞状态，交叉三join、两规划入口、根/FanOut孩子/Loop体。
只替换未来节点，保原实例/代际/attempt及冻结输入引用；新后继读取历史11、参数13
及随后输出7，显式schema和投影仍生效。ANY只取history且winner/输入快照冻结，
其余join不提前执行。旧未来工厂0、新工厂1；原图/旧快照不变，活动资源归零。

新增RuntimeRunningBranchPatchTest共72场景：go/skip/空选择、合法未来替换或同时
重写运行分支/增extra、两个分支入口/两个规划入口、三scope。原允许端口及输入
不变，合法替换按原选择传播；非法整份TARGET_STARTED且额外/替代工厂均0。
未选目标SKIPPED，原分支UUID/代际保持。首批夹具在首次提案前强取可空usage，
108 errors；改资源基线后18匿名重试合同错误。注册PURE/REPLAY_SAFE后108通过，
两份失败原件保留，本批未改生产合同。

新增RunningBranchRecoveryConsumerTest共8场景，明确MerakEngine来自真实JAR。
分支先冻结选择并进入事件等待，PATCH替换未来目标后连续两次公开JDBC暂停/接管，
覆盖两分支入口/选中与未选中/根和FanOut scope；保wait/run期限、UUID/代际、原
回执/预算，规划器/分支/外层控制不重执行，旧epoch事件拒绝，最后只有选中目标
执行一次。JDK17/21各8通过，当前重建host-versions全部166消费者通过。

JDK17相邻436、JDK21扩大838通过，包含新180及相关拓扑/join/控制/排队、后者另
含307 owner集成及69演进/6修订链/20保留恢复。QUEUED原子撤回与逐项停止确认、
临时预留、期限/CAS/取消、未确认及确认后两次恢复沿用同生产已核断言；真实撤回
强杀由C10原件复用。普通成本复用同328生产源码C10三JVM7200样本及来源审计。
未改变生产或POM，原双JDK3729不包含新增180，不冒称当前完整库已重跑。

C11八条合同及C03至C11审计核1404原件通过，依赖T13-10退出，T13-11已验证。
当前149项/136已验证，进入T13-12；全部停止效果、Agent/持久资格、CPU回退及
最终四模式/文件JDBC真实60分钟混合长稳和独立交付仍必需。测试会话均已结束。

## 2026-12-03 C10派发租约与队列生命周期验收

DispatchGateTest新增40无效批次位置场景，2/4/16成员的首/中/尾分别为已领取、
已结束、已撤回、重复或其它gate租约；整份拒绝，准入/提交0，其它ISSUED仍可领。
三个宽度各100次真实双线程竞争单个worker领取/owner整批撤回，只允许整批
REVOKED或其余租约保持ISSUED，原1000单租约竞争继续保留。另补CLAIMED和
FINISHED但coordinator仍QUEUED的两个窗口，按gate实际状态筛选可撤回集合，
PATCH必须TARGET_STARTED，不以NodeStarted消息未到当作未开始。

QueuedDispatchLifecycleTest新增24实际公开引擎场景：首次/第二次重试排队、同步/
异步，交叉取消、close、作业/queue/retry-budget期限及PATCH。宿主beforeExecute
门闩位于真实WorkScope.run和claim之前，分别计工厂/pre/业务/post；终态先发布，
再放行旧worker并等afterExecute，旧生命周期不得增加。首次未领取可撤回并保持
attempt1的CANCELLED墓碑；第二次重试已有执行历史，普通PATCH被拒且原重试仍
能领取成功，保generation0/attempt2。各期限精确绑定原attempt，借用池和资源归还。

首批Gate50+队列24共74通过，JDK17相邻435和JDK21扩大457通过，包括307 owner
恢复集成、18撤回档案及11预留恢复；JDK21另含4派发强杀及4撤回强杀/14竞争。
最后两个消息延迟窗口在其后补入，Gate52及8协调器双JDK各60通过，不伪称已包含
在前435/457或旧3729中。所有本批生产代码未改，原源码及历史失败保留。

新增实际JAR消费者两场景：独立host工作占用借用worker，Merak静态任务真实
QUEUED后取消/close，工厂/pre/业务/post全0；host工作和池继续可用，原身份及
attempt消耗保留。首轮夹具队列8而配置默认1024，两项启动校验错误原件保留；
补queueCapacity=8后两项通过，最新host-versions全部158消费者通过。

功能测试结束后，原RuntimeQualification benchmark串行启动三个新JVM，当前
实际JAR、JDK21及32份公共依赖相同。12场景各30预热/200串行样本，7200原延迟
全部保留；另有工具原并发及事件恢复流程。45原件、全部分位数、三制品和328
源码/当前生产POM核验通过，关闭Merak线程均0。noop合并P50约0.884ms/P99约
2.147ms，跨fork分配估计中位数约53KB/run。只有当前候选，不能将差异归因于
DispatchGate单个操作或宣称改造前后无回退；generated仍为提交前固定图，Agent
不返回新计划，本批不作为P10四模式/10000短运行/2000取消/60分钟长稳证据。

C10八条需求逐条审查后，C03至C10当前分层审计核1342原件通过，T13-10已验证，
149项/135已验证。下一步T13-11运行后继/排队撤回完整合同，CPU回退及最终资格/
独立交付继续必需。本轮回归、消费者和成本采集进程均已结束。

## 2026-12-03 C09公开接管幂等与跨scope权限验收

DurableEvolutionIdempotencyTest新增24场景：子图、自身重写、PATCH三种可在同scope
接续的模式，交叉两入口及成功/拒绝重送、typed参数冲突、策略冲突。两次公开
JDBC暂停/接管后，同键成功/拒绝回执精确复用，冲突返回IDEMPOTENCY_CONFLICT，
原操作账本仍保持原结果，1操作/1验证、文档/实例额度、原UUID/修订和期限保持。
原planner和事件等待不重执行，生成工厂最多一次。CONTINUE尾段属于新scope，
没有为了凑四模式而伪造同scope后继；原四模式32状态往返及scope隔离另行映射。

首轮24中12失败，诊断批再次保留12失败，确认测试错误地要求RETURN_OUTCOME的
幂等冲突使源FAILED；生产按原合同返回显式拒绝回执。修正为精确拒绝原因、原
操作未覆盖及零额外执行后，与原幂等/账本/档案/hold相邻共114通过，无生产改动。

RuntimeEvolutionCrossScopeAuthorityTest新增24场景：子改父/父改子/兄弟，普通
或真正CONFIRMED停止租约，两个入口、两失败政策；各scope使用相同planner/target
名称。先释放陌生租约、再借它PATCH均FORBIDDEN，合法owner的租约/旧目标事实
和修订保持；合法owner随后用原租约成功换代一次。首次attempt访问器拼写导致
3处编译错误、0执行，原件保留；修正后24全部通过，最终工作/额度归零。

新实际JAR消费者4场景使用普通/预声明region及同步/异步、1worker/1物化许可。
首次PATCH消费原hold后暂停，公开接管保持等待/总期限、目标UUID，第二源携带旧
token及expectedRevision0重送，仍返回revision1原回执，而不是重查已失效hold。
原工厂0、新工厂1，原1操作/hold发行额度不刷新，操作/验证/文档/实例预算保持。

JDK17限定相邻225、JDK21扩大集成258、实际JAR4及最新host-versions全部156通过。
九批138原件/59XML及328源码/三JAR核验通过。C09八条正式映射审查后，沿当前同
生产的原双JDK完整各3729加本批双JDK补充证据，C03至C09审计核1275原件通过，
T13-09已验证，149项/134已验证。旧3729不包含新增48，不称当前新全库或最终资格。
下一步T13-10完整派发租约合同；最终性能回退分析、60分钟动态图混合长稳和独立
交付继续必需，本轮所有测试进程已结束。

## 2026-12-03 冻结前PATCH合同补全与完整回归

QueuedPatchOwnerRaceTest保留原五场景，新增停止真正CONFIRMED之后的两种竞争：
旧目标已CANCELLED、仍占1个临时节点预留，BEFORE_COMMIT授权器阻塞，取消或
授权期限先赢，再放行忽略中断的迟到允许。无新修订或新工厂，原撤回事实保留，
hold/预留和真实工作计数归还；连同原队列确认共13项通过。

RuntimePatchJoinContractTest共68项：36正例交叉三个join、历史/在飞/失败输入、
同步/异步和两政策；ANY_SUCCESS按依赖序确定历史winner，在飞输入的快照不随
迟到完成变动。ALL_SUCCESS缺成功输入不创建任务，ALL_TERMINAL接收显式失败。
输入schema、输出映射/投影和输出schema实际消费11，私有输出不导出。20非法
端口/join/失败处理声明/local输入绑定/schema拒绝整份候选，工厂与安装均为0。
12未来数据错误发生于接纳后的执行入口，节点FAILED、不补null、不发布失败贡献；
已完成的PATCH结构回执保持COMPLETED，不与未来任务是否成功混淆。

DurablePatchRejectionTest新增20场景，覆盖参数/源输出/成环/权限/端口、两入口和
两政策。显式ALL_TERMINAL观察者在拒绝后进入原事件等待，连续两次公开接管，
保持原拒绝原因/回执、revision0/UUID/代际、等待与运行期限和预算；planner及
observer不重执行、新工厂始终0、旧epoch事件拒绝。与原三模式失败政策共44通过。
初轮Optional期限类型编译失败及后续14个遗漏直接后继失败处理声明的夹具错误
原件均保留，修正后的测试未放宽生产fail-fast合同。

上述冻结候选JDK17/21完整`*Test`各3729通过，无失败/错误/跳过；host-versions
重建binary/sources/Javadoc后全部152消费者通过，三份source-snapshot完全相同。
AST核297Java文件、292测试类1480JUnit方法在两套完整报告均出现。新增取证器
复用同一build及exec，class/exec/XML/源码前后不变；JDK17行96.30%/分支80.02%，
JDK21行96.31%/分支80.06%，原LINE85%/BRANCH75%门槛保持，31工具测试通过。

当前实际JAR和固定旧JAR各3独立JVM完成360成本样本；因128节点capable初始化
CPU比值1.4684，完整复测另360样本仍为1.5536。两批原样本/统计均核验，实际三
JAR及328源码/当前生产POM绑定通过，32份共用公共依赖摘要保存。1024节点分配
初始化0.8726/含首次query0.8936；128节点分配0.8760/0.8761。原因尚未证明，
不归因为JIT或噪声，不删慢样本，T13-23须分析及验证端到端影响。

C03至C07当前逐条审计核1219原件通过，T13-07依赖退出后，C03至C08完整审计
通过；T13-07/08已验证，149项/133已验证。当前C09屏障/并发/幂等及后续任务
继续；本次未改生产代码。最终性能/真实60分钟混合长稳/独立交付仍属必需范围。

## 2026-12-03 PATCH准入竞争与实际目标状态

新增RuntimePatchAdmissionRaceTest的140场景，用真实借用compiler队列以及编译前、
审批后和应用前宿主授权回调作为四个门闩，交叉同步/异步与两失败政策。覆盖
取消/close、作业/attempt/准入/授权期限、hold到期、CAS和Task结束后的非法释放。
门闩关闭期间原源仍未成功、修订未应用；其它操作可独立审批并完成，迟到允许
不能安装旧提案。目标UUID/代际、原图、操作原因及资源封账均核验。

保留原有两层合同：作业/attempt到期终止所有者，未接纳操作沿cancelControl记
CANCELLED；准入及授权期限直接拒绝DEADLINE。Task完成后控制通道已失效，
不能拿保留访问对象释放hold，返回STALE_ATTEMPT且原hold不变。每个竞争提案
都要取得自己的审批，不能复用另一来源的许可。

新增RuntimePatchStartedTargetTest的40场景，真实运行至RUNNING、ASYNC_WAIT、
CHILD_WAIT、WAITING_EVENT、RETRY_WAIT和五种终态，再提出含合法新增及替换的
整份候选。ALL_TERMINAL观察者显式接收源/目标失败，使原任务、重试、等待及
子图继续收尾；拒绝不变成取消原任务，不运行任何新增/替换工厂，不改变旧
实例/attempt或历史。最初轮询未等待节点快照初始化，40夹具空值错误保留。

准入首轮140有36失败/16错误，为分类、已结束通道及竞争提案遗漏审批的测试
预期错误，已逐类修正。第二批180中准入140全部通过、状态40错误，整批仍失败；
修正快照等待后，40状态及15相邻组件共55通过。最终JDK21扩大集成400全部
通过，含本轮180及七操作/配额/输入合同/原授权/hold/CAS/QUEUED和JDBC链。
不跨批次累加成完成比例，不用成功子suite覆盖整批失败。

新增PatchAdmissionConsumerTest 6项，从实际JAR验证迟到授权允许后的取消/CAS/
hold到期，原目标不被替换；host-versions全部消费者152通过。5报告核93原件/
41 XML及成功所选源码，混合失败批的140成功suite单独核当前测试摘要；所有
生产/POM与实际三JAR及sources328源码匹配。无新生产修改，全部测试进程已结束，
内网进度页HTTP200。C08七条需求映射新增但decision保持pending。

下一步补停止确认后的BEFORE_COMMIT阻塞授权取消/期限，再核join/端口/schema
和持久失败原因/权限组合；随后冻结当前完整候选及成本来源、C07和前序审查。
149项仍131已验证，最终完整分层、混合动态图长稳及独立交付继续必需。

## 2026-12-03 七操作与累计预算公开矩阵

RuntimePatchOperationsTest新增104项：七操作及同一事务组合32项、零边24项、
12类非法事务48项，均交叉同步/异步和两失败政策。真实后继消费新依赖和绑定，
新节点同时读取已结束history与当前planner输出；核工厂、原图、修订、退役、
UUID和代际。非法组合中合法新增节点也不能提前执行或部分安装。零边预算允许
原基图含边，但本次结构成本必须无边；硬LIMIT不能变成RETURN_OUTCOME成功。

RuntimePatchBudgetBoundaryTest的48项覆盖结构节点、边、累计字节、操作、实际
实例、attempt六类精确上限及超出一次；先替换、再删除、后同名重建，证明删除
不退款。结构额度拒绝保留修订2，后续attempt限额拒绝保留已接纳的修订3，
都不执行新任务。实例/attempt沿原资源API抛RejectedExecutionException，操作
分类仍为LIMIT，未为通过测试改变合同。配额及相邻230项已通过。

DurableTopologyRevisionChainTest保留原三场景并加入七操作链的正常、提交前异常、
提交后异常，共6项通过；每次修改确认前只见原帧，确认后暂停并换引擎，第三次
未知提交恢复不重新规划、不重复扣费。新链最终generation4、5个退役实例、
累计结构成本6节点/6边及实际准入14，只有最终任务创建/执行一次。

PatchOperationsConsumerTest实际从JAR加载GraphPatch，4项覆盖根图及两个同名
FanOut子scope、同步及异步，各scope独立修改并消费新输出；原根/兄弟和共享
定义保持隔离。JDK21 host-versions全部146消费者及JDK17受影响228分别通过。
本批三个失败阶段为测试编译API用法、硬LIMIT政策预期和实例异常类型预期错误，
原件均保留，无新生产修改。扩大JDK21集成专项319通过，含状态组件、CAS/同名
scope隔离、编译期限、幂等和停止确认，全部本轮测试进程已结束。

9批原件核141文件/61 XML及真实计数；所有生产/POM摘要、成功批次所选测试
源码均匹配当前文件，最新实际三JAR及sources中的328份Java源码匹配。进度页
内网地址仍HTTP200；本批保存点和离线导出包含以上来源，未把局部测试当全库。

正式C08-01至07已逐项补本批证据和剩余边界；149项仍131已验证，T13-07/08
继续进行中。状态与取消/授权/停止竞争、更多绑定和持久组合、当前全库与性能
来源、最终混合动态图长稳和独立交付仍须逐项完成。

## 2026-12-03 拓扑查询并发与集成冻结

冻结批次结束后，双JDK完整各3292均无失败/错误/跳过，两类全部真实JAR各140
通过；这些报告属于后述旧Owner1和PATCH分类修复之前，不能代表当前生产全库。
随后旧Owner1无演进policy公开反例4项全部失败：FanOut/Loop无论全部孩子结束
还是一个结束一个等待，接管后均漏已结束孩子。原legacy来源重建仅在图有演进
能力时启用，现对存在固定控制历史的旧档案也沿原重建/校验路径；429扩大恢复
通过，四个新场景均连续接管两次，不重执行父任务/孩子，升级后的UUID稳定。

按正式T13-08计划新增PATCH合同8项，覆盖同步/异步、两失败政策、缺参数/源输出
schema，全部红例显示操作原因误为INVALID_DOCUMENT。现仅在参数和源输出绑定
调用点将IllegalArgumentException转换INPUT_CONTRACT，不改其它错误分类、预算或
授权。修复后104合同/失败政策/幂等/计量相邻通过，失败不安装结构，修复性回执
可让原未来节点执行，源输出合同不满足则仍失败。当前JDK17与新增实际JAR旧
档案消费者已分别110/142通过，消费者保留新格式场景并增加旧Owner1升级后再
接管的UUID稳定性。当前源码已变，先收齐已识别操作/配额/竞争专项再冻结完整
集成及成本绑定复验；C07/T13-08都没有因本批专项退出。

本批15报告原件审查核1364文件/666 XML的摘要和真实计数；当前JDK17专项110、
PATCH相关104、全部host-versions JAR142的生产/POM摘要一致，最新binary/sources/
Javadoc三制品与构建报告相符。全部进程已结束，源码/原件进入本地保存点，
未把完整3292、旧成本绑定或组件通过替代当前候选最终资格。

在12f3db5c6生产源码不变的前提下，新增TopologyPublicationAtomicityTest：两个
读取线程分别使用单scope和全scope入口，逐个确认24次接纳的25个版本；每次
同时核计划/活动集合、UUID/声明序/全部退役代际、已提交源状态和最后READY，
不执行业务工厂，原图及修订0快照不变。首轮把GraphPlan有序依赖List误按Set
比较，30项中1个夹具错误原件保留；修正后30项全部通过。

当前同生产候选的host-versions/JDK21全部真实JAR消费者140及默认/JDK17全部140
分别通过。每批都重新构建binary/sources/Javadoc，安装按顺序进行，避免两个
进程覆盖同一SNAPSHOT。双JDK完整回归已启动，运行期间冻结源码及测试，完成
前不预填测试数或称全部通过。C07与前序C03至06将在收齐后做当前候选原件审查。

性能来源另外形成evolution-topology-cost-source-binding：核360个原样本和全部
min/median/max及比值，原测量JAR与配套实际消费者binary摘要相同，sources JAR
328份Java源码及生产/POM摘要匹配当前文件。该工具不裁定任何任务退出或最终
资格。其反例使用临时合成档案，不是性能数据：统计篡改、过期源码、替换sources
JAR、替换测量binary均须拒绝。首轮临时目录未规范化导致/var与/private路径
比较误判，规范化夹具后原工具回归23项通过，失败原件保留。

正式计划新增T13-08的C08-01至07执行顺序，早期“持久PATCH仍拒绝”的待做描述
已纠正，但完整操作/绑定/零边/配额/竞争/故障组合继续必需。原资格工具的
generated仅提交前固定图生成，旧P9长稳不作为P10完成；最终需扩展真实运行中
四模式、停止替换/冲突、Agent返回图和文件JDBC接管的完整混合长稳。

## 2026-12-02 版本化拓扑身份与公开持久事务链

新增消息身份矩阵88项：同名future连续replace/remove/add/replace，修订0至4，
代际0至3及四个不同UUID；逐入口拒绝错误run、scope、iteration、generation、
owner、attempt UUID/次数/创建修订的started、三类等待、完成/失败、重试/到期、
停止、任务元数据和释放消息。错误消息不改变结果/ready/当前快照；无关原在飞
attempt即使创建于旧结构修订仍能正常完成。SDK历史结算权限沿原专属合同，
不把它与普通当前节点消息权限合并。

公开JDBC链新增3场景：四planner和四事件gate保护future，replace/remove/add/
replace每次提交前阻塞存储，句柄继续展示原已确认修订、身份、退休记录及额度，
确认后在等待点暂停并换引擎。第三次事务分别正常、提交前异常、提交后异常；
UNKNOWN_COMMIT后恢复原计划，不重跑已提交planner，不提前启动新工厂。最终
只有代际3执行一次；retired保留0/1/2、声明序11、累计准入12、结构成本4。删除
也消耗结构处理成本，但不增加实例、不退回原额度。首轮按实例数猜结构成本的
3个夹具失败保留，核对原GraphEvolutionPolicy与现有计量合同后修正断言。

公开初始拓扑对照发现真实缺陷：启用演进图通过，纯静态WAIT图在跨引擎接管后
UUID变化。原owner对静态图使用无拓扑组件格式，恢复时重新随机生成身份。现
owner检查点总是保存现有拓扑身份，包括修订0；不更改原SQL或引入第二套恢复。
旧组件静态格式仍兼容，历史档案未保存过的UUID无法倒推，不声称能够还原。

NodeVersion仅保留UUID、声明序和代际，删除工厂/节点定义引用。原协调器保留
活动图定义，原NodeSnapshotIndex共享不可变身份映射，不再复制每节点记录和
映射；公开快照仍只包含原纯数据GraphPlan与节点状态。固定旧JAR的三独立JVM
初始化/首次query基线已采集，所有工厂调用0；新候选成本需另测，不外推生产容量。

修正一个Vavr Option方法和一个内部Tombstone测试签名导致的编译失败后，188项
专项通过，含公开两次初始接管、四次修订/故障链和旧检查点校验。失败原件均
保留，相邻恢复/引用释放、真实JAR及性能对照继续；T13-07仍进行中，完整目标
和最终资格尚未完成。不能把这188项当作当前候选全库回归。

进一步对照4项中2失败：普通FanOut/Loop在孩子结束后接管只剩根拓扑，声明演进
能力的对照通过。owner现只要实际物化过子scope，就复用scopeHistory保存完整
身份；单scope静态运行继续保留原轻量owner字段。修复34相关、当前JDK17专项192
和重建host-versions真实JAR21通过。前一候选相邻516已通过，但发生于第二修复前。

当前候选扩大恢复425中1错误位于原停止测试夹具：recoverStop查询已登记时，新
owner的planner尚未创建，夹具取到旧owner已关闭Context，元数据CAS报CLOSED。
现等待并按实际ownerEpoch选择Context，保留全部原worker/停止/不重复执行断言；
失败原件保留，当前扩大回归v2的425项全部通过。新增公开在飞代际两项：原SDK
确认停止后保留旧future，新代际与无关原attempt仍在飞时投递旧成功/异常及元数据
请求，旧通道明确拒绝，当前节点继续等待；无关原修订正常完成，最终只取新42。
连同原停止/排队撤回及88消息矩阵共107通过，不用终态不可变结果代替在飞验证。

新旧固定JAR分别三独立JVM、每格15样本的完整360样本核验通过。1024节点普通
初始化分配中位数708424降为618168字节，含首次query从848320降为758064字节，
分别减少约12.7%/10.6%；对应CPU中位数297670降为290150ns、332940降为330270ns。
全部min/median/max和原样本保留，不外推生产容量，也不代表P10引入前的静态成本。
C07-01至07已进入正式逐项清单，decision仍pending；最终全库/全部JAR与逐条退出
尚待进行，完整目标和最终资格保持未完成。

本批18报告逐件核验179原件/64 XML，校验真实测试计数及全部摘要；JDK17专项、
JDK21扩大恢复v2、host-versions JAR及在飞迟到4批与当前生产/POM一致，性能
候选JAR与该消费者实际制品摘要相等。C07映射方法均存在，但方法存在不等于
语义退出；当前审查只确认分层证据和候选来源，verified_task_ids为空，T13-07
保持进行中。下一批收齐同候选完整回归与所有JAR，并逐条复核C07及前序合同。

## 2026-12-02 新图段/自身重写完整合同与混合导出

新增RuntimeGraphContinuationContractTest48项：两模式/两政策/0、1、7节点的12项
核分支汇合、显式参数、私有结果隔离、投影、原runId、post先于新工厂及原后继；
4项同scope活动兄弟对照确认tail拒绝而局部rewrite可完成；32项精确两次/超出
一次核统一操作、节点、文档字节以及段数或重写深度。正常WRITE及SDK结束事实
仍沿上一批39/32专项，不用节点SUCCEEDED替代外部结束证明。

新增DurableGraphContinuationBudgetTest12项，用公开JDBC和两引擎，连续接纳两段
并在第二次事件等待保存，恢复后原等待UUID、显式参数、操作/节点/边/文档/段数/
重写计数保持，旧epoch拒绝，原规划与等待不重跑；第三次请求仍按原额度LIMIT，
两种RETURN_OUTCOME层均不得吞硬失败。原三入口生命周期矩阵从24扩为三种生成
图模式72项；pre、execute/post失败、流水线中间控制、post控制和取消晚到的断言
保留。早期48专项有4失败4错误：字节夹具先碰回执上限、快照尚未发布时直接get；
修正隔离条件后48和扩展132项通过，没有为这些夹具问题修改生产代码。

逐条审查又确认两条生产缺陷，分别保留原公开红例。第一条3项全部失败：tail
按名为graphEvolution的输出字段展开所有回执，错误丢掉子图/自重写组合节点，
普通同名业务字符串还会使运行失败。现仅接受原owner操作账本中相同scope/节点、
确切成功attempt、已接纳且COMPLETED、回执完全相等的真实CONTINUE操作；普通
字段和伪造CONTINUE回执不取得控制语义，混合子图/rewrite保留自己的输出边界。

第二条命名空间4项中3项失败：旧段节点与新段同名时，最终值42可能按旧段声明
顺序被7覆盖，异名时还混入旧段导出。现遇到真实后续段时采用其完整最终outputs
和result，禁止按字符串键混合不同图段；源请求自己的标识仍保留，旧节点/attempt
事实仍在原索引。四项覆盖同名/异名与源声明前/后；公开持久及实际JAR另覆盖最易
覆盖的声明顺序。普通嵌套子图和自身重写仍保留组合节点包装，不能因这个修复被
当作tail。新增内存混合5、命名空间4、公开恢复6及实际JAR6；所有任务均来自原
显式允许的注册表，没有新增引擎或私有依赖。

Owner冷恢复正反档案再加UNKNOWN旧效果变体，JDBC往返后必须STATE且不泄漏预检
资源；双JDK当前Owner各307通过。v2完整库启动后这项仅增加测试断言，生产未改；
最终完整候选将包括该最新测试来源，不把旧Source Snapshot冒称当前断言已运行。

完整回归首轮因新混合导出缺陷而主动结束两个本轮Maven组，各89部分测试/退出143；
v2因命名空间缺陷切换候选，各1335部分测试/退出143，原件全部保留，均不称完整
或通过。完整回归启动早于验收用例收齐导致额外重跑，后续先跑完已识别的专项
和JAR再冻结最终候选。当前完整任务审查定义在progress/evolution-acceptance.json
的C06-01至08，当时decision为pending；最终逐项裁定见下文，完整目标和最终资格未完成。

冻结v3候选的JDK17完整3192全部通过，JDK21完整3192有1错误：原历史SDK停止
恢复夹具read_full在节点RETRY_WAIT、Actor额度已释放时直接假定有recoveryView，
而工作者可能仍在退出。NoSuchElementException出现在夹具构造损坏反例之前。
修正为等实际checkpoint出现该视图再执行全部原损坏拒绝断言，不将节点状态或
资源计数等同SDK结束；没有修改生产或放宽断言。当前Owner307在双JDK复验通过，
JDK21完整v4的3192项也全部通过。最终同生产双JDK完整各3192与真实JAR136通过，
审计使用最新Owner307补足JDK17旧夹具来源，不把原JDK21错误完整报告更名为成功。

C06-01至08人工审查和1161原件、当前生产/POM、精确方法、48/72/39/12/32/5/4/6/
307/50矩阵及三类JAR摘要核验通过；T13-05依赖已退出，本项剩余0，同时重验C03/
04/05。另核本轮24批2441原件/1195XML的摘要、真实计数和失败/部分分类。T13-06
已退出，原件见evolution-continuation-exit-audit及evolution-continuation-originals-audit。
任务转入T13-07版本化拓扑；后续T13-07至24和最终覆盖率/性能/真实60分钟长稳/
独立交付全部保留，full_objective_complete和final_qualification_passed仍为false。

## 2026-12-02 新图段的SDK效果边界与恢复

按设计5.2复现两条缺陷。公开API反例8项全部失败：旧节点局部超时或旧子scope
结束后，未结束的SDK仍在运行，原canContinueWithGraph仅看节点终态却允许新段
执行。另一个经实际JDBC往返的Owner反例在307项中失败1项：已接纳图段的档案
恢复时没有核旧段仍有未结束SDK，能够接受相互矛盾的效果/结构事实。

修复沿用原JobActor、效果历史和NodeSnapshotIndex，不新增引擎或依赖。在首次
提案及编译/授权返回后的接纳处均复核来源scope及后代；不同scope中的独立兄弟
不受影响。效果已结束使用settled判断，不能套用停止替换的confirmed合同：
正常完成的WRITE虽有真实写效果，仍可进入下一图段。SDK未结束、旧格式未知
效果或失败同步写入未有充分证明时保守拒绝，原因STOP_NOT_CONFIRMED；普通
RETURN_OUTCOME可得到REJECTED回执，默认政策使源节点失败，新工厂零调用。
成功尝试的最终worker记账可能晚于owner消息，按精确节点代际/attempt UUID及
序号识别成功；后一次重试的成功不能替旧尝试证明效果结束。owner epoch变化
不改变同一次逻辑执行的身份。SDK completed事实始终必须单独满足。

冷恢复对仍在执行的已接纳CONTINUE操作复核原scope效果，排除该操作接纳的
新scope及后代，允许新段自身有活动SDK。正反档案都经过JdbcRunStore往返；
新校验失败须STATE并完整释放预检资源。该测试只做冷恢复预检，不将其称为
跨进程强杀。公开接管测试另用submitDurable/suspend/resume与两个引擎，核
旧事件拒绝、epoch变化、原SDK事实/intent不改写、不重发SDK、不调用停止查询、
段预算以及数据库终态；新图参数为空，不透传父私有参数。

本批测试：RuntimeGraphSegmentBoundaryTest39项，其中24项直接/已结束子scope
×READ/WRITE×两政策×pending/ack/completed，12项成功重试×相同效果/政策/结束
状态，2项正常同步WRITE各连续12次运行，1项独立兄弟SDK对照；公开持久矩阵
32项另含同步完成。实际JAR消费者8项覆盖READ/WRITE×pending/completed×两政策。
重建binary/sources/Javadoc后的host-versions完整消费者130项通过。当前Owner307
在JDK17独立批次全部通过，JDK21的Owner307加内存39共346全部通过。JDK17相邻
19类690项中1项为旧清理夹具失败，其余通过；当前Owner独立批次补足该类验证，
不改写690批次结论。原件审计核146文件/56XML的摘要、计数和成功/失败分类；
当前生产/POM、精确测试源码及39/32/307/8矩阵一致，实际三类JAR摘要也一致。
审计没有verified_task_ids，不裁定本任务或完整目标完成。

原始失败均保留：两次夹具编译失败（Optional/API误用）、恢复红例307中1失败、
修复后366中1失败（正例预检资源未清理，拒绝断言已通过），以及选择器预检和
vavr Option误用的0测试批次。evolution-tail-accepted-recovery-fixed因重复--test
参数实际只跑公开持久32项，不能用其名称宣称Owner反例修复。新的独立复验批次
不覆盖这些原件。旧双JDK全库各2997只代表T13-05候选，不代表本次生产修改。

本批不裁定T13-06退出：完整0/1/N、活动兄弟、连续段/自重写额度、投影、关闭/
取消/期限及持久组合仍需逐项审查；最终全量、覆盖率/性能、真实60分钟动态图
长稳和独立交付继续属于完整目标，不以本批局部测试代替。

## 2026-12-02 子图失败政策、输出合同与准入

按设计5.1发现并修复四条实际缺陷：RETURN_OUTCOME清除预算/权限等硬失败；
已接纳操作丢失具体失败原因；输出字节超限误分为INPUT_CONTRACT并返回成功；
整图必需参数绑定未在子图准入前校验。另补接纳前可修正拒绝的错误回执路径，
该路径原先跳过父输出schema和最终字节校验。没有新增引擎或更改公开依赖。

原ExecutionActors仍负责控制/准入/等待及回执；EvolutionOperations统一实时和
持久失败分类。普通执行失败仍可返回空私有结果的EXECUTION_FAILED回执；LIMIT、
FORBIDDEN_CAPABILITY、DISABLED、取消/期限、存储不确定和失效attempt不能变成
成功源节点。已接纳外层操作保留内层LIMIT等具体原因，JDBC恢复不降为普通失败。
图级schema与全图必需parameter绑定在实例/结构接纳前检查；非法候选工厂零调用。
回执字节及绑定后的最终output/result分别检查，PATCH输出超限不切换原拓扑。

新增RuntimeEvolutionFailureContractTest共49项：四模式提案预算/授权拒绝，三模式
回执超限、schema拒绝、全图绑定缺参、普通执行失败、嵌套硬失败、显式冻结参数与
祖先隔离/结果投影，四模式父输出超限及累计操作额度；另有三模式×两种失败政策×
取消/close/总deadline共18个已接纳异步晚到场景。新增PreAdmissionOutcome六项
验证错误回执仍受父输出schema与字节限制。新增16项已接纳硬失败的实际JDBC两次
owner往返，核具体原因、原source/admission、失败回执和不可伪装成功。

Agent单计划FanOut改用FAIL_FAST，硬失败直接传播GraphEvolutionException原因；
可修正拒绝和普通执行错误仍经原after.plan。原授权/额度测试现在核具体Reason，
不再期待错误回执再包装出的Agent异常。已启用图计划的定义hash因此变化，未启用
图计划的固定hash保持；版本迁移边界见GRAPH-EVOLUTION-BUDGET。

失败原件保留：首轮及v2夹具各0测试；17项中14项揭示原失败政策/schema/字节缺陷；
55项中2项揭示Agent COLLECT_ALL丢失根因；626项中4项是旧历史SDK夹具等待超时
子图父节点SUCCEEDED，现按设计核TIMED_OUT，原SDK历史与弱引用/容量断言保留；
缺参49项中3项、接纳前输出6项全部失败，分别修复后另批。JDK21相邻629项通过，
包含Owner306及公开持久动态图69；随后接纳前输出路径改动由最终JDK17专项149
验证。真实JDK17重建binary/sources/Javadoc，host-versions完整消费者122全部通过，
其中新增三模式×四类失败12项明确核从JAR加载、硬失败/普通回执及全局资源归零。

随后新增DurableEvolutionFailurePolicyTest，使用真实JdbcRunStore和公开
submitDurable/suspend/resume，三模式×两失败政策×普通失败/输出字节/实际累计
操作额度/真实撤权共24项。新引擎保持原等待UUID/attempt，epoch升2，旧事件拒绝；
等待前后显式参数仍为seed=42，没有父private.parent，已提交规划器/等待不重跑。
原提案字节/接纳次数不重置，恢复后仅执行剩余节点一次；普通失败仅RETURN_OUTCOME
允许成功错误回执，其它硬失败必须FAILED，数据库终态/公开操作原因一致。此为
同JVM两次引擎生命周期，不称为跨进程强杀，不代替原强杀专项。

另补RuntimeEvolutionOutputSchemaTest12项，三模式/两政策下核父schema成功及
失败，必须先实际执行子图一次，之后才能决定源节点/后继；已完成操作的回执不因
父schema失败而删除。RuntimeEvolutionNestedAdmissionTest4项在内层真实触发
祖先深度或累计节点上限，两个RETURN_OUTCOME都不能清除LIMIT，新叶工厂零调用。
JDK21公开恢复24、JDK17补充40和JDK21补充16全部通过，未改生产代码或依赖。

C05-01至08已逐条核实现与实际断言，decision仍pending，等待当前双JDK全量原件。
采集限时误设900秒，低于旧同范围20:44；仅结束本轮两个Maven组，退出143，已完成
JDK17的804及JDK21的1361部分原件保存，不声明全库通过。新独立批次将上限设为
2400秒完整复验，测试期间保持生产源码不变。后续按依赖推进T13-06至24，最终
覆盖率/性能、真实60分钟长稳和独立交付仍必需；旧2838和110不代表新候选。

v2双JDK完整各2997项均有1失败，唯一失败是原RuntimeEvolutionAdmissionDeadlineTest
仍期待RETURN_OUTCOME把排队到期变成成功错误回执。按本轮硬期限合同更正为两种
政策都失败、后继不得执行，并增加源节点FAILED及公开操作DEADLINE断言；编译器
继续阻塞/新工厂零调用和后续已接纳操作不重算准入期限的断言保留。修正后JDK21
原期限/早期输出/失败合同60专项全部通过，只有测试变化。v3按同一生产候选重新
执行双JDK完整库，不以更正后局部通过覆盖v2的失败结论。

最终v3双JDK完整库各2997全部通过，零失败/错误/跳过。相对v2两个源码快照都只有
RuntimeEvolutionAdmissionDeadlineTest变化，生产/POM与测试清单不变；全部21
测试批次2803原件/1380XML摘要及总数核验一致。evolution-subgraph-exit-audit
逐项核C05-01至08，同时重验C03/04，1125当前原件/精确方法/矩阵与三类JAR通过。
T13-05剩余为0并裁定已验证，130/149已验证；测试进程全部结束。下一步T13-06
按正式计划先实测tail接续未结束SDK的边界，完整目标和最终资格仍为未完成。

## 2026-12-02 三入口生命周期及真实JAR退出

新增RuntimeEvolutionEntryLifecycleTest三入口×八场景24项，核pre/execute/post、
流水线中途控制、post产生计划及取消后迟到；每项使用单worker/单物化额度。新工厂
只能在post成功后进入，中途控制不能先调用下一工厂；失败或取消不产生演进账本，
原生命周期和资源归零有实际断言。首次0测试为夹具误用Vavr Option及异步统计方法，
修正后JDK17的24项和JDK21相邻108全部通过。

新增实际JAR消费者三入口×四模式12项，各按运行参数执行1/3/9生成节点，共36次。
类加载来源为已安装JAR，post先于生成工厂，PATCH原未来任务零调用，所有结果和
单worker/单物化资源检查通过。重建binary/sources/Javadoc，host-versions完整
消费者110全部通过。未改变生产代码或依赖，不沿用旧JAR测试数代替新消费者。

C04-01至04逐条审查后，1119原始归档及生产/POM、相应JDK的精确方法源码与24/12
矩阵数量核验通过；缺少JDK17补充、重复批次、虚构25项三个负向输入均拒绝。
原完整库各2838不包含新矩阵，补充证据按JDK绑定，未把不同测试数相加为完成度。
T13-03已退出，T13-04剩余为0并独立验收；129/149已验证，完整目标仍active。
本轮新增十批测试105原始文件/42XML、两份冻结的验收映射/核验器和最后三个
构建/安装JAR摘要再次核对一致；全部测试进程结束，进度页内网HTTP200。

## 2026-12-02 生成历史停止绑定及容量验收

新增Owner四场景READ/WRITE×确认/UNKNOWN：FanOut一个孩子运行中生成SDK子图并
超时退出，另一孩子继续等待。旧生成scope已结束，根keeper和控制父仍活动；先保存
原SDK意图与未确认效果，再恢复确切绑定。修改当前任务状态后，停止查询仍收到
原attempt及原意图，未使用当前覆盖值假装原调用输入。完整definitions在预检后已
释放，探针只保留TaskBinding与运行时TaskCheckpointView的弱引用。

UNKNOWN后绑定/视图仍存活，原目标已取消不能再次停止，下一Owner不自动重发旧SDK；
根终态后这些引用可回收。STOPPED_NO_EFFECT后在根keeper继续等待时两类引用可
回收；原effect local/bindings/recoveryView纯数据仍逐字段相等，resolvedEpoch=2，
下一Owner不重建已确认绑定、不重跑旧规划器/SDK或停止查询。保留的recoveryView是
冻结意图证据，与已经释放的运行时TaskCheckpointView对象分开，不删除历史换GC。

首次0测试编译失败；v2的306中4错误为已释放definitions的夹具探针；v3的306中4
超时为活动纯控制器缺少ResumableTaskFactory。修正夹具后306全部通过。随后设置
maxAttemptsPerRun=7/maxRetainedAttemptRecords=8，当前同667文件候选JDK17 Owner306
和JDK21相邻394全部通过，无失败/错误/跳过，测试进程结束。确认/UNKNOWN分别保持
7+1、6+1逻辑/恢复记录，根终态后全局资源归零；每场景原规划器/SDK/停止查询各
一次。没有生产变更；旧2838全库/JAR98对应相同生产，未包含本次新增测试。

同时对T13-03完成C03-01至07逐项退出审计，见RUNTIME-GRAPH-EVOLUTION-ACCEPTANCE。
已读实现及精确断言覆盖原待做的scope/region隔离、策略收窄、预算竞争和统一分类。
核当前生产/POM及映射测试与双JDK全库/JAR候选一致，1093原件摘要通过；局部Owner
报告及虚构方法两个负向输入均被拒绝。该项依赖T13-02已退出，独立裁定T13-03已验证。
其余控制/持久/归档与最终资格继续，完整目标仍active。

## 2026-12-02 结束重写子树与活动租约的复杂历史

新增GraphEvolutionMixedRetentionTest，使用公开submitDurable/suspend/resume和文件
JdbcRunStore，普通任务/Agent、显式hold/region、patch/release交叉为8个流程。
运行时返回外层新图，包含独立keeper、controller、target和可继续演进的nested节点；
nested从本次配置remaining=3生成三个新代际的图，逐次REWRITE_SELF，最后等待事件。
完成最内层等待后，三个生成scope退出，但keeper、controller的目标hold仍存活。

第一轮保存已结束scope历史与effectHistory；第二个引擎接管后核原expiresAt不变、
新lease/ownerEpoch=2、旧lease释放为false和旧事件WRONG_IDENTITY。已完成nested
四次调用、规划器一次/模型一轮保持，不重问已确认模型或重跑结束节点；原document
字节/已接纳次数不重置。活动纯controller按原REPLAY_SAFE合同在接管时重放一次。
使用当前hold原子替换target（新代际）或释放hold执行原target，两条路径均进入等待。
第三个引擎接管保持target的waitId/attempt UUID，ownerEpoch=3；controller已完成，
不会再次执行。完成target和keeper后，普通任务显式读取GraphEvolutionResult接回，
Agent第二轮验证COMPLETED反馈后finish，并核两轮累计10 token/零预留。

终态只保留根scope，controls/waits/active/pending为空；结束scope历史和原效果档案
仍保留。逐页ACK后原RunArchive完整StoredRun往返，再每页最多3行退休直到永久墓碑，
期间规划器、模型、已完成节点没有额外调用。本测试不向归档或checkpoint塞执行闭包。

首次夹具类型名错误导致0测试；第二次8中4失败/4错误来自未显式接回子图结果与
错误要求终态没有根scope；第三次8错误来自字段名activations（正式格式为active）。
三份原件保留；修正后JDK17的8项全部通过。JDK21相邻90中1结束超时；加入诊断的
8项复验通过后又以12次重复区域释放扩为20，再现1超时。诊断在第三owner接受两个
信号后捕获controller仍为ASYNC_WAIT：region的target独立，不依赖controller，
释放屏障后它先等待不能证明controller已确认完成。夹具提前暂停，第三owner合法
重放该PURE控制器，但夹具没有完成新Future。现于第二owner暂停前明确等待公开
节点状态controller=SUCCEEDED，不提高8秒期限。当前同667文件候选JDK17的20项和
JDK21相邻102项全部通过，无失败/错误/跳过，测试进程结束。九批57原始文件和18XML
的摘要/总数、两份最终候选及当前源码核验一致。相对09fa9059全库候选，只有新增本
测试文件，无任何现存源码变化；未重新构建相同生产JAR。失败原件均保留。
前述2838全库仍只代表新增测试之前
的清单；复杂SDK停止/对账绑定释放、旧格式
与最终覆盖率/性能/真实60分钟长稳/独立交付仍待，不晋级T13-21或整体目标。

收尾检查发现en0内网地址再次由127.0.0.1变为127.0.0.1，原监听进程仍在
但旧地址HTTP超时。仅结束本项目原服务PID29039，配置改绑当前内网IP并启动PID1940；
实际地址为http://127.0.0.1:8782/PROJECT_TODO.html，网络专项7项全部通过；
未在另一台机器实测。原旧地址超时不能由进程仍在LISTEN代替HTTP可用性证明。

## 2026-12-02 恢复移交容器释放已结束执行图

源码09fa9059修复恢复状态的引用所有权：JobActor原先复制Recovery的scopes、controls、
activations及等待/重试状态，但Submission和guardian继续持有原容器。即使生成scope
已经结束，其旧Scope/ChildControl/Activation仍能经Recovery到达执行图和TaskBinding，
导致纯历史查询之外还保留可执行工厂闭包。

新增四模式弱引用测试，先证明活动图/绑定仍有强拥有者，再完成原等待。EXECUTE_SUBGRAPH
及REWRITE_SELF让根keeper继续等待，确认活动scope只有根、已结束子scope的纯历史
仍在；PATCH及CONTINUE保留终态提交和结果。四模式执行图GC均失败，Owner302中4项
失败原件固定。新Owner复制全部需要状态后，清空原Recovery容器的引用，302项复验
全部通过，含执行图/绑定可回收及原恢复容器各Map清空。

清理只发生在实际Owner构造完成状态移交之后，不发生于恢复预检或claim之前；不关闭
已经移交的等待/资源租约，不删除新Owner的历史停止绑定、原SDK意图、效果档案或
累计预算。Recovery对象仍存在以保留restoring语义，存储格式和公开API不变。
原父/叶任务各调用一次，已结束图回收不需要重新运行规划器，也不删除NodeSnapshot
和scope来源、代际等纯数据。

源码09fa9059同666文件候选的host-versions真实JAR98、JDK17/21全库各2838全部
通过，无失败/错误/跳过，测试会话结束；已重建binary/sources/Javadoc。AST完整清单
包含269个测试源码、264个测试类、1428个声明方法，均在两份全库XML中实际出现。
清单核验器已拒绝局部Owner报告与缺失源码的负向输入。新批次1101原始归档/545XML、
红绿仅ExecutionActors.java变化（测试未改）、四模式GC、两种JDK的48强杀/8终态
标记及三个构建/安装JAR摘要核验一致，见evolution-recovery-handoff-verification。
采集开始于提交前，部分报告commit仍记录621b43fb；完整源码摘要与09fa9059当前一致。
旧归档退休56/568/98批次属于源码e52c28ea，不作为本次修复证据。完整T13-21、
复杂hold/租约owner/混合树、
旧合同迁移及最终性能/长稳/独立交付继续，不以四个GC反例退出整项任务。

## 2026-12-02 动态正文归档与维护强杀

源码e52c28ea新增GraphEvolutionRetentionTest及证据核验器，并扩展真实JAR消费者。
生产归档仍使用原JdbcRunStore/RunArchive，不引入第二份存储或运行时。普通任务按
本次参数生成三节点链；Agent模型返回六节点图，三个工具适配节点分别接普通节点，
通过原ToolRegistry调用宿主READ_ONLY工具，再由下一轮模型读取计划结果并结束。
工具适配节点本身产生FanOut控制，必须放在合法的图节点位置，不能在流水线中部
申请控制后继续执行其它任务。Agent运行保留7/8个真实scope，包含两轮模型、计划
入口、三个工具子scope及按模式创建的生成scope。

8个端到端场景先验证等待/未ACK终态不能归档，实际信号完成后逐页ACK，再核完整
StoredRun往返、原根GraphReference、冻结document/patch及proposal/content hash、
binding manifest、scope初始/有效hash、活动及退役实例/代际、接纳回执、效果档案、
累计演进账本和Agent会话。Agent实际两次模型/三次工具调用，消耗10 token及6费用，
结算后token预留归零，归档/退休及PURGED后resume拒绝均不重新调用工厂、模型或工具。

48个独立子JVM覆盖四模式×普通/Agent×prepare/begin/finish×事务前/后。父进程先
保存并读回归档，子进程只执行维护；以PID/startInstant/随机nonce确认确切窗口，
强杀并等待退出，重新打开原文件库，核ACTIVE/RETIRING/PURGED及确切子行删除数。
终态场景按每页1条、强杀后按每页3条继续清理，逐页核上限；在生命周期边界尝试
旧claim/commit/reconcile/create/initial及旧/新事件，确认不会重建运行。旧已接纳
事件回DUPLICATE、新事件回TERMINAL是历史句柄合同，不将DUPLICATE误判为重新执行。

首两个0测试批次保留编译失败；首轮56中53失败/3错误来自上述事件合同、Agent的
RETURN_OUTCOME/多scope和补丁入边变化导致两个节点换代等错误断言；修正后纯叶子
56通过。工具扩展首轮56中28失败为不合法的中途FanOut流水线，改用图节点组合后
当前666文件候选JDK17的56项全部通过。误用消费者profile的预检失败亦保留；正确
host-versions下98项真实JAR全部通过，其中四模式消费者从暂停及两次接管走到实际
文件归档、分页退休和墓碑拒绝，重建binary/sources/Javadoc。当前同666文件候选的
JDK17专项56/JDK21存储、Owner checkpoint、操作/接纳账本及Agent会话扩大568全部
通过，两种JDK均包含48真实维护强杀和8完整流程；无失败/错误/跳过，测试进程结束。
九批77原件/28XML、确切标记/当前源码和三个构建/安装JAR摘要核验一致，见
`docs/evidence/evolution-retention-verification/report.json`。核验器实际拒绝旧候选及
缺少JDK21的证据，不跨旧批次相加为完成度。

内网服务复验发现本机IP已变化，旧地址不能绑定且HTTP超时；配置改为新内网IP后，
重启本项目旧服务PID81792，新PID29039监听127.0.0.1:8782。首次复验启动过早
发生Connection refused，另批等待就绪后七项全部通过；两份失败原件保留。本机
验证不宣称已经在另一台机器实测。

本批仅证明真实动态图终态的归档退休及维护事务强杀。复杂hold/租约owner、嵌套混合
树、结束scope/绑定闭包与效果档案容量仍须继续；未知写停止/对账不因归档成功而
视为解决。文件库在引擎/维护生命周期内保留连接，不证明逐笔关闭H2的既有风险消除。
T13-21保持进行中，依赖及最终双JDK全库/覆盖率/性能/60分钟长稳/独立交付尚未退出。

## 2026-12-02 四模式结构与Agent图计划真实强杀

本批源码4e3a5ac9新增GraphEvolutionCrashTest、AgentGraphCrashTest与跨JVM合同
回归。首个结构候选50中8失败/42错误来自夹具的脱敏toString窗口及超限outbox
页，改为结构化NODE_STATE和128条分页后50全部通过。最终夹具逐叶核对确切
PURE重放次数，只有结果未确认、原body已进入或子图末叶合并前才允许重放；
原规划器只在PROPOSED未提交时重跑，冻结后不重跑。PATCH的派发可与结构同
事务、APPLIED同时完成回执，不能要求不存在的独立子图合并窗口。

Agent首轮40中1失败/29错误，生成叶子补显式ResumableTaskFactory并增加接管
前诊断后40中24失败均定位到原图hash比对。独立JVM重建相同Agent定义会产生
不同model配置摘要：modelContract把Map.of的随机迭代序保留到graphPlans的
LinkedHashMap，配置摘要保留顺序，导致根定义hash变化。现以TreeMap固定该
合同键序并显式排序scope，图声明顺序及通用hash算法不变。六个独立JVM与
直接合同键序验证已有19专项通过；旧随机摘要不能被静默重新绑定或跳过
GraphReference校验，旧定义版本兼容仍由T13-19整体验收。

修复后Agent48中3失败：PATCH两个不存在的独立合并窗口，另一个after.plan
窗口未到达。另保留H2 2.4.240逐笔关闭文件库的关闭压缩AssertionError原trace/
数据库；该trace并非另一缺失窗口的直接因果证明。最终Agent夹具沿用既有
DurableAgentCrashTest的每个引擎生命周期保留连接，未关闭压缩或改变驱动。
该连接生命周期下46项强杀全部通过，不裁定逐笔关闭生命周期成功。

模型响应先保存独立供应商账本，再在本地响应保存/计划冻结/结构接纳、三种
子图合并、反馈状态及after.plan完成前后真实强杀。未保存响应只查询原键，
已保存响应不重问，下一轮模型检查真实图反馈，费用/token及一次接纳保持。
当前同665文件候选JDK17 Agent/Owner扩大803、JDK21结构及相关138、JDK21 Agent
及确定性48、宿主真实JAR98全部通过，无失败/错误/跳过。两种JDK均包含46个
Agent真实强杀；当前结构50在JDK21通过，JDK17先前50属于后续严格断言前候选。
14批174原件/69XML、最终源码与最后构建/安装三个JAR摘要一致，八项核验通过，
测试会话均已结束。详见`docs/evidence/evolution-plan-crash-verification/report.json`。

旧构建六个独立JVM产生四种definitionHash的直接负向观测亦固定归档。本批不
退出T13-18/19/20/22；复杂嵌套及Agent退役历史树、旧合同兼容/迁移、权限与
取消接管相邻强杀、动态正文归档退休和最终双JDK全库/覆盖率/性能/60分钟长稳/
独立交付继续。H2逐笔关闭的风险不以保留连接生命周期的通过结果裁定消除。

## 2026-12-02 原进程停止强杀与首次提交竞争

源码593ebed0只新增OrdinaryStopCrashTest和OrdinaryStopCommitRaceTest；生产代码
仍为e4aed1d3。真实子JVM16项覆盖首次STOP意图、查询准入、查询进入及最终确认
提交前后，读/写各验，另两项SDK已经写入但响应未返回。每项通过公开引擎和
两个独立H2文件库执行；PID/startInstant/nonce与实际强杀等待凭证交叉核验，
第三owner保持原目标/TTL/预算、不重发业务SDK，已确认目标不重查，旧epoch写
被围栏；已发生效果时拒绝替换。首次意图前强杀先走原在飞恢复对账，再核原
历史执行，不能因为原进程死亡而跳过效果检查。

首次公开提交竞争32项覆盖STOPPING与CONFIRMED，包含读/写的写前失败、落盘
响应丢失、超时迟到、取消/暂停/TTL/总期限、执行前撤权、预算不足及提交期间
SDK正常返回。正常读可替换，正常写保留效果拒绝；暂停与不确定提交的接管不
重发SDK且保持deadline。首批16/32专项通过，最终同662文件双JDK相关各513及
宿主真实JAR98全部通过，无失败/错误/跳过。九批118原件、47XML/JDK、当前源码
和最后构建/安装三个JAR摘要核验七项通过；全部测试会话结束。报告：
`docs/evidence/evolution-ordinary-stop-crash-verification/report.json`。

0测试编译错误、首轮14中2失败/2错误及修正14中2失败原件保留，均为夹具接口/
可选预算/非commit窗口修订和原历史查询预期修正。前一JDK17全库2632仅比本
候选少这两个测试类，不冒称当前双JDK全库。普通STOP复杂混合树、设计15.4的
四模式结构及Agent响应/会话强杀、动态图归档退休和最终资格继续，任务不晋级。

## 2026-12-02 首次持久STOP与普通混合目标

源码e4aed1d3开放公开首次持久STOP。整批准入先核全部当前/历史目标，缺合同或
已观察正常写时不取消健康目标。ISSUED走原DispatchGate原子撤回；已领取且原栈
未退者须具备整条流水线ExecutionStopRecoveryTaskFactory合同。签发先退休重放
元数据和冻结原视图，Actor/SDK及控制任务的物理取消等待原StoreCommit确认，
使初份STOP_REQUESTED帧能够直接恢复，原业务任务不留在普通active重放表。

Hold9分别保存stopPending、dispatchPending和stopProofs；恢复同时保留两张待确认
表，撤回目标由原REVOKED事实形成独立证明，在飞目标走原预算/worker/恢复合同。
旧已解决普通STOP证明继续接受原格式7/8，未解决普通撤回不能降版。六个公开
响应丢失场景覆盖读/写、混合未领取WRITE、嵌套FanOut后代及两次Engine接管；
原TTL/issue/预算不重置，旧查询迟到与PENDING不提前替换，原物理worker实际退出
后才归还其资源。另两例分别阻塞首次STOPPING及CONFIRMED提交，确认前取消/
回执/替代工厂均不提前。四种整批拒绝和真实JAR持久读/写消费者已有证据。

同660文件最终候选：JDK17全库2632、JDK21相关465、默认与host-versions真实
JAR各98全部通过，无失败/错误/跳过。先前JDK21全库2630属于旧格式兼容修复
前候选，明确隔离HoldCheckpoint和MixedStopCheckpointTest两文件差异，不能
称当前双JDK全库。十九批1349原件、654份XML/JDK及源码、最后构建/安装三个
JAR摘要核验一致，六项完整性检查通过。所有失败原件保留，测试会话已结束。
报告：`docs/evidence/evolution-ordinary-stop-verification/report.json`。

T13-18/19/22保持进行中。首次写前失败/取消/暂停/TTL/权限/预算及提交期间正常
写完成竞争矩阵、STOP/查询/确认真正强杀、Agent复杂历史树、归档退休和最终
同候选双JDK/覆盖率/性能/真实60分钟长稳/独立交付继续，不以此批关闭完整目标。

## 2026-12-02 普通STOP整次执行恢复

源码6e30d184新增ExecutionStopRecoveryTaskFactory，扩展原停止恢复路径。整条
流水线均声明后，Target2/证明3/效果档案4/Hold8保存原未退出事实，跨owner以独立
证明确认，不能把SDK取消、新epoch或资源归还改称原执行已经退出。旧SDK合同、
混合流水线及已观察正常写保持原限制，新执行证明与未领取撤回证明可共存。

STOPPING冻结无SDK视图；SDK已登记时保留原意图，原任务在停止前更新自身状态
可刷新尚未签发的采样，其它尝试覆盖与两次接管不能改变冻结意图。历史停止的
纯校验移到原worker，阻塞后取消/到期/校验失败均不能进入SDK或提前占其许可。
原TTL、STOP预算、StoreCommit和WorkScope继续使用。三个Owner阻塞场景覆盖读/写
SDK已ack但原方法未返回、同步未登记写、两次JDBC接管、降级工厂资源前拒绝、
旧查询迟到及PENDING后原worker真正退出再确认，三个真实JAR消费者覆盖公开合同。

22/49/344/347分层样本通过，初次JDK21全库2613通过。随后混合证明11中2个DATA
反例修复，最终658文件候选JDK17扩大462、默认与host-versions真实JAR各96通过。
JDK21全库属于混合修复前候选，仅HoldCheckpoint与混合测试两文件不同，本轮不
声称当前双JDK全库。十四批702原件、336份XML及JDK、源码和最后构建/安装的
三个JAR已核验，五项完整性检查通过；全部失败原件保留，测试会话结束。报告：
`docs/evidence/evolution-execution-stop-verification/report.json`。

T13-18/19继续进行中。公开持久首次STOP签发门禁仍在；普通STOP内部混合排队
撤回、完整批次准入/取消意图提交、新增真实强杀窗口、完整复杂组合/Agent历史树、
归档退休及最终同候选双JDK/覆盖率/性能/真实60分钟长稳/独立交付继续。

本文件记录新增P10的实际实现与证据，完整目标以设计及T13-01至24为准。
旧125项、旧交付制品和旧60分钟长稳只验证旧候选，不能裁定本轮全部完成。

## 当前实现

### 公开持久改图事务（2026-12-02追加）

四模式从公开submitDurable发起运行中新计划，原compiler使用durable校验并核宿主
checkpoint合同，原StoreCommit保存完整结构、操作、预算及outbox，新增工厂/SDK
等待原dispatchAfterCommit。普通prepare/release回执也等待确认，已具备快照合同的
入口屏障开放公开持久准入；新普通STOP仍保留本地栈未退窗口的限制。

终态原来仅收集根图FinalizingTaskFactory，八个公开反例证明生成任务预留未收尾。
现于原存储执行面根据冻结操作及完整scope历史重建所有修订的确切绑定，再走原
状态收尾/终态提交，不执行Task或SDK，不长期保留退役工厂。进一步复现消费入口
屏障后manifest无法重编译，新增操作格式3及候选格式6保存确切移除区域；旧无此
上下文的编码不变，缺失/重复/未知区域及降版在claim前拒绝。

新增公开专项69场景：四模式1/3/9节点、提交前零派发、两次Engine暂停/恢复；
写前失败/写后响应丢失与原计划恢复；恢复NONE和坏codec接纳前拒绝；普通租约/
入口屏障的prepare/release确认及原TTL/新token；生成任务收尾确认；候选与接纳
区域上下文跨接管及八类坏数据；真实Agent四模式的操作审批/反馈/两次接管和
模型/token不重扣；APPLIED提交期间的取消/暂停/总期限竞争。扩大208通过，包含
既有持久入口、原收尾、操作格式及Agent授权。源码2540a5db的同654文件候选
双JDK全库各2595、默认及host-versions真实JAR消费者各93全部通过。十九批1180
原始归档、四批最终源码及原始XML/JDK核验一致，最后构建/安装的三个JAR摘要
一致，共七项完整性检查通过，全部测试会话已结束。默认/宿主二进制及源码包内
文件内容一致，Javadoc仅800个生成时间不同，ZIP也有时间戳差异，未声称字节相同。
详见evolution-public-durable-verification/report.json；完整目标和最终资格均为false。

首次12个公开拒绝反例、夹具分页/图段边界和活动source换epoch错误、0测试编译
失败、四个入口限制反例、八个收尾反例、入口屏障重编译失败及错误类别断言均
保留，修复使用新批次。本组尚不退出T13-18/19：普通STOP围栏、复杂组合/其余
设计强杀、动态图退休及最终完整候选性能/真实60分钟长稳/独立交付仍为必需。

### 混合历史树与迟到授权隔离（2026-12-02追加）

本批在原Owner集成类增加40个场景，生产源码仍为e986f205。
四模式分别覆盖BEFORE_RECOVERY/BEFORE_APPLY的授权超时和准备取消：宿主回调
忽略中断，旧准备失败并释放其资源后，同一Engine对同runId再次resume。新owner
持有配额并等待事件时再释放旧回调，核实旧允许不追加claim、不释放新owner资源，
原规划器/任务/SDK不重跑。claim后失败保留已确认的所有权变化。

另两组四模式各覆盖允许、claim前撤权、claim时撤权。第一组包含FanOut两孩子、
各自Loop两轮与四份相同operationId但不同scope/源UUID的已完成计划；Loop仅保留
一轮结果，完整生成来源仍可恢复。两次公开Engine/JDBC接管保留四份公开回执、
原操作账本及已关闭scope；仅根活动等待换owner。第二组通过真实停止及PATCH将
FanOut/Loop父节点替换为普通任务，使旧模板不再出现在有效图；恢复仍核原两个
生成计划的权限和源身份，包含父停止导致失败但已接纳的计划。

首次275中4失败源于测试把根活动等待的owner重建也当成不可变历史；修正为
非根已关闭scope逐份相等，根活动等待明确核新epoch，原回执和账本仍严格相等。
原失败批次保留，修正275和加入退役父节点后的287全部通过。
源码be6b8482的同653文件候选双JDK全库各2526、JDK17重建真实JAR消费者89
全部通过，均无失败/错误/跳过。六批1063份成功及失败原件摘要逐一一致，四批
最终源码与当前提交相符，原始XML重算及JDK版本核验通过，最终构建/安装的
binary/sources/Javadoc三个JAR摘要一致，共六项完整性核验通过。全部测试会话
已结束；详见evolution-mixed-history-verification，不合并不同批次的测试数。

本批不新增持久提交能力，也不退出T13-18/19。真实Agent专属混合历史树、普通
STOP原本地栈未退围栏、完整公开持久结构事务、其余设计强杀/退休及最终性能/
60分钟长稳/独立交付继续执行，不把本批普通生成树推广为全部Agent场景。

### claim前动态授权及接管后复核（2026-12-02追加）

四模式公共resume红例均复现“先claim、之后才拒绝动态权限”，230中4失败。
恢复现在在原Owner完成结构/业务合同后、全局资源准入前，按原接纳档案及活动
leader收集确切源policy与冻结请求，使用原worker执行BEFORE_RECOVERY。已完成
PATCH没有活动控制也覆盖；集合去重，原预算/TTL/身份保持。新阶段禁止写入活动
控制checkpoint，Agent映射到独立同名宿主阶段。

claim确认后再经BEFORE_APPLY复核，覆盖在claim时撤权。已确认claim不回滚，失败
仅释放本次资源并保留可再次接管的数据；在途claim仍遵守UNKNOWN_COMMIT。原
owner执行前授权保留。准备期间的cancel(runId)关闭本次WorkScope和准备请求，
不把尚未取得所有权的运行伪造成数据库CANCELLED，旧句柄实例围栏继续有效。

352项扩大已通过，涵盖四模式允许后两次同Engine/JDBC接管、另一运行配额隔离、
任务/SDK不重发、四模式真实Agent模型计划的claim前拒绝，以及异常、授权超时、
忽略中断后迟到允许、关闭、worker满/排队过期和claim时撤权。首次286中1错误为
旧Agent普通首次运行测试误枚举新增恢复阶段，另有选择器/字段编译0测试原件保留。
随后增加显式准备取消及伪造保存阶段拒绝，并入原句柄与资源所有权；当前源码
e986f205的同653文件候选JDK21全库2486、JDK17扩大442、JDK21相邻359及重建真实
JAR完整89全部通过。四批源码、9批620份原始归档、最终构建/安装的binary/sources/
Javadoc三个JAR摘要一致，5项完整性检查通过；所有测试会话均已结束。失败原件
保留，本轮未跑JDK17全库，不能用本批全库替代全部新增能力的最终资格。

本阶段不退出T13-18/19：已结束/退役生成scope与固定控制混合树完整权限矩阵、
普通STOP原栈未退围栏、完整公开持久结构事务/其余设计强杀/退休及最终同候选
双JDK/性能/60分钟长稳/独立交付仍为必需。

### 未确认Actor退出的派发撤回恢复（2026-12-02追加）

原checkpoint在内部DISPATCH尚等Actor退出时拒绝导出，217中1错误固定此缺口。
现在控制5.REVOKING保存冻结patch、稳定issueId与原预留，Hold7.dispatchPending
保存原REVOKED目标和实际本地事实。仅原ISSUED原子撤回且worker/写/SDK操作为零
适用；旧Actor在PostStop清理被阻塞时，ended与actorStopped仍为false，旧运行
实际占用仍保持。新owner以独立UNCLAIMED_REVOCATION证明解决执行门，效果
档案格式3保存解决epoch，不冒充原Actor或SDK已经停止。同owner仍等待实际退出，
CLAIMED和普通STOP仍须原停止合同。

真实夹具将worker停在claim前并阻塞旧Actor的remove清理；连续两次JDBC接管保持
规划器只调用一次、旧WRITE工厂零调用、预留不重扣。授权拒绝/取消/原授权期限/
原hold TTL、无授权器、零新增节点删除与并发CAS分别覆盖。坏帧在原Owner及公共
Engine.resume两入口均在全局资源/claim前拒绝，数据库原帧和其它运行额度保持。
Owner降为3并删除效果档案不能绕过核验；混合已退出/未退出证明精确覆盖原目标。

公共Engine测试固定另一真实缺口：在dispatchAfterCommit回调里直接推进证明没有
触发持久化，322中1失败。改为初始提交确认后发送原owner的RecoveredStopReady，
在消息边界推进证明，沿原persistBoundary保存；初始REVOKING与新证明AUTHORIZING
两个StoreCommit阻塞窗口都不得提前进入下一阶段。最新专项326全部通过；全库、
JDK17扩大和真实JAR回归仍以各批实际报告为准，编译/夹具及真实失败原件完整保留。

第一次分层回归：同652文件源码的JDK17扩大391和重建JAR完整89通过，但JDK21
全库2447中1错误，不能记为全库通过。原Agent强杀恢复在等待最终结果时超时，
保存的原H2 trace显示2.4.240在每笔事务最后一条连接关闭、压缩文件时发生内部
FreeSpaceBitSet断言失败，后续提交持续IO Closing。测试现在在每个引擎生命周期
持有一条连接，各StoreCommit仍使用原真实JDBC事务。修正后Agent强杀12项通过；
原错误与两份trace固定为独立诊断批次，未提高超时或删掉效果/预算断言。

新增RevokedDispatchCrashTest在REVOKING恢复初始帧和AUTHORIZING证明帧提交前/
提交后回执未回四窗口强杀真实子JVM，再用第三owner的公共Engine.resume完成
冻结补丁。核对原REVOKED/未退出事实、解决epoch、issue/manifest、TTL、预留、
累计预算及journal/outbox；规划器只调用一次，旧WRITE工厂零调用，新代际只运行
一次。另14项覆盖两个阶段的提交前失败、写后响应丢失、超时前/后迟到提交、取消、
暂停及总期限，恢复后仍可完成同一操作。18项通过；初始编译和内部epoch夹具4失败、
重复方法编译失败均保留。源码f4afcb35的653文件候选JDK21全库2465全部通过，
JAR89通过，但同候选JDK17扩大421中1失败：AUTHORIZING提交门并不保证授权worker
已经开始，夹具立即断言已调用存在竞态。

源码fb8176c5为新强杀/竞争加入permissionEntered握手，原Owner公共提交门也明确
等待授权回调开始；仅两个测试同步文件改变，运行时代码及依赖与全库候选一致。
当前653文件候选JDK17扩大421、JDK21相邻244及重建真实JAR完整89全部通过，三批
源码与当前一致。25批1334份原始归档和最终构建/安装三个JAR摘要一致，6项完整性
检查通过，所有测试会话均已结束。明确：2465全库属于握手前f4afcb35，不宣称已
执行握手后当前源码全库，也没有本轮JDK17全库；完整目标最终资格尚未通过。

本阶段不退出T13-18/19/20。普通STOP本地栈未退围栏、恢复权限claim前复核/结束
与退役scope混合树、完整公开持久结构事务及其它设计强杀窗口、退休和最终双JDK/
性能/60分钟长稳/独立交付继续按正式计划实施。

### 有效图恢复合同与Agent scope（2026-12-02追加）

原恢复只对根图/静态模板调用CheckpointTaskFactory，而且发生在全局资源准入后。
四模式新增真实Owner反例均发现未拒绝生成任务的坏业务合同，206中4失败。
现在恢复Owner全部结构与账本交叉核之后、admitRestored之前，遍历活动scope的
当前有效图、递归FanOut/Loop模板及未接纳的冻结编译候选。失败完整关闭本次本地
资源登记，公开resume尚未claim；不创建Task、不调用SDK。历史定义继续用于原
效果/停止证明，不当作当前可执行定义。视图使用保存owner及原节点事实，根参数
语义不变，各scope参数保持冻结。无新增引擎、线程池或持久格式。

四模式矩阵同时覆盖已经执行的生成图/未来补丁和冻结BEFORE_APPLY候选，业务
状态存在与尚未执行的空状态分别检查。PATCH旧绑定不再做恢复校验，候选尚未
接纳时当前旧绑定仍校验。真实公开resume拒绝时claim为0，存储原帧、原工厂调用
和其它活跃运行的额度均保持。生成图内未执行的FanOut/Loop模板也核确切配置
及宿主恢复codec合同，缺失时在准入前拒绝。

真实Agent计划另固定四个反例：计划入口和生成图参数被误判为AgentWindow或工具
参数，16中4错误。现在按真实agent.loop父尝试识别轮次，按scatter父尝试识别工具
scope；模型、批次和plan反馈的会话身份也使用同一边界。生成图可含messages等
普通业务字段，不能因此改变Agent窗口；原窗口坏goal/system/hash等仍严格拒绝。
真实AgentJobs四模式生成计划，经两次JDBC/Owner接管后消费同一等待并继续下一轮，
不重问已完成模型、不重跑生成任务、不重扣预算；坏会话合同/预算在准入前拒绝。

扩大时保留了所有失败：首次选择器不存在0测试、ArrayList导入0测试、保存epoch
夹具250中4失败、审批前尚未编译的阶段误选277中4失败、NodeState枚举0测试。
279相邻通过后，加入完整Agent Owner和原强杀：JDK21为374中5失败/8错误，JDK17
为374中4失败/8错误。原强杀夹具仍反射旧checkpointView；现在直接通过已内置
完整预检的durableSubmission。新Owner夹具补正式运行时已有的终态结算移交；
另一活跃运行先等节点Actor实际释放再固定资源基线。串行修正复验374全部通过，
包括原Agent真实强杀；原件均不覆盖。

另固定resume重复调用初始业务合同的2中1红例。首次提交仍调用初始合同；恢复
只做原发布定义完整性检查，然后对重建有效图调用恢复合同，避免restoring=false
误检已被替换的旧任务。最终同650文件源码的JDK21全库2419、JDK17扩大374及
JDK17重建真实JAR完整89全部通过，无失败/错误/跳过。三批源码与当前一致，
15批691份原始归档及最终构建/安装的三个JAR摘要一致，5项完整性检查通过。
源码提交54fe82b0，所有测试会话均已退出；本轮没有执行JDK17全库，不沿用旧结果。
证据汇总：`docs/evidence/evolution-effective-contract-verification/report.json`。
本节不退出T13-18/19：未确认DISPATCH、原栈围栏、claim前恢复权限完整复核与
已结束/退役生成scope混合树、完整公开结构StoreCommit、
强杀竞争/退休及最终双JDK/性能/60分钟长稳/独立交付仍待，组件Owner不是完整
公开持久结构事务的替代证据。

### 临时预留与确认后DISPATCH恢复（2026-12-02追加）

资源格式4分别保存已接纳nodes、临时reservedNodes和恢复记录，原无预留格式1至3
保持。恢复先本地读取，控制逐份领取后一次全局准入。准入失败回滚全部登记，
每份预留绑定本轮账本身份，旧句柄不能在失败重试或关闭后提交/归还新记录。
源资源/恢复资源共用原全局与每运行额度，不把临时预留提前算作已应用结构成本。
首次新增接口未接线导致0测试编译报告保留；接线后32项资源相邻通过。

新增真实Owner反例在197项中报1个GRAPH，确认原已撤回并等BEFORE_COMMIT的控制
无法保存。现以Hold6保存完整原REVOKED停止证明，以控制4关联稳定签发身份、
确切预留与原候选/授权时钟；恢复纯编译原patch，核对成本/成员及证明后领取。
首轮扩大223中1恢复STATE定位到预算预检仍只接受资源2/3，补4后223全部通过。
新增用例经真实JDBC往返并连续两次Owner接管，源任务/已撤回工厂不重跑。

扩大包含10种损坏帧的全局准入前拒绝、撤权、取消、原授权期限/hold TTL停机消耗、
资源旧格式及零成本预留。枚举夹具错误的0测试报告、249中1要求绝对期限逐纳秒
相等而实际安全收紧83ns的夹具失败均保留；按不延长原期限与剩余预算复验中。
修正后扩大250、JDK17相关316和重建真实JAR完整89通过。随后全库2400中2失败：
旧预算测试仍要求预留禁止保存；新Owner夹具按第2个worker开始拦截，在授权与
目标调度交错时可能拦错。现更新旧断言，验证临时预留能保存但applied仍为0，
原Java候选不能跨恢复直接apply；夹具在单Actor调度下登记确切目标Future，规划器
等待目标拦截到达后才产生patch。修正269专项、JDK17扩大349及重建JAR完整89
通过，第二轮同候选JDK21全库2400全部通过。首轮全库失败原件保留，不以相邻通过覆盖。

随后补真实并发CAS：等待BEFORE_COMMIT时，另一规划器已成功增加图节点并推进
修订，再经JDBC保存/接管。202中1真实DATA错误固定了恢复预检误用当前图CAS的
问题。现在RuntimeTopology共享纯差异计算，预检按原编译修订核冻结候选成本与
成员；恢复后在原提交点按原失败政策报告REVISION_CONFLICT，归还本操作预留，
两个规划器不重跑，另一操作的结构不撤销。最终同650文件源码CAS专项285、JDK17
扩大365、JDK21全库2401及重建真实JAR完整89全部通过；四批候选源码与当前一致。
20批1820份原始归档及最终构建/安装的binary/sources/Javadoc三个JAR摘要一致，
5项完整性检查通过，所有测试进程退出。本轮未跑JDK17全库，不沿用旧双JDK结论。

本节不退出T13-18/19：未收齐Actor退出证明的DISPATCH、原本地栈未退停止围栏、
档案退休、生成Agent/codec/权限恢复预检、完整公开持久结构事务、其它强杀及最终
双JDK/性能/60分钟长稳/独立交付仍为必需，不把确认后窗口替代完整撤回恢复。

### 派发准入确认与真实强杀（2026-12-02追加）

原PURE/READ_ONLY/WRITE首次及恢复派发六个红例已固定：首发待提交帧漏效果来源，
恢复派发在确认前已调用工厂。首轮182中3失败/3夹具错误，修正等待后182中6失败。
原owner调度现在先登记DispatchGate、ISSUED效果和附加额度，再通过原StoreCommit
确认后创建Actor；恢复RUNNING状态不变时产生DISPATCH_ADMITTED修订。修复后264
相关通过，待提交帧可再次完整预检且确认前工厂/SDK均零新增。

扩大覆盖提交前失败、提交成功响应丢失、取消、暂停、总期限、队列/执行期限、
存储超时及迟到提交。首轮278中1失败是将首次排队误当执行期限的夹具问题，
改为首次QUEUE/恢复EXECUTION精确断言后278全部通过，原失败不覆盖。

新增真实子JVM的四窗口：派发提交前、提交后回执返回前、工厂进入后、独立SDK
效果提交后。第三个owner公开resume保留原UUID、逻辑尝试1及各epoch记录/额度；
独立供应商库先查询与原子围栏，已完成写不重发，旧epoch迟到写/查询拒绝，实际
效果恰1。夹具Option编译失败0测试原件保留，修正后四窗口全部通过。

当前同649文件源码JDK17相邻299、JDK21全库2384及重建真实JAR完整消费者89全部
通过；新增JAR确认门禁入口3项也通过。四批源码相同且当前无漂移，13批652份
原始归档（含旧claim/revoke两批）摘要一致，最终binary/sources/Javadoc的构建与
安装缓存三个JAR摘要相符。5项完整性检查通过，所有测试进程已实际退出。本轮
没有重跑JDK17全库，不能把旧双JDK结果沿用为当前。T13-18/19不退出：原本地栈未退围栏、
档案退休、内部DISPATCH恢复/临时预留/BEFORE_COMMIT、生成Agent/codec/权限预检、
完整公开持久结构事务、其它强杀及最终双JDK/性能/60分钟长稳/独立交付仍须完成。

### 首次状态覆盖与多owner记录容量（2026-12-02追加）

新增同owner首次checkpoint前覆盖同名意图的实际读/写红例，172中2失败。
现于TaskState写入前冻结已真实退出且SDK未确认的原attempt恢复视图，随后与状态
写入走原checkpoint事务；读取与普通无演进运行保持原入口，已有视图不重复冻结。
修复后203相关通过；这批源码在后续容量修改之前，不能沿用为当前全库。

逻辑attempt预算保持不变。恢复重建的epoch使用原UUID/次数/节点/创建修订；各次
真实执行留下的原效果记录分别保留。附加记录占原全局maxRetainedAttemptRecords，
不另建无界池，不把未确认SDK记录删除后视为无效果。原资源格式3保存附加计量，
与效果档案交叉核；旧1/2从档案派生补账。准入失败回滚节点、逻辑和附加记录，
关闭回收本运行登记，不能释放其它运行记录或据此宣称SDK已停止。

真实容量反例174中2超时，接线201中27错误定位到演进恢复未接资源格式3，扩大
260中2错误定位到效果档案仍按物理条数限制逻辑尝试；各批原件均保留。修复后
262相关通过，含读/写三次JDBC接管、全局容量拒绝、坏资源账本预检、旧格式补账、
附加和后续事件准入失败回滚、幂等关闭。随后追加并发竞争和独立JAR消费者。

独立消费者只依赖真实JAR，公开MerakEngine在逻辑attempt上限1时完成四次执行
接管；全局保留额度4用尽后，第五次在工厂调用前以LIMIT失败，旧调用不重发。
此入口1项通过。最终同648文件源码JDK21全库2360、JDK17相邻263及重建真实JAR
完整消费者87全部通过；10批642份原始归档与3个JAR摘要一致，5项完整性检查通过，
所有测试进程已实际退出。本轮未重跑JDK17全库，上一提交的2347不能沿用。
本轮不退出T13-18/19：原本地栈未退围栏、档案退休、内部DISPATCH/临时预留、
BEFORE_COMMIT、Agent/codec/权限恢复预检、完整公开持久结构事务及新增强杀仍待。
尤其需继续将恢复派发的ISSUED来源与附加记录准入放到工厂执行前的确认帧中；
正常暂停/接管和当前容量消费者没有覆盖这个新增强杀窗口。

### 历史SDK新停止与原恢复视图（2026-12-02追加）

效果档案格式2新增原attempt的冻结恢复视图；格式1仍读取并从原保存帧受限迁移。
新owner覆盖同名TaskState后，停止查询继续读取原意图。恢复前校验run/epoch、根
参数与根scope、节点来源/代际、TaskState缺失/回滚/同revision改值，坏视图在全局
资源准入前拒绝。原参数使用ExpansionValues，保留默认槽与数值类型并深冻结。
已有STOPPING按原hold期限校验，尚无hold的记录先用run期限上界定位预检。

新增停止请求将历史待确认SDK接回原查询状态机，仍扣原STOP预算、使用原worker
和异步配额；确认后释放视图及处理器引用。原SDK未确认事实与解决epoch分别保存。
本机StopLineage包括同节点先前attempt后代，保持scope/iteration/generation隔离。
父控制失败重试后，先前后代正常写阻止停止，读可停止，待确认SDK须等真实确认。

真实失败包含：新增历史停止入口156中2失败；入口176中10因冻结视图掩盖全局状态
缺失而失败；测试源码意外字符导致0测试；默认槽冻结184中4错误；扩大197中2失败
2错误为取消异常/预算夹具；旧格式迁移混入新epoch及派发/效果分离采样导致199中
3错误。原件均保留，修复后207专项全部通过；JDK17重建binary/sources/Javadoc并
运行host-versions真实JAR完整消费者86全部通过。最终同647文件源码JDK17/21
全库各2347全部通过，12批1127份原始归档与三个JAR摘要一致，5项完整性检查通过，
所有测试进程已实际退出。完整性报告明确未裁定完整目标完成。

207包含读/写三次JDBC接管、旧查询迟到、确认后不重查、旧格式迁移、PENDING、
UNKNOWN、EFFECT_OBSERVED、取消、TTL、预算及坏视图，另有2000次领取/采样竞争。
本轮不退出T13-18/19：同owner首次采样前意图覆盖、原本地栈未退围栏、多owner
档案容量/退休、完整公开持久结构事务及新增强杀仍须继续，不以专项通过外推。

### 跨阶段效果档案及历史执行身份（2026-12-02追加）

新增AttemptEffectCheckpoint，Owner格式4将完整attempt效果覆盖与原运行快照一同
保存。原AttemptStopProof导出本地状态与逐SDK位置，正常完成写保留黏性事实；
已安全结束的本机记录压缩为纯值，未确认的记录保留真实采样来源。档案不持SDK、
Future、任务或工厂。旧Owner1至3迁移为明确的unknownThrough区间，不假定无效果。

恢复前交叉核scope/实例/代际、attempt次数与UUID/epoch/revision、任务effect及
停止绑定。缺项、重复、未来身份、错误位置/绑定/写标志和格式降版均在全局准入前
拒绝。已完成写与未知旧格式历史不能被停止替换；已确认无效果的读可继续停止。

实际红例证明：写正常完成后纯步骤失败进入RETRY_WAIT，JDBC接管后曾错误确认停止。
修复后拒绝该替换，原写调用次数保持1。扩大到事件等待和FanOut子scope后代，
读对照可停止，写对照保留原结构；读停止后再次JDBC接管仍不重跑SDK。
历史未确认读/显式取消写在没有当前lease时跨两次JDBC接管仍保留原事实，不被
fixture后来ack或Future完成追溯改写。历史未确认SDK的新停止请求尚待接处理器。

新增Hold格式5的stopAliases，明确关联新owner元数据epoch与原实际执行epoch。
原UUID/次数/节点/代际/创建修订保持一致，执行epoch更早，原效果档案和完整
停止集合必须存在。原租约格式1至4保持，未授权映射和降版拒绝。重试原失败attempt
不改写为取消，只有节点被停止；恢复校验仅在明确映射下接受该终态历史。

SDK完成与取消确认改为原AsyncOperations锁内一次快照，避免两个独立读取形成
矛盾档案。原取消/额度合同不变。矩阵194通过后追加该采样修正，最终同645文件
候选JDK17相邻318、JDK21全库2321及JDK17重建JAR完整消费者85全部通过，
14批673份归档文件摘要与当前源码逐一核验无漂移，所有测试进程已实际退出。
原146夹具失败/0测试编译失败、实际历史写红例、Owner版本旧断言、扩大等待夹具、
历史epoch缺映射、重试FAILED恢复缺口及SDK夹具早读未初始化节点等失败原件均保留。
这些批次只验证本阶段，不把既有强杀测试通过外推为新增档案全部强杀窗口已验证。

本阶段仍未退出：历史未确认SDK新增停止请求、原本地栈未退围栏、跨owner档案容量
与退休回收、内部DISPATCH/临时预留/BEFORE_COMMIT、完整公开持久结构事务、强杀
及最终交付。保存完整事实和拒绝误替换不能作为这些剩余行为的完成证明。

### SDK停止恢复的自动事务边界（2026-12-02追加）

停止查询就绪现通过原owner消息循环处理。查询准入扣原STOP预算并推进框架修订，
提交确认后才调用处理器；每个目标的完整恢复证明独立推进修订，部分目标确认
也会提交。prepare成功回执延迟到确认帧，并重新检查取消/暂停/终态/预算/source
身份/hold期限。只允许原活动停止hold重连，新持久PREPARE和完整持久改图仍拒绝。
存储失败、缓冲丢弃和owner停止显式结束未决回执，原ticket随回执收尾。

真实H2/JdbcRunStore经公共Engine覆盖读及显式无效果取消写、准入/证明两道阻塞、
写前失败和写后响应丢失后的接管、超时后迟到提交、取消/暂停/TTL、部分目标证明
提交后仅查询剩余目标。原SDK不重发，已保存证明不重查，未确认回执不提前成功。

新增受控worker/类别排队反例5中2失败，证实排队至TTL后仍调用处理器。现于worker
领取和实际处理器调用前复核期限；尚未调用SDK的配额归还，处理器调用数为零。
修复后200中2失败属于夹具要求ExecutionException而实际CancellationException，
原件保留；修正精确异常断言后扩大回归通过。

本批最终JDK21相关288、JDK17重建JAR完整消费者85全部通过，同643文件候选且无
源码漂移。9批115份归档文件摘要全部一致。130中1门禁未触发、172中1回执比较、
182中1过期完成合同、误用方法选择器的0测试，以及上述两批排队红例均保留。
批次见evolution-stop-commit-*和evolution-stop-query-queue-expiry-red。
本轮未重跑全库，2289只属于前一已提交候选；不能称当前源码已通过全库。

剩余：原本地栈未退出窗口、无当前lease的完整历史效果档案、内部DISPATCH与
临时预留/BEFORE_COMMIT、生成Agent/codec/权限预检、完整结构StoreCommit/公开
Engine、真实子JVM强杀、归档退休和最终双JDK/性能/60分钟长稳/独立交付。
T13-18/19继续进行中，整个目标保持active。

### STOPPING的版本化SDK停止对账（2026-12-02追加）

新增公共StopRecoveryTaskFactory/Request/Context/Status，使用原TaskRegistry确切版本
与冻结配置。普通任务先通过TaskState提交SDK意图；停止恢复的纯校验核对该意图、
attempt/版本/configHash/pipelineIndex，实际对账只调用recoverStop，不创建原Task或
调用原executeAsync。未确认的原写不会因幂等声明、旧epoch或Actor丢失被直接重发。
完整合同见SDK-STOP-RECOVERY.md。

本地worker/pipeline/Actor真实退出、Actor许可归还且没有正常完成写时，原SDK尚未
确认的状态可保存为活动hold4：完整stopTargets由已确认proof及stopPending分区组成。
每个pending保留原本地退出事实、原SDK完成/确认状态和待对账的确切任务位置。
Coordinator4显式保存stopping，不为停止目标换epoch或建立新派发；原索引及scope
历史仅对这些交叉核的目标保留原epoch，源任务按正常恢复合同重建等待。

原Owner恢复预检在全局资源前检查handler存在性、确切任务合同和纯意图，缺失、
错误版本/配置/位置/worker未退/SDK已产生写效果/分区缺失/降版均拒绝。源任务重复
prepare相同目标关联现有等待或已确认hold，不再次签发、不延长期限。停止查询在
原worker和异步总量/类别配额执行，每次实际查询扣原STOP校验预算并记录来源。
查询取消回调和结果接收器可拆离；调用前取消归还未启动SDK的配额，Future.cancel
本身不能确认查询SDK停止，迟到结果不能复活图结构。

PENDING按原期限及预算继续对账；UNKNOWN/EFFECT_OBSERVED分别拒绝为
STOP_NOT_CONFIRMED/STOP_UNSUPPORTED，不安装替代代际。全部位置确认无效果后，
保存带显式恢复来源的证明，原SDK未确认字段不被伪造成普通ack。源节点继续返回
冻结PATCH；再次接管已确认但仍在授权等待的控制时，复用证明与原hash，不重查SDK。

已有回归：原相邻基线189通过；首轮166中2个夹具外部Future未结束的关闭失败原件
保留，修正夹具在保存待确认快照后显式确认/收尾原SDK，未放宽资源断言。入口166、
状态/嵌套231、预算与坏数据333分别通过。最新含已恢复证明再次接管334相关、
JDK21全库2289与真实JAR完整消费者85全部通过，三批643文件source-snapshot一致，
8批657归档摘要及当前源码逐一核验无漂移。所有测试进程实际退出。

仍未退出：原本地worker尚未退出的STOPPING窗口、无当前lease的完整历史效果档案、
内部DISPATCH/实例临时预留/BEFORE_COMMIT、完整原StoreCommit与公开持久演进入口，
以及原设计要求的真实强杀、归档退休、最终双JDK/性能/长稳/独立交付。
公开持久入口仍拒绝，不将上述显式JDBC原Owner矩阵当成全部目标完成。

### 已确认SDK停止的纯值证明（当前候选，2026-12-01追加）

AttemptStopProof仅在原运行状态真实满足confirmed时生成不可变纯值：worker数、pipeline
结束、Actor停止、未登记写数量、先前正常完成写的黏性事实，以及逐SDK操作的完成/
无效果取消确认。没有保存SDK对象、Future、任务工厂或owner回调。正常完成的写和
未退出的worker不能生成证明，Future.cancel与引擎关闭也不能生成证明。

原JobActor在确认Actor许可已归还、每个目标真实满足证明后，才把逐attempt证明与
已确认STOP绑定。活动hold格式3保存stopTargets/stopProofs和CONFIRMED阶段；普通
活动2与关闭历史1保留。目标集合和证明集合完整相等，重复/缺失/阶段降版拒绝。
恢复沿原Owner核历史attempt、scope/代际、effect/stopContract及父子祖先关系，再换
活动token；已停止attempt维持历史epoch和CANCELLED状态，不重新调用旧SDK。原
hold期限、冻结PATCH原hash与签发计数不重置。相关保护和档案校验先于全局资源准入。

入口141及扩大227相关已通过，读SDK/显式CANCEL_ACK_NO_EFFECT写SDK跨两次JDBC
接管后实际替换，新工厂只调用一次；过期/恢复后撤权没有安装新代际。加入停止集合
完整性与FanOut→Loop→SDK后代后的最新255相关及真实JAR完整消费者83全部通过，
同634文件源码候选JDK21全库2273全部通过；6批588归档文件摘要及当前源码逐一
核验一致，所有测试会话65776/59177/24643/87586均已实际退出。首次只选择
ConsumerTest的JAR41单独保留，完整83属于后续实际选择全部消费者的v2批次。

剩余边界：STOPPING仍拒绝导出，需保存待确认SDK的恢复定位并使用宿主停止恢复
合同；RETRY_WAIT/READY等无当前lease阶段仍需完整历史效果证明。内部DISPATCH及
临时nodeReservation/revokedDispatches、BEFORE_COMMIT、公开持久入口、真实强杀与
最终交付仍未退出。上述两个成功批次不是完整运行时动态图目标的完成证明。

### 活动未来区域的原期限与接管token（2026-12-01追加）

HoldCheckpoint格式2在原签发历史旁保存活动镜像：稳定issueId、当时可用leaseId、
可选当前owner attempt、原持有修订、expiresAt及DeadlineBudget。普通PREPARE和
未领取/已领取REGION已接线；关闭档案保持格式1。活动表与未关闭档案必须一一
对应，重复/缺失/降版拒绝；停止中的STOP/DISPATCH镜像仍明确拒绝，尚未冒用旧证明。

原CoordinatorCheckpoint在有hold时使用格式3，保存heldBy和claimedHolds；无hold
静态1及拓扑2保持。held节点只允许未签发的PENDING/READY，已满足EXECUTE或SKIP
条件但被保护的PENDING可保存。恢复先保留原派发保护，Owner核对活动成员/领取状态
后才安装真实新租约，不能只删除导出围栏。成员必须与原实例/代际、原owner当前
attempt、历史策略及保存epoch/revision边界一致；全部核验早于全局资源准入。

每次接管生成新随机token，稳定签发身份与累计holdIssues不变。活动owner换新epoch，
历史source不改写。原expiresAt保留、原单调剩余与绝对期限扣除停机时间；过期先沿
原owner释放保护，再调度，不能重建完整TTL。新token映射仅在Owner内部，旧token
不会重新进入活动表。READY继续保留原队列顺序，分支跳过也在释放后按原规则传播。

恢复中的普通Task通过新上下文快照取得当前token；实际用例证明旧token返回
HOLD_EXPIRED、不修改未来结构，新token能完成替换。已经冻结的PATCH保持原请求及
proposalHash，控制格式3另存稳定holdIssue，恢复绑定对应新token；普通公开调用不能
借该内部关系取得权限。两次JDBC接管及等待BEFORE_APPLY授权后继续执行，不重新
执行规划器、不重复签发或结构接纳。授权/attempt/接纳原期限仍持续。

原反例109项中4导出错误保留，接线156通过。扩大矩阵0测试枚举编译错误、188中
2个未结束外部Future的夹具关闭失败、0测试缺Set导入、双JDK扩大选择器0测试变量
重名均保留；修正后188相关全部通过。再加READY、已决分支SKIP和原动态/持久/
Agent预检相邻矩阵，最新JDK17相关323全部通过。当前候选JDK21全库2267及重建
真实JAR消费者83全部通过，三批634文件source-snapshot一致且无源码漂移；本轮11批
609归档文件摘要逐一核验一致，测试会话均已实际退出，旧2258只保留历史含义。

本普通活动候选尚未完成（CONFIRMED后续进展见上节）：实际SDK停止证明、临时实例预留和QUEUED撤回的
活动阶段、生成Agent/codec/权限claim前完整预检、同StoreCommit确认后派发、公开
Engine全流程与真实强杀/归档/完整资格/长稳/独立交付。公开持久演进仍拒绝，
T13-18/19保持进行中；本节普通未来区域恢复不替代这些必需能力。

### 已关闭hold的累计签发与生命周期恢复（2026-12-01追加）

EvolutionHolds现在为PREPARE、STOP、内部DISPATCH撤回及预声明REGION登记纯数据
签发档案，保存全run签发序号、区域批次末序号、实际活动准入数量、controller/可选
source attempt、创建时图修订、请求TTL、成员UUID/声明序/代际、停止attempt及被转移
的旧租约。签发和关闭另有连续事件序号。remove/到期/取消/普通完成/clear只关闭
档案，保留累计签发数；领取区域不新增一次签发。档案不持图、工厂、Task或许可。

关闭历史的编解码核对字段/类型、唯一leaseId、连续签发序号、完整且唯一的开闭事件、
关闭必在签发后。按事件顺序重新计算活动数量，区域批次包含尚未逐条登记的同批
成员；停止替换只能转移当时仍活动且由目标attempt控制的旧租约，不能凭快照里的
admittedActive减少消耗。恢复后的issued及事件序号继续累计，关闭lease不会重新
出现在活动表，也不能因为旧token仍存在于宿主变量而重新取得权限。

含hold历史的Owner3演进信封使用格式2，原无hold信封仍格式1。原资源预算增加
格式3的holdIssues，与历史数量交叉核验；没有图提案或额外校验、只有预声明区域
的运行也保存真实签发数，不伪造PROPOSED/APPLIED。删除历史并降版信封而保留资源
签发计量会被拒绝。预算格式1/2和原静态快照保持兼容。

全局资源准入前，档案再与ScopeDefinitions/ScopeHistory交叉核：来源scope/图修订/
代际及保存epoch/revision上界、原策略活动/累计/节点/TTL额度、成员真实实例和声明序。
显式申请须有相同来源的PREPARE/STOP校验消耗，内部DISPATCH须有原PATCH操作；
区域批次须完整匹配原定义，不可丢失某一条预声明来获取新累计额度。

首个101项中1错误复现释放后仍被导出GRAPH拒绝；首次接线把TopologyCheckpoint的
Active误作带NodeSnapshot实例导致0测试编译失败，原件保留。修正后146通过；补开闭
事件顺序后179通过，再加资源签发计量和无校验区域/领取/过期/双接管矩阵183通过。
最新JDK17扩大362相关全部通过，包含新的HoldCheckpointTest。最终同634文件
候选JDK21全库2258及JDK17重建真实JAR83全部通过，Maven实际退出0；8批603归档
摘要及当前源码核验无漂移，所有测试会话实际退出。之前2243或329不是本轮全库。

本节仅允许所有hold已关闭时导出。活动Entry/Barrier仍由closedCheckpoint拒绝，
Coordinator自身的活动hold/barrier、STOPPING/CONFIRMED、原TTL、新owner租约、
临时预留及QUEUED撤回阶段尚未接完整导出；公开持久演进也继续拒绝。关闭档案中
的停止attempt不是恢复可复用的SDK停止证明，不能据此裁定活动停止恢复或整个
T13-18/19完成。后续按执行计划继续实现，不将本批历史计量恢复替代活动租约能力。

### hold申请的累计校验来源（2026-12-01追加）

原EvolutionBudget为额外PREPARE/STOP校验增加纯数据来源：全run校验序号、实际
source attempt、当时topologyRevision、policy合同hash及种类。每条登记在原owner中
与计数一同完成；只有预算准入成功才登记，后续hold目标/边界校验失败也不退还这次
消耗。达到上限的请求及非法来源参数不增加计数或记录，数量受原累计校验额度限制。
记录不持定义/工厂/请求回调。只有含来源记录的预算使用格式2，普通计数预算仍为1。

格式2严格核字段、类型、来源结构、序号递增/不超过累计数、非空来源列表及
`validations - proposals == validationSources.size`，不能降版隐藏来源。原组件的无
来源格式1仍能解码；Owner完整导出/恢复要求全部额外消耗有来源，旧的仅操作计费
快照继续满足该关系。恢复保持已消耗序号，不为历史记录改写owner epoch。

Owner3在全局资源准入前，逐条把来源与scope历史、原attempt/代际、保存协议epoch/
revision上界、确切图修订和policy/允许模式交叉核验；STOP还须原策略显式允许停止，
序号不得越过该策略校验上限。没有图提案、只有失败申请的运行也可导出为Owner3，
保存空操作/查询索引及真实校验账本，不伪造PROPOSED/APPLIED。有已接纳子图时仍与
原操作/正文/结构成本共用同一累计账本。

首轮98项中1失败发生于测试夹具未配置图访问回执通道，保留原件；补齐原通道后
98项中1错误准确复现Owner导出GRAPH拒绝。接线后134通过。扩大矩阵首次误选
不存在的RuntimeEvolutionStoppingTest，采集器0测试拒绝并保留；正确选择后167相关
全部通过，包含两次真实JDBC接管、失败申请后不退额度、无提案及混合已接纳图、
PREPARE/STOP来源、篡改/降版拒绝和不影响同runtime已有资源。再加确切策略限额
篡改及完整资源/持久/Agent恢复相邻测试，最终JDK17/21各329相关与JDK17重建真实
JAR83全部通过，三批632文件source-snapshot一致，8批121归档摘要及当前源码核验
无漂移。所有测试会话已实际退出。之前2243全库属于接管授权候选，本轮未重跑全库。

此节没有完成活动/累计hold租约保存：即使hold已释放，issuedCount围栏仍保留。
原TTL、成员instance、STOPPING/CONFIRMED、临时预留、QUEUED撤回及原StoreCommit
接线仍待；公开持久演进入口继续拒绝，T13-18/19不退出。

### 编译基线与接管授权保护（2026-12-01追加）

`compileEvolution`在原owner读取`scope.graph()`的同一边界记录实际修订，而非沿用
创建控制时的修订。双提案测试让A等待BEFORE_COMPILE授权、B先应用PATCH，再让A
编译并等待BEFORE_APPLY；JDBC接管能重建其确切编译基线，但仍按A原请求拒绝旧
expectedRevision，不执行A新工厂，也不重跑B。原83项中4失败/1错误批次保留，
修复后的111项全部通过。Owner完成所有校验和全局资源准入后清空临时
`Recovery.definitions`；字段断言只证明该引用清理，不等于退役工厂完整GC验收。

已接纳的非PATCH生成控制在新owner运行前复用BEFORE_APPLY授权，使用新epoch的
attempt。原结构接纳与提案/节点/字节账本不再执行一次。父授权先于内部控制恢复，
所有祖先放行前，子scope的ready派发、在飞恢复队列和待合并完成均受保护；独立根
工作仍能推进。拒绝或超时结束该演进，未执行工厂/SDK；运行与attempt原期限持续。
已接纳控制不重新检查已完成使命的admission期限，保存中的授权期限则按原双时钟
继续，不能借再次接管获取新超时。没有授权策略的原路径不额外发起授权。

内部阶段REAUTHORIZING单独使用控制格式2，候选manifest/成本必需；父尚未放行时
允许其授权尚未开始，但禁止伪造其它stage或降成格式1。普通控制仍格式1，外层
Owner仍格式3。此阶段可再次保存/接管，不保存Future或回调。

授权等待期间，每个wait最多暂存一个有效事件，总数受每run等待上限约束。暂存不
消费事件、不发ACCEPTED；多余请求明确异常返回。成功后回原owner接收流程，取消/
终止/owner停止都会结束尚未接纳的回执。暂存输入尚未接纳，不写checkpoint，跨
owner须由调用方重送。恢复授权保护期间运行视图为RUNNING。

原授权反例87项中3失败/1错误保留；入口185、扩大矩阵191分别通过。再加显式
ResumableTaskFactory在飞恢复与READ_ONLY中断重试的允许/撤权路径，最新JDK17相关
195全部通过，检查授权前工厂/SDK调用不增加、允许后按原attempt或新retry继续、
撤权不再调用，以及规划器只执行一次、结构预算不重复。最终同候选JDK21全库2243
及JDK17重建真实JAR83全部通过，Maven实际退出0，与JDK17专项195的632文件
source-snapshot完全相同。8批587归档摘要及当前源码核验无漂移；所有测试会话已
结束。上述批次数量不累加为完成度，旧2228不能冒称本候选结果。

本节仍是显式JDBC驱动的原Owner恢复证据。hold累计审计、原TTL/停止证明/QUEUED
撤回与临时实例预留的新owner恢复、生成Agent及codec/权限claim前预检、同次
StoreCommit确认后派发、公开Engine完整流程、强杀/归档/性能/长稳和独立交付仍待，
T13-18/19保持进行中，不能把本节授权保护当作全部持久演进完成。

### 活动演进控制的原Owner恢复（2026-12-01追加）

原Owner新增严格格式3，另存冻结操作账本/最新查询索引；静态Owner1及尚未使用
演进的Owner2保持。原控制列表增加EVOLUTION，保存leader/跟随者、源图修订、原
staged请求/结果、编译/授权/待审批/已接纳阶段及候选manifest/递归成本，不保存
Future、Actor或编译器对象。恢复仍由原JobActor/ExecutionCoordinator执行。

恢复先按接纳顺序重建初始/有效定义，活动scope使用有效图，初始计划和发布根引用
保持。非PATCH三模式能恢复活动生成scope，CONTINUE沿用同图段深度；PATCH恢复
当前未来拓扑。每个未结束操作必须恰有一个leader，跟随者复用原scope/回执。
排队编译从已保存请求重校验，不重新执行规划任务；保存的授权阶段和时钟继续，
过期授权不能变成新超时。操作/查询来源统一显式受保存owner epoch上界约束。

审批控制完整保留原WaitSnapshot绑定，包括请求/授权合同/hash、waitId、原到期时间
和消费事件。只有明确匹配的审批控制能以CHILD_WAIT恢复等待，普通事件等待仍须
WAITING_EVENT。已消费绑定在控制中独立保留，不依赖有限历史未被淘汰；恢复不会
重新请求审批，字段/hash/schema/阶段损坏拒绝。绝对接纳/审批/授权期限不重置。

原资源恢复增加内部延迟准入：先装本地循环/等待元数据，全部控制/activation/预算
校验后才获取全局节点/attempt/wait额度。失败预检关闭不释放其它run额度，最终
准入失败回滚并可再次尝试。Owner3交叉核对操作数、正文累计字节、接纳数、递归
节点边、图段/重写、深度和最大代际；未接hold审计前，不接受额外校验消耗的导出。

首批48项中4错误确认原Owner拒绝四模式导出；实现首轮遗漏Set导入导致0测试
编译失败，原件保留。修正后130通过；扩大活动scope两次JDBC接管、共享回执、
审批消费和授权超时246通过；再加嵌套生成图、编译排队阶段、审批坏数据/过期及
延迟资源准入259通过。最终补账本/epoch篡改和原授权回归后，当前同候选JDK17
专项308、JDK21全库2228及重建真实JAR消费者83全部通过，Maven实际退出0。三批
source-snapshot一致，8批605归档摘要及当前632候选文件核验无漂移，不跨批累加。

该历史批次时，公开持久演进入口仍未开放，接管授权复查、并发编译基线和临时
恢复定义引用释放尚待，后续进展见上节。hold/临时预留/QUEUED撤回、Agent生成
任务的完整claim前预检、同StoreCommit确认与真实强杀/归档/最终资格仍为必需。
不能把本批显式JDBC驱动的原Owner恢复当作Engine自动
持久事务已经验收；此前2191全库属于上一候选，不能沿用到本批。

### 完成正文、控制来源与实例账本（2026-12-01追加）

原NodeCompleted的纯数据编码现保留完整演进请求，普通完成仍为原7字段；演进请求
保留typed值/默认槽、hold、失败政策与绝对接纳期限，禁止与其它控制或失败混用。
保存协议epoch显式传入所有staged/pending/wait解码，不能以新claim编号代替旧边界。

固定FanOut/Loop在声明时登记ControlOrigin，不依赖孩子已物化。Scope档案格式2
保存源attempt、父修订、深度和已编译模板hash；无控制的档案仍为格式1。旧格式1
且拓扑全为revision0时可由原确切定义及控制历史推导，再保存为新格式。
Index历史按完整NodeIdentity查找当前/退役代际，控制token跨类型与重试全局去重。
新增反例51项中1失败确认原跨类型重复未被拒绝，修复原件与复验分别保留。

Owner资源预检现在从所有scope真实实例及退役attempt出发，按控制声明时的历史
定义补未物化预留。FanOut按已接纳孩子数计预留，Loop按原节点/声明累计账本只
计一次，再减已物化迭代的初始节点；孩子PATCH新增代际已在scope计入，不重复扣。
循环各attempt的started总和必须等于累计轮数。Owner2在全局资源准入前核对这些
事实，普通静态Owner1仍沿用原恢复路径；迁移后再复核新档案。

完成正文入口67、控制来源入口81均通过；新夹具误用内部快照导致0测试编译失败，
修正后109通过。扩大退役控制矩阵时首次误选不存在测试类，采集器0测试拒绝；
修正选择器后的JDK17相关257全部通过。包括原协调器停止等待父节点、PATCH替换
并退役原代际、JDBC往返后按旧模板重建及保留未物化预留和已花attempt；四模式
实际内存档案也用同一实例核账。上述批次不累加为完成度。

本候选JDK21全库2191、JDK17专项257及重建真实JAR83消费者均全部通过，Maven
实际退出0，三批source-snapshot完全相同。9批报告587个归档文件摘要及当前630个
候选文件核验一致，失败报告原件保留。尚未接活动EvolutionExecution、
授权/审批、hold与撤回恢复、演进成本账本跨操作验算及同StoreCommit；现有持久
准入/完整演进导出围栏仍保留。本批组件与旧运行流程不能证明生成结构已耐久。

### Scope档案与按修订重建（2026-12-01追加）

原scope索引现在登记创建来源和父图当时修订，保留结束scope的纯身份/初始与有效
hash/拓扑/代际/节点事实。声明了演进能力但尚未发生演进的Owner已接格式2：真实
扇出/循环结束后经JDBC恢复，父任务与孩子均未重新执行，已保存UUID继续保留。
普通静态Owner1保持。旧Owner1中的静态历史可推导来源并升级，再次保存/恢复；
没有保存过的旧UUID不会冒称保留，升级后的UUID连续稳定。

新增ScopeDefinitions在原恢复预检中使用：按真实接纳顺序重编译，固定子scope解析
创建时父版本，PATCH保留原声明顺序和单调代际。四模式实际内存档案重建、连续
替换/删除再建/绑定更新及成本篡改拒绝均有专项。最新148相关通过，JDK21全库和
重建JAR消费者正在执行；不与前候选297/83或2093测试数累加。

前两次0测试编译失败保留，分别是新导入/模板计划类型引用错误及测试夹具误用
构造器；修正后107通过，再扩展为144/146/148各独立候选。当前尚未开放持久演进
准入或完整Owner演进导出。活动leader/跟随者、审批授权/hold、尚无物化孩子的
固定控制来源、退役父代际控制诊断与完整累计账本仍待同原StoreCommit接线。

该scope候选JDK21全库已完成2144项，0失败/错误/跳过，Maven实际退出0；同源码
专项148与重建真实JAR83均通过，三批source-snapshot一致。随后接管边界复核发现
档案epoch上界误用待接管epoch减1，连续claim未写新快照会扩大历史允许范围。
新增实际JDBC两次claim且合法旧快照仍可恢复的反例，篡改来源/结束节点epoch均
被误收，35项中2失败。现强制传入根协调器已保存的协议epoch，保留合法跳号
恢复，拒绝未来事实。修复后JDK17/21各149相关及重建JAR83通过，三批源码一致。
2144是修复前候选的全库结果，不能沿用为新代码完整通过；原失败未覆盖。

### 全库结果与终态清理竞争（2026-12-01追加）

操作正文及查询索引候选的JDK21全库已结束，实际Maven退出0，2093项全部通过。
同源码的真实JAR全部消费者83项中1失败：UNKNOWN恢复后的严格快照断言观察到
终态run修订由28变29。失败报告保留，没有将其合并为成功批次。

复核发现封闭会话的终态清理仍会提交相同数据；新增5项可控测试，其中重复清理
和与最终化竞争两个场景失败。现仅在终态转换后数据等于确认读取时省去CAS；
普通SDK准入即使数据不变仍必须等待提交确认。读失败不会变成成功回执，实际
结算变更仍写入原通道。修复后62项相关全部通过，JAR原有严格断言没有放宽。
此修复及后续manifest/接纳顺序改动均晚于2093候选，不能沿用该全库为新代码通过。

### 接纳档案与重编译组件（2026-12-01追加）

在原EvolutionOperations每个已接纳操作上记录真实接纳序号、目标scope、补丁前后
修订、确切GraphBindingManifest、递归结构成本与实际新增实例数。提案登记顺序
可能不同于接纳顺序，恢复必须以后者重放；完成/失败后档案不随活动控制回收。
非PATCH三模式及PATCH均接原owner的成功接纳点，未创建另一套执行引擎。

四模式真实JDBC/两次接管、接纳与提案顺序不同、完成/失败保留档案、延迟捕获和
严格破坏矩阵首轮239通过。随后补从源节点确切policy纯重编译，核对manifest/
定义hash/递归成本/输入，无模型或工厂调用；新候选JDK17相关297、重建binary/
sources/Javadoc的真实JAR全部83消费者通过，两批source-snapshot完全相同。
首轮误选不存在的测试类被采集器拒绝，0测试报告保留，未覆盖历史文件。

PATCH新绑定及图引用清单按声明顺序收集，不依赖Set的JVM迭代种子。匿名代码图
保持内存能力，但保留匿名节点时没有确切manifest，可恢复档案导出明确拒绝。
完整Owner控制树、全部scope来源与父修订、hold/授权审批、资源跨档案重算及
同StoreCommit尚待接线，持久入口拒绝条件仍保持，不能把组件当耐久流程完成。

### 原操作账本正文与最新状态快照（2026-12-01追加）

原EvolutionOperations现在保留完整冻结请求和首调用源attempt；运行时使用源attempt
预留登记。纯数据快照保存四模式正文/参数默认槽/类型/hold/原期限/策略、操作键和
摘要、状态/接纳/回执及固定原因。恢复严格检查数量、唯一键、身份/摘要和状态关系，
原逻辑去重继续生效；非终态只更换owner，完成事实不改原owner，不执行任何工厂。
失败不保存Throwable实例、私密消息或异常链，延迟编码不读取后续操作状态。

首批91中32错误来自JDBC夹具使用匿名发布图，尚未进入实际往返；已改为确切版本
任务，原件保留，复验91全部通过。真实JDBC验证四模式×八类状态，数值类型及默认
槽跨两次接管稳定，同ID不同期限/参数/能力仍拒绝，回执不重建业务执行。

EvolutionJournal的不可变Image新增最新元数据索引快照。恢复与同帧操作账本核对源
attempt、mode/hash/阶段/接纳/回执可用性/原因和有界更新序号，完整保留游标；不重发
历史阶段。新增各阶段JDBC往返、两次接管、APPLIED后继续完成和错配拒绝，合计118
相关通过。公开页继续没有计划正文、参数、结果载荷或异常消息。

这批还未接入完整OwnerCheckpoint结构事务。生成manifest/接纳顺序/所有scope档案、
活动leader/跟随者及编译/审批/结果合并仍必需；现有持久入口继续明确拒绝生成结构。

### 拓扑候选全库采集情况（2026-12-01追加）

evolution-topology-recovery-full-jdk21达到900秒时，已收1999项0失败错误跳过，但
Maven退出124，因此整批失败，不能记作全库通过。v2采集随会话中断且进程不再
存在，没有最终退出码；从原隔离构建补收XML共1968项，其中1失败/1错误，分别
为既有DurableAsyncRecoveryCrashTest运行期限和DurableAgentCrashTest等待超时。
中断批次明确success=false，原日志/XML保留，不合成成功或当作完整回归。

三类相关测试独立复验50项全部通过，含上述28/12项真实强杀及10项异步准入；
这只证明专项当前可通过，不抹去中断批次，也不代表当时完整执行结束。当前增加
操作/查询索引快照后的源码另起全库与JAR批次，不沿用任何旧候选计数。

### 有效拓扑身份与协调器恢复组件（2026-12-01追加）

原协调器保存删除补丁后恢复，会把修订重置成0、重新创建实例UUID；连续替换节点
则因新generation不匹配而恢复失败。首批2项为1失败/1夹具错误（孤立图依赖缺失），
修正夹具后2项仍1失败/1实际恢复错误，原件保留。CoordinatorCheckpoint现对演进
scope输出格式2，追加纯数据拓扑身份和退役快照；静态格式1仍按原字段输出。

TopologyCheckpoint保留revision、nextDeclarationIndex、活动实例UUID/声明序/代际与
退役NodeSnapshot。严格校验集合/顺序、声明序覆盖、UUID唯一、连续代际、最新活动
代际、同run/path/iteration与旧attempt范围后才初始化目标索引。未执行退休节点
保留PENDING/READY，QUEUED撤回保留CANCELLED及原attempt，活动attempt只重新归属
owner、不因恢复自动派发。RuntimeTopology墓碑改为纯身份，不留旧定义/宿主工厂。
新增内部显式保存revision0根及生成scope身份入口，恢复格式2后后续保存不降版。

同时修复捕获后的延迟编码读到后来改图的问题：图定义引用与拓扑/节点数据同批
捕获，编码时使用固定引用；初始根plan与effective图可分别交给原协调器恢复。
首批49通过，扩展矩阵因测试List<?>可变副本泛型导致编译失败0测试，修正后134
通过；该夹具失败原件保留。

扩展真实反例发现恢复后再替换未来节点，会丢失历史分支选择，把原未选中的输入
错误改为SUCCEEDED。34中1失败原件保留；新格式保存选择并与图端口/边状态交叉
校验，旧格式从原已保存边状态重建等价决定。修复118通过，扩展204通过；再补
revision0根/子scope身份连续保存后的JDK17相关205、重建JAR全部消费者83通过。
该候选全库采集的失败与中断情况见上节；完整组件合同见CHECKPOINTS的新章节。

随后兼容复核发现解码器新增固定256字符限制，误拒宿主GraphLimits允许的300
字符活动/退役节点，49项中2实际错误原件保留。现删除额外长度限制，仍受原图
及JSON快照限额约束，145相关通过。首次复验误选不存在GraphLimitsTest被采集器
拒绝，0测试原件保留；实际GraphPlanTest复验成功。此修正晚于上面205/83/正在
跑全库的冻结候选，不能将前一源码快照当成当前代码的全量结果；长标识修正后的
真实JAR另批83通过，全库失败和中断原件均保留。

这批组件没有开放持久演进入口：仍需保存全部生成正文/manifest、操作去重与控制
状态、审批和完整累计账本，再纳入原StoreCommit确认/派发与跨重启预检。不能把
协调器JDBC往返、原静态Agent恢复或以前的强杀矩阵当作新生成图已耐久。

### 初始计划、有界查询及持久确认视图（2026-12-01追加）

初始plan在PATCH后被替换的真实反例1失败已保留。NodeSnapshotIndex现在独立保留
初始计划，当前结构通过effectivePlan(scope)及topologySnapshot(scope, afterRevision)
查询。新增GraphEvolutionCursor/Query/Page/Snapshot，游标绑定run与最新更新序号，
每页条数/整个UTF-8 JSON字节有限；单条装不下明确拒绝，不能空页循环。每个逻辑
操作只保留最新元数据，不复制正文/参数/结果或Throwable。源attempt、固定阶段、
摘要、接纳与固定原因可查询；结果只给稳定引用。

阶段事件走原EventJournal，最终状态先于运行终态，幂等请求不重发，取消迟到不
改变终态。Metrics只用mode/phase/reason枚举。事件环淘汰历史后仍可查操作索引。
查询组件及相邻97通过，补静态/旧构造句柄后JDK17专项98、真实JAR全消费者83
通过。查询候选JDK21全库1933全部通过；这是后续预算/确认帧修改之前的候选，
不把它沿用为后续代码的全库结果。中文合同见GRAPH-EVOLUTION-OBSERVABILITY。

随后真实JDBC阻塞提交发现持久句柄没有拓扑视图，36中1错误原件保留；现将拓扑、
计量及操作索引冻结副本纳入原CommittedRunView.Frame，确认后一起发布。新帧不持
活索引引用，查询与字节/游标约束沿用同一实现，候选修改不改变已捕获帧。真实
提交/静态暂停恢复及组件82通过，再补阶段/指标不早发、冻结帧不漂移与历史不重计
后的149相关全部通过。生成正文和拓扑持久事务未接线，入口仍明确拒绝。

### 累计账本资源快照起步（2026-12-01追加）

四模式实际资源checkpoint往返反例4项全失败：旧格式遗漏EvolutionBudget，恢复
后的账本和计量消失。现仅使用过演进/校验账本的资源快照导出格式2，追加严格
版本化纯计数字段；未使用演进的静态格式1字段和路径保持。解码先核字段、整数
边界及跨计数关系，再获取原全局节点/attempt/wait额度；失败回滚，未发布计量。
恢复保留校验尝试、已花提案/字节、结构/段数/重写、最大深度与代际。不能恢复
原内存候选token，未提交实例预留仍不能导出。恢复后仍遵循宿主较小限额。

首次修复48通过，扩展计数篡改/降版/缺字段/全局准入回滚、静态旧格式和相邻
owner/Agent/JDBC恢复后208相关通过。此后确认视图149相关也覆盖账本。它只是
原资源组件格式接线，不证明生成结构已落盘：OwnerCheckpoint仍禁止演进结构
导出，持久演进入口继续拒绝。完整事务与强杀仍是T13-18至21必需工作。

### 统一结构成本与内存累计账本（2026-12-01追加）

真实反例`evolution-private-template-cost-red`覆盖四种模式×累计节点/边上限，共8项
中6项失败：非PATCH三模式只按根graph.nodes/edgeCount累计，连续工具计划实际
包含的四节点私有子流程被漏计，第二份超额计划仍执行SDK。PATCH两项按原递归
成本正确拒绝。原失败保存，修复后80相关通过，不能将旧1891全库算成本批通过。

编译器现在输出GraphStructureCost(nodes, edges, templateDepth)，使用原纯元数据
递归校验结果，包含私有组合、引用FanOut和Loop的每个声明，不执行工厂、不乘
潜在孩子数。保留原Compiled三参及CompiledPatch七参构造入口。只更新绑定的PATCH
也计算保留节点的模板，删除仍计修改单位，不退此前成本。完整祖先+模板深度在
新工厂执行前拒绝，避免父工厂已执行后才在展开时发现过深。

计数已收敛到原RunResources拥有、原owner更新的EvolutionBudget，覆盖提案/校验/
字节、已应用节点边、图段、重写和最大深度/代际。先构造候选、成功接纳再提交；
失败编译/权限拒绝保留提案处理量，未接纳结构不扣已应用成本，幂等回执不重复。
PATCH实例预留改为真正新增或替换的代际数，私有模板真正展开时才进原实例额度，
删除不新增实例；临时预留、结构定义成本和实际节点/attempt三者明确分开。

`handle.graphEvolutionUsage()`提供不可变纯计量快照，未使用演进返回empty。句柄只
持快照原子引用，不捕获RunResources；运行资源关闭归还全局额度后，累计实例数/
attempt和结构值保留，候选回滚为0。当前持久生成入口仍明确拒绝，尚未开放其计量
恢复，不把普通静态恢复当作新增账本已持久。详见[预算合同](GRAPH-EVOLUTION-BUDGET.md)。

统一接线110、组件及资源113、查询/回滚113和扩展143相关均通过；查询首轮夹具
括号笔误编译失败0测试保留。扩展批验证四模式精确结构/物理计数、终态保留、
删除/代际、幂等重送、坏提案计费、取消不返、祖先深度0工厂及真实排队Actor停止
确认期间的临时预留/CAS/撤权/期限/关闭。新真实JAR四模式查询消费者已加入，当前
源码冻结后`evolution-budget-full-jdk21`全库1918、`evolution-budget-focused-jdk17`
专项143及`evolution-budget-jar-jdk17`真实JAR全消费者79全部通过，0失败/错误/跳过，
三批source-snapshot完全相同。binary/sources/Javadoc重新构建，JAR四模式实际读取
计量；原Agent/HTTP/持久消费者及原强杀全库继续通过。本批不代替新增生成拓扑
持久恢复或最终双JDK全库/性能/长稳与独立交付。

T13-16继续进行中：还需跨所有入口的完整累计矩阵、持久计量/恢复、最终性能与
依赖退出；T13-17的有效计划/操作分页/事件与指标也仍为必需，不能只因有计量
查询就提前裁定整个资源和观测任务完成。

### Agent真实工具适配及同轮账本（2026-12-01追加）

`AgentGraphPolicy.of(evolution, adapters)`及`withToolAdapters`把公开任务版本显式映射
到Agent允许的ToolRegistry版本。别名可以等于工具引用；不允许覆盖已有任务版本。
实际只读能力通过原ModelRequest提供。新工具合同通过冻结组合能力进入原策略，
不扩大原效果/mode/限额，内部授权、预留、SDK和收集任务不能被模型直接引用。

config.arguments与inputBindings.arguments合并后的真实参数才进入原工具schema、
固定grant及ToolAuthorizer五阶段检查。requiresApproval走原事件等待，绑定实际
调用参数、权限、会话合同、真实等待attempt及到期时间，计划审批不代替它。SDK
准备和实际发起前都复查授权及有效期；回调期间过期不能调用SDK。原toolTask与
Invocation继续负责类别准入、intent、取消、UNKNOWN、未发起退款及迟到实际结算，
没有另建Engine、SDK线程池、执行队列或独立预算。

原AgentSessionState新增格式5的batchTurns，工具批次按原已完成模型操作累计
maxCallsPerTurn，并核对工具预留位于所属模型和下一模型预留之间。批次数以原
maxToolCalls有限约束，不再把“一轮只有一个scatter批次”当成动态工具限制。
普通3/4路径默认保持；启用适配器的普通CallTools也走格式5，同一费用、工具并发、
Agent并发及外部类别限额继续约束，未准入明确拒绝，删除/取消不返还调用次数。

先行99、真实工具117及扩展159相关通过。扩展首轮153中1失败是夹具错误地要求
效果未知时外部许可归零；修正为owner释放/未知许可仍占用，原报告保留。两次
无效测试选择和CONFIRMABLE/PublishedGraph两个编译夹具错误均保留0测试报告。

随后实际发现父重试缺陷：内部FanOut路径含父attempt UUID，按私有reserve节点取
batchKey会在父重试时为同一未知操作重新预留并再次调用SDK。首个输出schema反例
属于不可重试错误，只证明夹具未触发重试；修正后的31项红例有1实际重复调用
失败（期望1、实际2）。现改为宿主公开工具节点的稳定身份（含generation）决定
batchKey，私有路径变化不能重新授权SDK；修复后160相关全部通过。

证据覆盖四模式各5个实际工具节点/输出绑定和两轮模型、四模式各两次写工具参数
审批、原计划审批后仍逐工具批准、各阶段撤权、准备后撤权退款、回调期间过期、
阻塞授权取消、并发/精确工具/费用/同轮调用限制、未知效果和取消后迟到结算、
嵌套规划节点生成工具图、格式5普通Agent路径JDBC暂停恢复及坏关联纯数据拒绝。
公开四模式读/写模拟JAR示例及中文合同已补。当前候选`agent-graph-tools-full-jdk21`
全库1891项、`agent-graph-tools-focused-jdk17`相关160项和`agent-graph-tools-jar-jdk17`
真实JAR全消费者75项全部通过，0失败/错误/跳过，三批source-snapshot完全相同。
消费者从重建的binary JAR加载新API，四模式各执行读工具链和两次参数审批写链；
同批构建sources/Javadoc，旧消费者与原持久/HTTP/Agent也通过。该批不替代后续
生成拓扑恢复、最终双JDK全库/性能/长稳及独立交付验收。

详见[生成图工具合同](AGENT-GRAPH-TOOLS.md)。仍待生成拓扑本身的持久授权/审批/
原子图结构/账本恢复、强杀、归档及最终资格；格式5普通路径恢复不能替代它。
T13-15仍为进行中，不把本批SDK流程专项当作整个新增范围完成。

### 宿主组合任务基础（2026-12-01追加）

已加入`TaskRegistry.registerComposedVersion`，把公开确切任务与冻结私有FanOut子流程
绑定，ActorAgentGraph自动安装声明并拒绝同名替换和非末位组合任务。模型仍决定
外层图的节点组合、依赖及绑定；私有控制任务不进入模型可直引白名单。

组合模板、配置、图引用及限额形成compositionHash并进入策略和manifest格式3。
编译在只读元数据上递归计入私有节点/边/深度，检查确切版本、效果、重放安全及
无效果停止合同；普通同级FanOut不能借私有权限。内部合同冲突拒绝，纯编译不运行
工厂或SDK。新增SINGLE_CHILD显式结果模式使用原owner，只导出单孩子图的显式投影，
经过父输出绑定/schema及原字节限制；默认聚合和默认计划哈希字段保留。

首批`task-composition-foundation` JDK21共66项通过，含生成图真实组合执行、单worker/
单Actor许可、下游取值、失败/输出超限、取消迟到，以及静态组合图在私有事件等待
中暂停恢复且父/等待工厂不重复。追加私有同级权限/内部合同冲突/默认计划兼容后，
当前候选`task-composition-full-jdk21`全库1851项、`task-composition-focused-jdk17`
相关69项、`task-composition-jar-jdk17`真实JAR全消费者71项全部通过，0失败/错误/
跳过。三批source-snapshot完全相同；消费者确认从jar加载新公开API并执行运行时
生成图里的组合能力。重建binary/sources/Javadoc，不沿用旧制品。详见
[组合任务合同](TASK-COMPOSITION.md)。

该先行基础候选当时尚未接入Agent ToolRegistry、实际参数审批及原费用，后续
真实工具进展见最上节。静态组合图的FanOut恢复不等于生成拓扑持久恢复；T13-15及T13-18至21继续
保留原必需范围，不以本批基础验收替代完整任务退出。

### 操作级嵌套授权与统一审批（2026-12-01追加）

当前根及嵌套计划都使用原owner的同一协议，替代下节早先仅覆盖模型提案的专用
plan.wait/plan.approved路径。GraphEvolutionPolicy可配置GraphEvolutionAuthorization，
合同包含确切TaskReference、有限回调timeout、可选审批timeout和事件字节额度。
合同进入policyHash及只读capabilities；纯编译不调用授权器或业务工厂。未配置的
静态图与原默认hash不变。inheritEvolution显式继承同一冻结授权合同，不能降权绕过。

原EvolutionExecution在BEFORE_COMPILE、AFTER_APPROVAL、BEFORE_APPLY调度原worker
执行授权；直接PATCH撤回排队派发且收齐停止证明后，以BEFORE_COMMIT再次复查。
每次请求绑定实际sourceAttempt、完整提案、当前拓扑revision及policyHash。回调
timeout/总deadline/attempt期限/审批期限由原owner消息和定时器控制，宿主回调忽略
中断时仍不能阻塞取消或提交迟到允许。回调异常不记录宿主正文、cause或凭证。

审批复用原eventWaits、WaitSnapshot/signal及RunResources等待额度，节点仍处于
CHILD_WAIT，不创建新Job、Engine或执行线程。metadata.kind=graphEvolutionApproval，
hash绑定实际attempt（含run/scope/轮次/代际/owner epoch/attempt UUID）、完整
proposalHash、能力和授权器版本、wait UUID及期限，不含图/业务参数正文。每份新
计划独立审批；批准后重授权、编译后重授权，排队停止确认后仍查权限/TTL/期限。
拒绝不执行新工厂；操作回执重送只复用已完成事实，不再次请求审批或扣处理额度。

AgentGraphPolicy.withAuthorization现在编译成上述操作合同，固定会话scopes及原
GraphEvolutionPolicy已有授权采用交集，批准要求取并集，timeout/字节上限取更小者。
Agent外层专用图审批节点已移除；模型原始决策及预算仍留原AgentSessionState，
生成节点返回的新计划在相同owner重新授权审批，不需要模型再输出一次。
公开AgentGraphApproval纯数据类型保留构造器兼容，不再用它启动另一条执行路径。

证据包括四模式各3次连续新计划/3次独立审批、旧scope hash拒绝、嵌套各阶段撤权、
宿主阻塞/timeout/取消/异常、等待释放、回执幂等、停止确认后撤权以及Agent三层
新图仅2次模型调用/原费用。基准相关128、JDK17真实JAR53和JDK21全库1826通过。
继承普通图审批的后续限额复核发现：Agent无额外授权或不要求审批时会沿用过宽的
普通图timeout/字节上限。5项反例中2断言失败/2实际等待超时，原件保留；修复为
无论是否附加Agent授权都取更小限额，当前JDK21相关111/JDK17专项43及重建真实JAR53
通过，三批source-snapshot相同。原更小限额和两边授权器拒绝权继续保留。1826全库
属于此收窄修复之前，不当成修复候选全库通过。
Agent迁移首轮70中12旧名称/错误码/时机夹具断言失败，以及一次checked异常编译
失败原件均保留，修正后另批70/77/73及128通过，未放宽工厂/权限/期限断言。

此阶段当时尚未交付工具实际参数审批/费用账本，后续接线见最上节；持久生成图
授权/审批恢复及完整最终资格仍未完成。
本节证明嵌套操作协议接线，不据此提前裁定整个T13-15或新增24项完成。

### 本轮模型计划授权与审批（2026-12-01）

以下为前一候选的实现和证据记录；其中专用外层图审批路径已被上节统一owner协议替代。

`AgentGraphPolicy.withAuthorization(new AgentGraphAuthorizationPolicy(reference, scopes,
requiresApproval, authorizer))`显式配置本轮模型计划的宿主授权。scopes先与固定会话
grant取约束；动态回调只能返回允许/拒绝，不能扩大权限。回调在原worker执行，
owner可在宿主策略阻塞时继续处理取消。回调异常不传递宿主消息或cause。

授权阶段为DECISION、BEFORE_WAIT、AFTER_APPROVAL、BEFORE_EXECUTION。最后一个阶段
在外层plan和隔离execute各复查一次，防止外层排队后继续沿用旧允许状态。
审批走原WaitRequest/WaitSnapshot/signal；等待释放worker/Actor许可。审批hash绑定：
完整proposalHash（含文档、mode、revision、typed parameters）、目标run/路径/轮次/
代际、能力policyHash、授权器确切版本、所需权限、审批ID和有效期。不公开图正文
或参数。模型schema不接受审批token、失败政策或宿主接纳期限。

发现真实反例：在隔离execute回调开始时审批有效，宿主策略返回时审批已到期，但
原先只检查回调之前，导致继续执行。19项中1失败原件保留；新增回调返回后的完整
绑定/有效期复核，114相关通过。新owner `admissionDeadline`进一步覆盖提交后等待
compiler和排队派发停止确认的时间：原Actor timer可在编译池持续阻塞时按期拒绝；
最终安装前再复核，不以Agent提前检查替代owner。已接纳图继续原运行deadline，
不因接纳期限到期取消；原回执过期后仍可幂等复用，不发起新准入。

owner期限78相关及真实排队Actor停止确认期间过期76相关通过。JDK17真实JAR/HTTP/
Agent合同53项通过，公开示例见`examples/consumer/src/main/java/example/AgentGraphApprovalExample.java`。
当前JDK21全库另批运行；此前1780全库只属于前一候选。

本轮首次JDK21全库1807中1文档夹具失败：README新Java片段未登记，原5例断言发现
实际6例。现已加入真实提取/编译/运行夹具，六例均实际执行；26相关专项通过。
采集器从该修复起把README纳入源摘要，防止仅有Java源码摘要而漏记文档测试输入。
工具首轮18中2临时项目缺README错误原件保留，修正后18通过。最新JDK17真实JAR53
通过，与全库v2候选source-snapshot逐字相同且含README；全库v2为1807项全部通过，
0失败/错误/跳过。本候选不等于最终双JDK库全量，也不裁定T13-15完整完成。

该候选尚未完整交付：当时授权和审批只覆盖本轮模型返回的计划；生成节点之后再次
返回的计划仍待逐次授权/审批。该缺口现由上节owner协议补上；工具适配仍未接入，
图任务白名单不等于ToolRegistry的实际参数审批、动态撤权和费用账本。T13-15继续
进行中，后续必须完成这两条路径及持久接纳后的授权/审批恢复，不能提前裁定完成。

### Agent模型计划执行与有限修正（2026-12-01）

`AgentDefinition.withGraphPolicy(AgentGraphPolicy.of(policy))`显式开启计划能力。
ModelRequest新增只读graphCapabilities及actionSchema；旧构造器和默认请求形状保留。
HTTP示例仅启用时附带上述纯数据。默认Agent图定义hash与前一发布JAR逐值核对，
仍为`9bdafe22426ef09efa99e0e44ce1b4fd86d1b08a1959fea13b8e1c84511237d1`。

AgentController增加plan/after.plan分支。单入口scope中的execute节点将本次模型
GraphDocument/Patch交原owner编译执行；子图形状来自模型正文，只有宿主任务能力
提前登记。入口scope隔离Agent外层循环，四模式使用同runId、资源、取消及期限。
模型不能移除agent.loop或修改模型/预算/授权控制。CONTINUE可以在入口尾部合法接续。

`GraphEvolutionRequest.FailurePolicy.RETURN_OUTCOME`由宿主显式设置，模型不能指定。
回执区分COMPLETED、REJECTED、EXECUTION_FAILED；已接纳后失败保留接纳事实并硬终止，
不将可能已发生的效果交回模型自动重跑。格式/结构/CAS等可修正错误仅返回固定reason，
默认允许2次修正。权限、预算、取消、期限错误硬终止。解析器/编译器明确区分LIMIT、
FORBIDDEN_CAPABILITY、INPUT_CONTRACT和CYCLE，避免把预算拒绝当成格式错误。

after.plan反馈含操作ID/内容hash/模式/状态及有界真实输出；超过上限则明确
outputOmitted，不重复执行。session格式4仅在存在反馈时启用，按after.plan身份保存
反馈hash和是否消耗修正次数；重复交付不重复计数，hash冲突拒绝。原模型费用继续累计。
revision/hold/continue边界等前置拒绝也预留操作和处理额度，重复操作复用拒绝回执。

实际证据：四模式各1/3/9节点、单worker/单物化许可、错误计划→修正成功、连续错误
耗尽、权限/限额硬终止、已接纳执行失败不修正、session4 JDBC往返及重复计数、原
patch/幂等/解析合同共143相关通过。首轮123中1个测试夹具未声明任何可执行能力，
被正确入口拒绝；失败原件保留，修正夹具后v2复验。该证据不代表完整Agent交付：
工具适配及动态授权/审批、固定模型源与生成拓扑持久恢复仍是必需待项。

后续追加：生成节点继续返回4代新图的42相关通过；同runId、单worker/单物化许可，
模型仅最初和最后两次调用。`AgentRuntimeGraphExample`已进入JDK17 host-versions真实
JAR消费者，四模式各1/3/9加HTTP模型往返47项通过。HTTP客户端实际发送允许能力和
响应schema，服务返回计划，经原owner执行后再发起下一模型请求。例子只使用公开API。
完整恢复、工具授权/审批与最终资格仍未完成。

当前候选JDK21首次全库1779中1发布引用诊断位置兼容回归：新增LIMIT分类把
`/graphRef`位置改为`/nodes`。现已恢复原位置且保持分类，81相关专项通过；失败
原件保留，修复后新批次JDK21全库1780项0失败/错误/跳过。该批次与JDK17真实JAR47
的source-snapshot逐字相同；包含原持久/强杀合同，但新增生成拓扑持久化尚未实现，
也不能称作最终双JDK库全量或本轮全部完成。

### 可执行图文档

GraphDocument是纯数据文档，保存完整schemaVersion=1图结构、确切任务版本、配置、
绑定及schema。`of(Values)`深冻结，`toValues/fromValues`带documentVersion=1，
保留Byte/Short/Integer/Long/BigInteger/BigDecimal/Float/Double及负零。
contentHash使用带类型、保留顺序的现有配置摘要；外层字段固定插入顺序。

`parse(String)`是普通JSON版本信封，沿用原数值解码规则；它不承诺普通JSON能表达
Java Byte与Short等类型差别。需要类型保真的持久往返使用值信封及原存储编码。
`JsonGraphParser.parseDocument`与原parse共享同一拓扑/schema/配置/绑定校验核心。
纯编译不调用业务工厂；GraphPlan.toJson仍是脱敏元数据，不冒充完整可执行正文。

### 能力策略与绑定清单

GraphEvolutionPolicy固定TaskRegistry/GraphRegistry快照、确切任务与发布图允许集合、
mode/effect/handler版本及有限额度。默认没有演进mode，也不允许UNKNOWN效果。
GraphBindingManifest保留生成文档hash、编译定义hash、policyHash和确切任务/schema/
effect/recovery及图引用，版本信封只读且拒绝多余字段/重复绑定。
嵌套引用递归验证，发布图不能偷偷提供同taskReference却与宿主不同的descriptor。
持久编译要求有恢复合同，但运行时持久接线仍未完成，不能据此宣称可恢复。

### 原运行内生成结构

`ActorAgentGraph.Builder.evolvingNode`声明该节点可用的演进能力。
同步/策略任务通过`context.requestGraphEvolution`，异步任务通过
`TaskOutcome.evolving`返回纯数据请求，原公开TaskOutcome/Node构造器继续保留。
控制动作与FanOut/Loop/事件等待及分支互斥，必须是节点最后动作且post成功才接纳。

原JobActor在同一runId中把校验送已有界compiler池，回到owner后复核身份、预算和
参数，再创建原协调器childScope。父CHILD_WAIT释放worker和节点Actor许可，子图
复用原资源、取消、deadline、事件与结果合并；没有新Engine或临时线程池。
`GraphEvolutionResult.from(ctx.input(parent))`读取受限结果包装。

当前已接线四种形式的内存执行路径（均尚有完整验收待项）：

- EXECUTE_SUBGRAPH：本次生成的完整节点/边，完成后返回原后继。
- REWRITE_SELF：当前Task退出，由本次生成结构承接，支持显式授权的递归生成。
- CONTINUE_WITH_GRAPH：仅允许scope尾部控制点，所有其它节点已终态且无原后继时进入新段；原run/deadline有效，段数有硬上限。
- PATCH_SCOPE：使用GraphPatch构建当前scope未来结构候选，原coordinator同次接纳源结果和新拓扑；允许从未签发attempt的PENDING/READY目标，以及首次QUEUED且worker尚未领取的派发。已领取目标保持拒绝。

生成文档节点用`inheritEvolution:true`申请沿用原冻结能力，宿主还必须显式设置
`allowNestedEvolution(true)`。文档不能自己声明新的策略或扩大能力。
新段结果保留最终段导出，避免32段接续把所有历史结果包装层层嵌套；原节点状态
仍留在受累计节点/attempt限制的索引。普通嵌套子图仍受深度及输出字节限制。

新增policy参与计划定义身份。只有声明演进能力的图导出格式11；旧静态图仍导出
格式10，旧固定hash及公开API合同继续回归。

## 当前证据

| 批次 | 实际范围与结果 |
|---|---|
| evolution-document-contract-red | 原3项均因缺GraphDocument错误，保留 |
| evolution-runtime-entry-red | 原3项均因缺演进请求/mode类错误，保留 |
| evolution-gap-audit | 核对上述原XML/报告及摘要，12检查通过；只验合同缺口，不验运行时 |
| evolution-document-core | 新文档与原JSON/绑定/限制/hash 66相关通过 |
| evolution-document-validation-v2 | 类型/冻结/默认槽/错误文档/限额和原合同83相关通过 |
| evolution-capability-policy | 能力/manifest/嵌套引用与既有注册/发布合同41相关通过 |
| evolution-control-entry | 新入口、策略、JSON/hash及异步相邻52相关通过 |
| evolution-runtime-subgraph | 新图一次运行内执行与原异步/hash等34相关通过 |
| evolution-nested-segments | 3次自身重写/12段接续及相邻81相关通过 |
| evolution-control-compatibility-v2 | 32段接续、互斥双顺序、冻结、旧API/hash及控制34相关通过 |
| evolution-generated-jar | JDK21 host-versions真实JAR ConsumerTest32项通过；新增1/3/9运行时搜索形状求和，直接检查JAR加载 |
| evolution-adjacent-runtime-contracts | 当前生成/控制/权限及原FanOut/Loop/等待/持久相邻/句柄/公开API共160相关通过，未跑全库 |
| evolution-topology-candidate | 不可变拓扑候选6组件及相关26通过；未接原owner的PATCH_SCOPE |
| evolution-topology-current | 夹具名称简化后的文档/拓扑/新图及API相关39通过 |
| evolution-topology-factory-isolation | 追加宿主工厂equals/hashCode/toString零调用守卫，7拓扑组件及相关23通过 |
| evolution-nested-policy-fence | 已允许发布图不能携带比继承策略更强的嵌套policy，7策略/7拓扑及相关运行/控制/hash/API共30通过 |
| evolution-patch-data-overlay | 首轮34项中1错误：removeEdge错误要求被删除源仍存在；保留原件 |
| evolution-patch-data-overlay-v2 | 补丁数据/原文档/控制34相关通过，复用严格解析、匿名工厂零调用、七类操作及类型保真 |
| evolution-patch-runtime | 首轮48项中3失败1错误，来自绑定读取/Actor容量/依赖声明序/冻结分支端口夹具；保留原件 |
| evolution-patch-runtime-v2 | 48相关通过：实际同步/异步PATCH、区域回接、READY撤回、失败无部分改动、无关在飞跨修订完成、原生成/分支合同 |
| evolution-patch-generation | 117相关通过：连续两次修订、NodeIdentity代际/旧代际拒绝、必需参数缺失不接纳、原身份/Agent/checkpoint/API |
| evolution-dispatch-claim-revoke | 误选不存在AsyncTaskTest，Maven前拒绝、0项执行；原件保留 |
| evolution-dispatch-claim-revoke-v2 | 104相关通过：1000次领取/撤回竞争、批次整体拒绝、资源拒绝不撤回、真实WorkScope队列及原异步/Agent/生成图 |
| evolution-owner-queued-revoke | 23相关通过：原owner撤回已派发真实节点Actor；worker领取前失去派发资格，原factory零调用、替代节点成功及许可归零 |
| evolution-topology-dispatch-full-jdk21 | 全库首轮被300秒采集上限中断，保留maven/source/部分XML；不能算通过 |
| evolution-topology-dispatch-full-jdk21-v2 | 全库1616项，5个工厂释放失败；诊断索引错误持有可执行RuntimeTopology，原件保留 |
| evolution-topology-retention-fix | 改为纯UUID/声明序/计划元数据索引后，原释放/改图相关30项通过 |
| evolution-topology-data-only | 新增动态原/生成工厂payload回收守卫及原释放等31项通过；公开拓扑和结果仍可查询 |
| evolution-topology-dispatch-full-jdk21-v3 | 当前JDK21全库1617项全部通过，0失败/错误/跳过；包含既有强杀回归，不代表新增持久图能力已完成 |
| evolution-patch-jar-jdk17 | 当前JDK17 binary/sources/Javadoc重建及host-versions真实JAR消费者33通过，含1/3/9未来区域替换/绑定及活动/退役查询 |
| evolution-operation-receipts | 操作回执首轮因夹具Values.of(int)不存在而编译失败，0测试；保留原件 |
| evolution-operation-receipts-v2 | 32相关通过：预留/同内容等待或复用/异内容冲突、旧revision回执及3个新JVM提案hash一致 |
| evolution-operation-failure-cancel | 37相关通过：失败回执、post不预留、源输出校验失败不重跑已执行图、共享操作取消迟到及原相邻 |
| evolution-capture-timeout | 采集器配置1秒实际超时，记录exit124/success=false与原件；0项业务测试，仅负向工具验证 |

## 当前拓扑组件

RuntimeTopology保存不可变revision、节点instanceId/单调声明序及旧实例墓碑。
prepare核对scope身份、source活动状态、expectedRevision与目标PENDING/READY且从未签发
attempt；QUEUED需要原worker领取围栏提供撤回资格，运行/等待/重试/终态不能假装未来节点改写。无关活动节点保持
原实例。准备失败不会改动原对象，候选定义仍做原拓扑/绑定/原GraphLimits校验。
ActorAgentGraph.withNodes只创建新图定义，不直接影响运行实例；不调用宿主工厂的
get/equals/hashCode/toString。此组件已接原owner派发，scope业务读取通过coordinator当前图
获取重试/控制定义，不再读取原始提交图。NodeIdentity新增generation并保留四参数
构造器（默认0）；attempt和Agent幂等键包含新代际，静态零代际保持旧键和编码。
旧代际即使伪造同attempt UUID也拒绝。完整持久修订仍未验收。

## 内存补丁API

GraphPatch是patchVersion=1的冻结纯数据事务，支持addNode/removeNode/replaceNode、
addEdge/removeEdge、updateBindings、replaceRegion。新节点使用GraphDocument相同的节点
字段与确切TaskReference；updateBindings可显式更换dependsOn、inputBindings、outputMapping
及schema。replaceRegion提供明确remove集合、新nodes及按目标ID的reconnect绑定调整。
不会按节点前缀推断区域。改边不自动把必需输入替换成null；最终拓扑、绑定和原
GraphLimits统一验证，任何错误都不安装候选。已经执行的branch端口声明继续冻结。

```java
var patch = GraphPatch.builder()
    .replaceRegion(Set.of("draft"), List.of(verifyNode, composeNode),
        Map.of("deliver", Values.of("dependsOn", List.of("compose"))))
    .build();
context.requestGraphEvolution(GraphEvolutionRequest.patch("plan.1", 0, patch));
```

新建/替换节点在原有compiler池绑定允许任务，未改动的匿名原工厂及原policy/schema继续
保留。source仍为已执行控制边界，不允许删除source；操作失败原拓扑不变。候选编译
期间其它区域可能开始，owner接纳时重新检查TARGET_STARTED和拓扑revision。无关节点
完成不会改变topologyRevision，也不因旧修订而一律拒绝其合法attempt完成。

JobHandle.topologySnapshots()返回按scope路径的只读快照：revision、当前plan、活动实例
和retired实例。instanceId和declarationIndex区分逻辑ID被替换前后；移除未执行实例仍
保留原PENDING/READY状态，不假报SUCCEEDED/SKIPPED。nodeSnapshots仅包含各scope当前
节点，不再保留已移除实例的同名活动条目。原定义和先前查询快照仍不可变。
补丁源的graphEvolution回执result含topologyRevision，普通源贡献不因回执自动改变。
当前新增查询仅对内存句柄接线；持久句柄及归档需后续同事务持久支持。
诊断索引只保存UUID/声明序/GraphPlan元信息和节点状态，不能持有RuntimeTopology或
ActorAgentGraph/工厂/policy注册表；这些执行对象只属于活动owner。全库曾实际发现
5个释放回归，修复后追加动态工厂回收守卫，不靠放宽GC断言处理。

## 排队领取与撤回

DispatchGate.Lease有ISSUED、CLAIMED、FINISHED、REVOKED四状态。原Pipeline.start在任何
工厂、pre、绑定或业务调用之前领取，worker和owner批次撤回共用每run的一把围栏。
撤回批次先检查全部目标，再做原资源准入，最后整体撤回并安装候选；任一目标已经
CLAIMED/FINISHED或资源拒绝，不撤回其它目标。NodeStarted尚未到达不作为撤回证据。
旧work沿原stopAttempt/NodeActor取消，迟到消息不能匹配新代际；Actor许可在真实停止后
回收。退役QUEUED尝试记录CANCELLED，保留签发次数，不能伪装从未签发或成功执行。

真实owner专项用借入worker在第二项执行前设置栅栏，确保旧节点已派发但尚未领取；
原owner完成拓扑修改后，旧factory调用数仍为0，替代节点成功。该证据证明原派发
路径接线，完整多目标/关闭/超时/恢复矩阵和静态成本仍由T13-10/11/23继续验收。

公共API示例RuntimePatchExample已进入JDK17实际JAR消费者：本次参数决定1/3/9节点，
planner移除原draft、生成verify/compose、回接原匿名deliver的显式输入绑定。只预注册
任务能力，不预建整张模板；查询确认revision=1、原draft退出活动索引且退役历史存在。
本批次JDK21库全量与JDK17消费者分别验证，不能表述为最终双JDK库全量。
以上1617/33绑定607add85候选；之后操作预留/回执修改目前只有37相关专项，未以
旧全库结论替代新候选验证。

## 内存操作回执

EvolutionOperations由原owner持有，在发送compiler前预留(scope路径,operationId)。
身份同时绑定policyHash及GraphEvolutionRequest.proposalHash()：后者含操作键、mode、
expectedTopologyRevision、正文hash、类型保真的named/default参数。固定信封字段顺序，
不受新JVM的Map.of迭代种子影响；参数Integer/Long不同属于不同提案。

同内容重送在原CHILD_WAIT等待首次操作，或复用已结束的成功/失败回执；不会再次
编译、展开、派发或消费提案节点/验证/操作额度。异内容或能力不同显式拒绝。
补丁成功后重送原revision=0请求会返回原revision=1回执，不会再次修改当前图。
每个调用节点仍分别校验其输出schema并保留本节点普通贡献；某个调用节点的输出
校验失败不会忘记已经执行的新图，另一个调用者可以读取原成功回执。post失败的
请求未提交owner，不预留逻辑操作。

maxOperationsPerRun目前限制所有预留过的逻辑操作，包括失败操作；同内容重送不再
占额度。首次调用者拥有操作生命周期，其取消会取消原生成scope并使等待者收到
失败；跟随者不会延长首次操作预算。更多单独超时/跟随者退出/首调用者取消竞争
仍待专门矩阵。当前回执及预留仍为内存状态，不能作为跨进程幂等保证。

原错误选择器TaskRegistryTest被采集器在Maven前拒绝（零测试），保留首次批次，
用实际存在的选择器复验。首轮接线误写AttemptIdentity.token导致编译失败，改为id后
另批复验；互斥夹具未声明branch port导致1错误，修正夹具后另批通过，不改产品迁就。
所有批次不相加为完成度，不冒称双JDK全量或本轮长稳已完成。

## 区域屏障与按需hold

GraphEvolutionAccess由原TaskEventChannel提供有界异步owner请求，普通同步上下文和
AsyncTaskContext共享同一入口。snapshot返回当前scope的数据快照；prepareEvolution
可持有尚未签发attempt的PENDING/READY目标。无关节点继续执行，hold不另占worker
或Actor许可。hold有TTL、活动数/累计数/目标数上限，wall与monotonic期限共同约束，
完成、取消、重试、scope关闭及TTL到期释放；删除不返还累计hold消耗。

EvolutionRegion在图定义中声明name/controller/members/ttl。原owner在scope第一次派发
之前整体预留并安装入口屏障，故独立节点即使声明在planner前也不能抢先启动。
只有实际controller attempt可通过PrepareEvolutionRequest.region领取；领取保留原
leaseId和expiresAt，重复领取不延长期限。释放领取前屏障也检查controller身份。
无controller权限、未知/重复/重叠成员、TTL越界和增广控制依赖环在编译时拒绝，
全批超额度在任何工厂执行前拒绝。控制节点被分支跳过时及时释放，不等待TTL。

持有PreparedEvolution的补丁仍复核scope/attempt/revision/目标instanceId；不能修改
hold以外的已有节点，不能绕过其它hold或未领取屏障。接纳补丁时从候选定义移除
已消费或已释放的入口声明，保留其它有效区域，避免新修订重新武装旧屏障。
生成子图、FanOut子scope、Loop迭代共用原scope注册入口；当前专项已实际验证生成
子图内的区域领取和替换；后续又验证FanOut两个子scope同名区域/同操作键隔离、
Loop三迭代每轮重新领取并实际改图。仍不能据此宣称所有组合矩阵已完成。

GraphPlan只有声明区域时升格式12，静态格式10和无区域演进格式11保留。JSON正文
evolutionRegions使用严格字段name/controller/members/ttlMillis；controller必须继承
宿主确切演进策略，数据文档不能自行扩大权限。诊断仅保留数据与计划元信息，
已关闭的GraphEvolutionAccess不能保留工厂及运行时。持久模式在保存该状态之前仍
明确拒绝，不能把内存hold当作跨进程租约。

本轮hold原72专项通过；预声明屏障38及扩展45专项通过。追加释放权限反例实际
12项中1失败，修复后包含区域文档/原hold/操作回执/改图/引用释放等71相关通过。
环境路径错误、夹具编译/Actor名额错误及不存在测试选择器的批次保留；后续复验
另起批次。当前候选JDK21全库1661项全部通过，包含原强杀/持久/Agent以及新增操作
回执、hold和预声明屏障；不代表新增持久演进或Agent计划已实现。JDK17另重建
binary/sources/Javadoc并通过host-versions实际JAR消费者34项，其中RuntimeRegionExample
在原运行内持有独立区域，同时无关节点继续，用1/3/9实际生成节点与边替换并回接
deliver；PreparedEvolution直接从JAR加载。这不是最终双JDK库全量或独立交付，
不跨批次相加为完成度。

进一步新增首调用者/跟随者单独超时：跟随者退出不取消首调用者的生成图或遗忘
回执；首调用者退出取消共享图与等待者，生成任务迟到不修改已公开终态，33相关
通过。真实并发六次同revision不同补丁各只有一个接纳；FanOut/Loop上述组合及
原相邻31通过。新增累计hold耗尽反例5项中2失败，证明后续FanOut child准入异常
使owner通用失败、Loop将LIMIT误写为普通循环错误。已补显式错误传递和未启动
child诊断终态清理，修复后原FanOut/Loop/超时/CAS/区域81相关通过。
这次共享控制路径修复晚于2d9d5d13，全库与真实JAR结论必须注明各自候选；
最新JDK17全库1668项全部通过；新候选JDK21全库/真实JAR尚未重跑，不能把先前
1661/34冒称为新候选双JDK回归。各批次均未关闭仍有验收条件的T13-09或最终资格。

## 运行节点的停止确认与替换

宿主在原GraphEvolutionPolicy显式设置`allowStopping(true)`，上下文仍使用原
GraphEvolutionAccess。默认关闭，并且只允许同scope内确切版本PURE/READ_ONLY的
运行中、异步等待或排队任务；后续又接事件等待、重试等待和子图等待的专门终止。
匿名工厂、UNKNOWN与WRITE效果仍明确STOP_UNSUPPORTED。
这没有把所有写效果问题判定为已解决；更细的已知写停止合同仍列为必需待做。

```java
context.evolution().prepareEvolution(
    PrepareEvolutionRequest.stopping(revision, Set.of("old", "deliver"), Duration.ofSeconds(10)))
    .thenApply(prepared -> TaskOutcome.evolving(Values.empty(), Values.empty(),
        GraphEvolutionRequest.patch("replacement", prepared, patch)));
```

请求可以同时持有尚未签发的未来节点和需要停止的活动目标，但至少包含一个活动
目标。owner先完整检查权限、合同、scope、revision、重叠和额度，再发取消。
这是显式取消并准备，不是可回滚的业务执行：即使随后没有提交补丁或补丁无效，
旧方法也不会重新执行。结构revision仍只在真正接纳补丁时增加，已发生取消保留事实。

PreparedEvolution有NONE/STOPPING/CONFIRMED阶段和旧attempt清单。STOPPING仅表示
请求正在等待，不能当作替换许可。沿用原有限hold账本、TTL和计时器，不新建线程池；
actor与worker许可依原路径回收。原owner分别确认：旧Actor已经停止并归还许可，
全部start/resume工作代码已实际退出，全部SDK操作已正常明确结束或SDK明确确认取消。
SDK Stage取消、Future.cancel、中断请求和引擎废弃额度都不能单独通过这些条件。
取消后的旧完成/元数据在owner围栏隔离，不能激活后继或新代际。

确认后原节点先保留CANCELLED及原attempt，再签发CONFIRMED回执；随后同一次原
拓扑事务将旧实例移入retired并创建新generation。构造或修改公开回执数据不能提升
权限，owner只使用自己账本中同scope/源attempt/revision/leaseId绑定的确认事实。
停止等候及新图编译都消耗原job/attempt期限；确认不刷新hold的TTL。等到期限仍不能
确认返回STOP_NOT_CONFIRMED，晚到确认或SDK输出不能让失效操作再执行替代图。

原始证据：停止证明及相邻37、真实停止与代际39、权限/取消/伪造/批次等79、
保留旧SDK Stage/句柄/回执时的工厂引用释放及相邻27项通过。追加真实SDK方法
已经确认取消但executeAsync本身尚未返回的守卫，当前JDK21完整库1684项全部通过；
这些专项不是最终T13-12完整验收。JDK17重建binary/sources/Javadoc后host-versions
实际JAR消费者35项全部通过。RuntimeStopExample在同一原运行中确认SDK已取消及
worker/Actor结束，再生成1/3/9个节点及边替换已经启动的旧区域，回接deliver，
并查询原实例CANCELLED历史。这仍不是最终双JDK库全量/全部停止状态/持久演进验收。

### 控制等待与已退出scope的旧尝试

WAITING_EVENT先取消原waitId及等待预算登记，再等待旧任务的实际停止条件；旧事件
不能唤醒替代节点。RETRY_WAIT和已结束退避但尚未派发的READY节点先撤销RetryReady，
旧节点退休为CANCELLED，但最近尝试仍保留原FAILED/TIMED_OUT与签发次数，不能把已
发生失败改写为未执行。超时的旧SDK即使已进入重试等待，也须结束或明确确认取消。

CHILD_WAIT覆盖FanOut、Loop、运行时生成子图及嵌套控制：原cancelControl/abortScopes
收束当前后代，停止回执还必须等待全部旧后代的Actor、worker及SDK确认。
每个允许停止的运行持有有限的纯数据尝试索引：派发租约、声明效果许可及共享祖先
身份链。索引不保存可执行图、Task、Supplier或宿主回调；已确认项及时移除，运行结束
清空。静态无停止能力的运行不创建这些逐attempt记录，祖先身份链按控制节点共享，
不为每个后代重复复制整条链。

活动scope表不是停止证明：某个child因超时已退出时，SDK仍可能未结束。索引仍能
追溯它属于哪个控制attempt；未确认写调用使整个停止在取消前拒绝，未确认只读调用
也会继续等待。此前已提交的超时/失败节点事实保留，不随着父节点替换而改写。
取消共享图操作的跟随者只结束其等待；取消首调用者取消同一逻辑操作及等待者，仍
须确认原生成scope全部后代已停止。调用方继续使用原失败/取消输入处理合同。

控制等待首轮38项中5错误来自夹具：过早读取异步初始化节点与错误WRITE/REPLAY_SAFE
声明。第二轮1错误来自观察到节点WAITING_EVENT但wait登记尚未发布；夹具改为等待
owner快照回执后查询，不修改产品迁就断言。原件保留，随后扩展103相关通过；再补
已退出scope的只读SDK与共享操作角色，97相关通过。纯身份链候选JDK17全库1698项
全部通过；随后新建READY重试取消但不替换反例9中2失败，证明旧取消实例仍残留
ready队列。已在取消对应旧实例时同时移除READY项，修复后70相关通过，未取消的
无关READY工作继续可派发。修复后JDK21全库1700项全部通过；JDK17重建binary/
sources/Javadoc后host-versions实际JAR消费者36项全部通过，其中ControlStopExample
实际验证事件等待、重试等待与子图等待的停止、旧事实保留及新代际替换。
不能把修复前1698或870b4d39的1684/35当作修复后候选的双JDK库全量结论；
本批仍没有关闭已知写/其它hold/持久恢复与完整资格待项。

## 已知写任务的无效果取消合同

TaskDescriptor新增StopContract，旧四参数入口默认NONE。宿主仅可对确切版本WRITE
显式声明CANCEL_ACK_NO_EFFECT：工厂、pre/post及同步代码不提交效果；SDK明确取消且
证明未提交效果之后才调用acknowledgeCancellation。它不提供回滚，也不能由幂等声明
替代。仍需allowStopping授权及原Actor/worker栈退出证明。

AsyncOperations区分普通完成与取消确认，首次结算胜出，普通完成后不能补报取消。
停止证明给每个写步骤登记事实；同步写没有SDK证明不能替换，SDK普通成功或失败
都不能当成无效果取消。前序写调用正常结束后，即使下一步骤已开始或所在子scope
已退出，纯数据索引仍保留不可抹除的完成事实；整个停止批次在取消其它目标前拒绝。
取消竞争中普通写完成胜出则停止不确认，保持旧事实且不安装新代际。

合同纳入GraphPlan/definitionHash、能力hash及生成manifest。默认静态格式10和原
摘要完全保留，以前一候选真实JAR产生的常量回归；新显式合同计划格式13，manifest
格式2，旧格式1仍可往返，降版夹带新字段拒绝。公开旧构造入口全部保留。

evolution-write-stop-contract首批59相关通过；随后增加嵌套写后代/已完成写历史，
冻结候选JDK21全库1713项全部通过。JDK17重建binary/sources/Javadoc并运行
host-versions真实JAR消费者37项全部通过，runWrite示例覆盖1/3/9个新节点替换。
这不是新候选双JDK库全量、持久演进或Agent计划的完整验收。

## 持租约控制节点与未领取任务的停止

停止控制节点时，原owner先识别该确切attempt持有的按需租约、已领取区域租约及
尚未领取的入口屏障。新请求包含的成员先安装替换保护，再关闭旧租约；不在新请求
内的成员按原释放规则重新解析依赖。转交只允许同scope确切控制attempt，不会释放
其它控制节点的区域。转交成员沿用较早的绝对/单调期限，不能通过换owner延长TTL。
活动额度计算扣除本次即将关闭的租约，但新租约仍消耗累计次数，旧次数不退回。

停止UNKNOWN、匿名或未声明停止合同的WRITE任务时，若尚未领取，owner在同一
DispatchGate围栏中完成完整批次准入后才原子revoke；worker抢先claim则整批拒绝。
确认仍等待真实NodeStopped及许可归还，旧工厂/pre/业务零调用，撤回attempt消耗保留。
这个停止入口不等于直接PATCH的完整撤回确认阶段已经退出，后者继续单独补齐。

另外补获真实缺陷：已完成的UNKNOWN后代原来会因停止证明为空而清理记录，使其父
节点停止错误成功。evolution-completed-unknown-stop-red共7项中1失败保留原件。
现只有声明许可且证明成立，或明确REVOKED未领取的记录才能提前清理；未知效果即使
正常结束也不变成无效果事实，限制记录只随运行结束释放。

首批夹具patch()拼写导致未运行，修正后的7个新用例3失败/4错误暴露原缺失；实现
首轮缺导入未运行，修正后72相关通过。新增完整/部分租约转交、TTL/累计/私有区域
及UNKNOWN历史后，95相关全部通过；一次测试名预检失败未启动Maven，原件保留。
冻结候选JDK17全库1728项全部通过，JDK21重建binary/sources/Javadoc并运行
host-versions真实JAR消费者38项全部通过。HeldControllerStopExample实际验证两种
旧区域租约转交及新代际执行。未把前一候选JDK21的1713当成新候选双JDK全量。

## 直接PATCH的撤回确认与临时额度

直接PATCH遇到尚未领取的QUEUED目标时，不再于revoke成功后立即提交新修订。
原owner先给本次修改涉及的现存成员安装内部STOPPING保护，原子revoke全部队列
目标、撤销旧Actor/计时器，再收齐所有真实NodeStopped、许可归还及未领取证明。
这个内部入口只允许现有CHILD_WAIT控制操作使用，不放宽普通Task的公开hold入口。

确认后重新校验原source、topologyRevision、目标代际/状态、hold、输入/输出及累计
额度；同一次操作继续使用原operationId和编译候选。确认前不公开APPLIED、不启动
新工厂。CAS失败、取消、关闭、attempt/总期限或hold到期时保留旧队列撤回事实，
关闭内部保护和临时预留，不重跑旧工厂，也不把失败补丁记作新拓扑。

RunResources新增可提交/释放的临时节点预留。它参与同一run及全局准入上限，其它
并发展开也看见这部分占用；提交只转为正式累计消耗，不重复扣账。失败/取消释放
临时部分，已提交节点不退回。存在未提交预留时拒绝导出不完整的资源checkpoint；
普通无预留资源格式1及既有恢复路径保持原合同。

真实PostStop夹具阻塞worker.remove：原实现2项中1失败，证明Actor未结束就公开
修订。修复后76相关通过，再以两个排队目标逐项停止及额度竞争/提交/回滚验证53项。
期限矩阵96项中1失败发现初次校验过早clock.finish，导致停止等候不计attempt时间；
已改为初次只expire检查、真正提交才finish，修复后96项全部通过。取消/关闭与其它
控制节点先提交CAS的32相关通过，确认失败保持旧代际取消且不应用原候选。

冻结候选JDK21全库1740项全部通过；JDK17重建binary/sources/Javadoc并运行
host-versions真实JAR消费者39项全部通过。QueuedPatchExample仅用公开MerakEngine
及宿主池，实际制造领取前排队、直接PATCH、确认后替换和旧工厂零调用。
前一候选JDK17的1728不作为当前双JDK库全量；新增持久演进仍未接线。

## Agent图动作协议起步

本节记录历史起步阶段；T18当前已统一全部Agent动作到正式格式3，不再保留当时的动作版本1/2。公开严格schema与codec
绑定mode/document或patch、operationId/预期修订/命名参数；模型不能伪造holdId或
注入scope/工厂/执行器字段。Values往返保留配置数值类型，日志视图只含模式/键/hash。
GraphEvolutionPolicy.capabilities导出冻结的允许任务/图、配置schema/效果/恢复/停止
合同和限额，不导出工厂或图绑定配置。默认Agent仍明确GRAPH_PLANS_DISABLED，
恢复预检同样调用ResponseContract。首批37及最新54相关通过，含原恢复/SDK结算。
本历史阶段当时只有数据合同；实际ModelRequest能力提示、执行/反馈和修正的后续
进展见本文件前部当前实现，不能将本段当作当前能力限制。

## 必需剩余

四模式公开持久事务、原确认后派发、普通租约及入口屏障、原计划恢复和Agent审批/
反馈已经接线，实际范围和分层结果见本文件前部。已领取目标仍须显式停止并取得
完整证明；新普通STOP在本地栈尚未退出时的跨owner围栏仍有必需工作。

完整未来区域/CAS/hold/QUEUED竞争、生成任务收尾的取消/失败/重复绑定与坏收尾
组合、真实Agent专属混合历史树及更多嵌套组合仍须逐项验收。设计15.4其余真实
子JVM强杀、动态图正文归档及退休，以及最终完整功能候选双JDK/覆盖率/默认和
宿主真实JAR/性能/真实60分钟长稳/独立交付继续。未经这些门禁，不退出新增24项。
工作状态以TASKS为准，不把本批公开基础流程或相邻回归当作完整结构演进完成。

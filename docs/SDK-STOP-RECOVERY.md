# SDK停止恢复合同

本页保留分阶段合同推导；下文“须补齐/仍有必需工作”是当时记录。当前T13-18至21
及最终C22至24已逐项验收，真实强杀和完整交付证据以TASKS及最终清单为准。

本合同用于同一运行时内的图演进停止恢复，不创建另一套执行引擎。
2026-12-02补充：本文的旧SDK合同要求原本地栈已退出。新增显式
ExecutionStopRecoveryTaskFactory扩展同一停止查询路径，整条流水线均声明后，
可保存原执行未退出事实并在接管后对账；详见
[普通停止的原执行栈恢复合同](EXECUTION-STOP-FENCING-DESIGN.md)。原owner仍等待
真实退出，SDK取消不能替代它。已有四模式公开持久事务及普通prepare/release，
公开首次持久STOP已接签发意图、物理取消及最终确认的原提交边界；完整矩阵和
新增真实强杀仍单独验收，不能用原Owner专项替代。
实现和证据属于T13-18/19的一部分；公开持久演进入口仍有完整事务等必需工作，
不能仅凭本合同或Owner测试认定整个动态图能力已经交付。
停止查询准入、逐目标确认及prepare等待者回执已接原StoreCommit确认边界；
真实JDBC阻塞、写前失败、写后响应丢失及超时矩阵单独验收。进程强杀仍须补齐，
显式保存/接管或事务异常注入不能替代强杀验证。

## 两种独立证明

本地执行证明来自原AttemptStopProof：pipeline结束、所有worker栈退出、Actor停止，
原Actor许可已经归还，没有未登记的写，也没有先前正常完成的写。
SDK证明来自原调用的真实完成/无效果取消确认，或宿主的版本化停止恢复处理器。

本地证明已经完整、SDK仍未确认时可以保存STOPPING。新owner保留原目标的attempt
和历史epoch，将其作为停止目标保护，不创建原Task、不重新执行原executeAsync。
只有旧SDK合同而缺少本地退出证明时仍拒绝导出；换owner、Actor不在新进程、
Future.cancel或关闭配额都不能替代该证明。新增整次执行合同的实现与证据单独跟踪。

## 版本化工厂

宿主在原TaskRegistry中将确切TaskReference版本注册为StopRecoveryTaskFactory。
其apply仍是普通任务创建入口，recoverStop是独立的停止查询入口；引擎恢复停止
目标时只调用后者。配置由原TaskBinding冻结，恢复核对任务版本、配置hash、pipeline
位置、effect和stopContract，不从模型文档加载类名或任意代码。

| 方法/类型 | 合同 |
|---|---|
| validateStopRecovery(configuration, request) | 纯校验；不得创建Task、查询SDK或执行外部动作。必须验证已保存意图能定位原调用 |
| recoverStop(configuration, context) | 只查询、对账或取消原调用，不得新发原业务效果 |
| stopRecoveryCategory() | 默认stopRecovery；使用原异步总配额和宿主类别配额 |
| StopRecoveryRequest | 原attempt、新owner epoch、pipelineIndex、原绝对期限和只读TaskCheckpointView |
| StopRecoveryContext | 查询取消状态、登记取消回调；不提供输出、改图或状态写入通道 |

validateStopRecovery在恢复预检期间运行，早于全局资源准入及持久claim。每次真正查询
还在原有界worker再次校验，并在校验后复核取消及原期限；宿主方法不在Actor线程执行。缺少处理器、
配置/版本不匹配、意图缺失或身份错误都必须拒绝；不得等到SDK已经调用才发现。
处理器的语义由原任务版本固定，不能在同一个版本下改变SDK定位或停止保证。

## 原调用意图

普通任务必须在原TaskStateAccess中提交足够的纯数据意图，然后才允许启动SDK。
持久模式须等待compareAndSet提交回执。意图至少能识别确切run/attempt、任务版本、
SDK幂等或操作定位、围栏旧请求所需信息，以及宿主对账所需的业务状态。

停止处理器从request.checkpoint().taskStates()读取这个已保存意图，不能靠内存Future、
原Actor或Task实例定位。已关闭子scope的输入不应作为恢复的唯一来源；必要数据应
进入原提交意图。validateStopRecovery应核对意图与request.attempt()完全对应，而不是
仅检查存在某个状态键。库不会臆测不同SDK的操作ID和无效果语义。

## 结果与派发

| StopRecoveryStatus | 行为 |
|---|---|
| STOPPED_NO_EFFECT | 宿主确认原调用已停止、没有写效果，并已围栏旧owner迟到调用；补齐该任务位置的证明 |
| PENDING | 保持STOPPING，按原期限和原预算再次查询 |
| EFFECT_OBSERVED | 以STOP_UNSUPPORTED拒绝替换，不把已完成写入改称取消 |
| UNKNOWN | 以STOP_NOT_CONFIRMED拒绝替换，不盲重发旧写 |

只有整个目标集合的全部证明完整后，原协调器才把停止目标转为CANCELLED并发布
CONFIRMED。源任务恢复时重复prepareEvolution相同目标，会关联当前等待或复用已
确认租约，不重新签发，也不刷新TTL。冻结后的PATCH继续使用原请求/hash及内部
稳定签发身份，不把旧普通token重新赋予调用方。

STOPPED_NO_EFFECT是宿主必须承担的效果合同，不是普通成功结果或幂等声明。
context.acknowledgeCancellation只在停止查询本身的SDK已经取消时归还该查询配额，
它不确认原业务调用。取消查询Future同样不能自动归还尚未确认的外部操作额度。

## 预算、期限与迟到结果

每次停止查询都使用原WorkScope、有界worker和异步操作额度，并计入同一运行的
GraphEvolutionLimits.maxValidationAttempts/STOP来源账本。PENDING查询间隔为100ms；
耗尽预算以LIMIT结束，不因接管重置。原holdIssues、目标数量和绝对期限保持。

取消、源attempt结束、父scope退出或TTL到期都会拆离回执并取消查询。结果带有新
owner内部租约token及查询token，旧查询迟到不能修改新owner的目标阶段或新拓扑。
已返回的证明不持有SDK、Task、工厂或owner回调；未完成SDK只保留可拆离接收器。

## 保存格式与边界

### 跨阶段的效果档案

声明结构演进能力的运行使用Owner格式4，在原快照中增加effectHistory。档案按
原attempt保存派发状态、是否允许停止、逐SDK任务位置、原绑定版本/configHash、
本地栈/Actor事实、未登记写与正常完成写的黏性事实。安全结束记录压缩为纯值，
仍未确认的本机调用继续从真实lease采样，不保存SDK、Future或任务工厂。

该档案跨RETRY_WAIT、READY、事件等待及子scope结束保留；没有当前Actor或lease
不能据此认定没有效果。恢复按scope历史、节点实例/代际、累计attempt范围、任务
合同与绑定交叉核验，早于全局资源准入。正常完成写和不支持停止的历史调用拒绝
替换；历史未确认事实保留为待处理事实，不能自动变为无效果证明。

已证明无效果的读调用可在接管后停止。Owner可能已经为等待中的逻辑attempt更新
元数据epoch，而原SDK实际执行身份仍属旧epoch。活动hold固定格式10用stopAliases明确
保存两者映射：UUID、次数、节点代际和创建修订必须相同，执行epoch必须更早，
映射目标必须存在于确切效果档案和完整停止证明集合。旧格式1至9全部拒绝，
不能通过删除映射或降低格式获得停止许可。重试的原FAILED/TIMED_OUT历史保持，
不为了保存租约将已结束attempt改写为CANCELLED。

当前Owner固定格式5，效果历史固定格式5，要求原attempt的完整已知记录。旧Owner及旧效果历史拒绝恢复，
不迁移未知区间，也不使用unknownThrough豁免缺失记录；该字段和对应运行时分支已删除。
版本不匹配或明细缺失在取得owner和全局资源前拒绝，原数据与原始证据保留。

### 历史未确认SDK的新停止请求

效果档案格式5为本地worker、pipeline和Actor已经真实退出、SDK仍待确认的原
attempt冻结只读恢复视图，包含原参数、活动scope参数、节点快照和TaskState意图。
参数采用运行参数冻结规则，保留默认值槽与数值类型。后续同名状态更新不能改变
原SDK查询所见意图；当前状态不得缺失、回滚或在同revision下变值。

恢复视图固定格式3，scopeParents始终保存，根视图可以显式为空；保存原父attempt与组合definition。
解码执行原节点/状态/父关系数量限额，与原运行树档案交叉验证全部被引用scope及祖先链。
字段缺失、需要的父关系被清空或身份/组合错配均拒绝，旧格式1/2不再读取。
这只是只读视图的版本扩展，不授予停止权限，也不代替逐SDK及原调用栈退出证明。

新停止请求先检查完整目标和已知效果，再将这些历史调用接回原停止查询状态机。
恢复预检用原确切绑定；已有STOPPING使用原hold期限，没有hold的记录使用run
期限上界做定位预检，真正查询前再以新hold期限纯校验。查询、配额、STOP预算及
逐目标证明仍使用原实现。确认后保留原SDK未确认事实与显式解决epoch，释放冻结
视图和处理器引用。需要原视图却缺失时明确拒绝，不从新owner或新参数重建原意图。

同owner也可能在第一次checkpoint之前覆盖同名意图。原owner在后续TaskState写入
之前，为已经真实退出、本机SDK仍未确认且有停止恢复绑定的attempt冻结原视图；
CAS写入与该视图进入原checkpoint事务。读取不触发这一步，已有视图不重复冻结，
没有结构演进记录的运行沿用原状态通道。

### 逻辑尝试与恢复记录容量

attemptRecords和maxAttemptsPerRun继续计量逻辑attempt。同UUID、次数、节点实例
与创建修订在新owner重建时，不因此增加新的逻辑尝试；各次实际执行的效果记录
按原epoch分别保留，未确认调用不能合并为无效果，也不能通过丢弃它们回收额度。

同一逻辑attempt的附加恢复记录计入原maxRetainedAttemptRecords全局额度，与其它
运行的普通尝试共同竞争。ResourceStatistics.retainedAttemptRecords包含这部分
记录；原GraphEvolutionUsage的尝试累计保持逻辑尝试含义。容量不足在新工厂执行
之前拒绝。运行关闭回收登记，seal只关闭准入；不把资源归还视为SDK已经停止。

附加记录非零时原RunResources使用格式3保存recoveryRecords，无附加记录保持
格式1/2。恢复先从完整效果档案重算附加条数，格式3账本不符在全局准入前拒绝；
旧资源格式1/2按档案派生补账，不能因没有旧字段重置容量。全部合同通过后才进行
全局准入；任一后续准入失败须回滚本次已登记节点、逻辑记录和附加记录。
首次与恢复派发都在owner调度准备阶段登记DispatchGate的ISSUED来源、效果覆盖
及附加恢复额度，再放入原StoreCommit确认帧。确认成功后才创建节点Actor并调用
工厂；恢复状态仍为RUNNING时，通过DISPATCH_ADMITTED框架事件推进修订，不能
因状态未变化而绕过提交。写前失败、写后响应丢失、存储超时、取消、暂停和期限
届满均不得放行待确认派发。首次提交等待消耗queueTimeout，已开始过的恢复尝试
继续消耗原attemptTimeout；确认提交不会赠送新的执行期限。

DurableDispatchCrashTest使用独立子JVM、原引擎和两个H2文件库，分别在派发提交
前、提交后回执返回前、工厂进入后、供应商效果提交后强杀。再次公开resume后
保留原UUID/逻辑尝试及各执行epoch的档案/额度；RECONCILE处理器先查询并围栏
旧epoch，已完成写不重发。该确定性供应商替身验证恢复协议，真实供应商仍须
自己实现原子对账和旧请求围栏，Merak不会凭本地ISSUED推断远端没有效果。

原本地栈未退出的显式执行合同及首次持久STOP已接同一运行时；档案退休回收、
完整强杀和复杂组合仍继续验收。附加记录容量的当前证据以实施记录限定范围为准，
上述路径不能作为完整停止恢复、
完整持久演进或强杀恢复的完成证明；真实测试结果由独立证据批次记录。

### 临时预留与已确认内部撤回

原资源格式4将reservedNodes与已接纳nodes分开保存，同时明确保存recoveryRecords。
没有临时预留时仍写既有1至3。恢复读取和逐份领取不占全局额度；所有活动控制
领取完确切数量后才一次准入。节点、尝试、恢复记录或事件任一步失败均完整回滚。
预留绑定本轮账本身份，失败后再次恢复时，旧句柄的commit/close不能修改新账本。
commit只将预留转为已接纳节点，close只归还尚未提交的部分，关闭不证明SDK已停止。

原排队派发已成功撤回、全部Actor实际退出并形成完整REVOKED停止证明后，Owner
现在可保存等待BEFORE_COMMIT的控制：活动hold格式6保留原证明，控制格式4关联
稳定issueId和预留数量。恢复纯编译原patch，核对成员/实例/成本/原来源和完整证明，
重新绑定内部token并领取预留；原候选、操作hash与授权时钟不重置，源任务不重问。
冻结候选按原编译修订核成本与成员。另一操作已经推进当前图修订，不应导致整个
checkpoint无法读取；恢复后在原提交点复核CAS，冲突只按原失败政策处理该操作，
归还其未提交预留，不重问规划器，也不回滚另一操作已接纳的结构。

本节只描述确认后窗口的接线。未收齐原Actor退出证明的DISPATCH仍须继续实现，
原本地栈未退的STOP及普通STOP混合撤回分别使用显式执行合同与Hold9，详见
EXECUTION-STOP-FENCING-DESIGN.md；本节格式6只描述已确认的内部撤回。
组件或Owner连续接管通过不代替公开Engine的提交/响应丢失/强杀与最终独立交付。

### 停止查询自动提交

恢复后的首次查询通过原owner消息循环准入。每次查询扣STOP校验预算并形成
STOP_RECOVERY_ADMITTED修订，原StoreCommit确认后才能调用停止处理器；不能只
将回调加入dispatchAfterCommit而没有可提交的修订。排队期间取消或租约过期时，
worker在领取任务和调用处理器前再次核验，尚未调用SDK的异步许可立即归还。

每个停止目标的全部任务位置得到无效果证明后形成STOP_TARGET_RECOVERED修订。
即使其它目标仍在等待，这份证明也必须提交；接管只查询尚未证明的目标。整个
集合确认后，源任务的prepare成功回执继续等待确认帧。已确认的hold重连复用原
证明和期限。公开首次STOP同样先提交签发意图，再触发物理取消；普通prepare/release
及四模式持久改图均使用原事务，具体已验证范围以对应证据批次为准。

回执发布前复核取消、暂停、运行预算、源attempt和hold期限。存储失败、超时或
owner停止须结束本机未完成回执，不能在晚到提交响应后补发成功许可。写入后
响应丢失属于UNKNOWN_COMMIT；下一owner读取实际落盘状态，已保存证明不重查，
未保存证明继续对账，原业务SDK任务均不得重发。

活动hold格式4保存stopPending与stopProofs，二者组成完整、互不重复的stopTargets。
待确认记录保留原本地退出事实，以及每个待确认任务位置的版本/配置定位。已恢复
确认记录保存原待确认记录、新owner epoch和STOPPED_NO_EFFECT决定，原SDK未确认
事实不被伪造成旧lease曾收到ack。后续接管复用该证明，不再查询已经确认的SDK。
普通活动格式2、原已确认格式3和关闭历史格式1继续兼容。

Coordinator格式4显式保存停止中的原attempt；Owner、索引和scope档案只为这些明确
目标保留旧epoch，其余活动任务仍换新epoch。成员实例、领取状态、原时钟及完整
目标集合在全局准入前交叉核验；缺失、重复、错误pipeline/版本/配置和降版拒绝。

以下工作继续按正式执行计划验收：公开STOP完整提交/取消/暂停/期限/效果竞争矩阵、
新增真正子JVM强杀、完整复杂组合与Agent历史树、归档退休、最终同候选双JDK/
覆盖率/性能/真实60分钟长稳及独立交付。Owner显式JDBC接管不能替代强杀和最终资格。

# 共享业务内核与正式格式职责审查

本文描述当前开发候选的源码职责和必须保持的行为边界。权威任务状态见
[TASKS](TASKS.md)，公开合同见[统一运行时API](UNIFIED-RUNTIME-API.md)，完整退出条件见
[最终逐项验收](RUNTIME-FINAL-ACCEPTANCE.md)。源码审查、完整功能、性能和独立交付分别验收。

当前运行时代码与构建输入冻结在 `runtime-matrix-v13`，完整19阶段已通过。
345类/1762声明方法在十核心配置无遗漏，生产JAR覆盖率分母、双JDK20库自有API、
两后端命名模块与六配置小说浏览器均已完成同候选实际制品绑定。
C07/C08/C09/C11/C27/C28职责已绑定当前原件；C10已绑定双JDK空公共缓存独立重建及全部实际JAR消费者。
这些功能证据不代替压力、完整成本、两后端各60分钟及最终交付。

v11原15秒持久Agent准备失败、v12完整失败及随后磁盘故障原件保持。
v13采用的JSON不可变子树复用与计数内联，只信任private sealed内部容器，
每次出现仍累计元素/UTF-8字节并检查嵌入深度；不增加全局缓存或改变格式/期限。
初次冻结约8.6%额外分配的限定诊断保留，重复冻结微基准不能冒充应用收益或历史根因证明。

当前v13首轮容量夹具遗漏了新的控制消息预算，默认4096触顶拒绝，失败和排空原件保留。
只修正测量工具/审计及资源合同，生产、测试、POM和已验收JAR不变；
六配置2048独立/宽图限定验证及216工具用例通过。新的资源对照批次已从头串行采集并完成原件审计，
不改写首轮结果，也不将夹具配额调整称为生产默认容量提升。

## 模块和执行职责

| 模块或组件 | 职责 | 边界 |
| --- | --- | --- |
| runtime-core | 图、Agent、运行与尝试状态、资源、持久恢复、正式公开API及承载SPI | 不依赖Akka或EXECUTOR实现；只有一份业务内核 |
| runtime-akka | Provider、真实Actor控制单元、消息唤醒、定时与停止生命周期 | 业务状态机仍由共享Run/Attempt/Guardian执行 |
| runtime-executor | 有界协调池、单一drain、消息唤醒、公平调度与停止 | 不为每个运行建线程池；最小宿主不需要Akka/Scala |
| dispatch-virtual | Java21受限虚拟线程执行资源 | Java17选择时明确拒绝，不加载高版本类或静默降级 |
| RuntimeManager | 单次准入、后端路由与引擎生命周期 | 运行准入后协调后端固定；AUTO保持保守默认策略 |
| RuntimeServices | 统一派发、生命周期、SDK、观察、取消、存储及预算服务 | 两后端共享全局限额，不能各自复制一份额度 |
| ExecutionProfile | 平台、原生异步或受限虚拟执行域 | Actor与EXECUTOR均可组合；节点执行域不等于协调后端 |
| 三个独立SDK适配器 | 复用Spring AI、LangChain4j、AgentScope Java的模型调用 | 工具、审批、权限、预算、图演进和恢复由Merak负责 |

正式父POM和BOM是多模块构建入口；没有旧单JAR坐标壳或第二套兼容API。
工厂、任务生命周期、编译、授权及SDK发起和续接在相应工作域执行，不占用协调owner。
原生异步等待归还工作容量；同步SDK通过受限卸载运行，取消视图不能当作真实栈或远端效果退出。

## 唯一任务生命周期

直接构图和策略 Dag 都编译为 ActorAgentGraph，进入共享 RunController / AttemptController。
TaskGraphCompiler 负责冻结定义、校验策略声明和建立流水线，不创建第二个调度器。
RuntimeTaskSequence 只表达同一节点内的任务次序；TaskLifecycle 统一策略验证、输入、实例占用、pre/body/post、输出和清理。
同步的整节点覆写仍调用同一 TaskLifecycle；异步策略必须交给正式异步流水线，不能在同步方法中阻塞等待 stage。

| 能力 | 唯一实现及边界 | 验收用例 |
| --- | --- | --- |
| 运行上下文 | final MerakTaskContext；工厂与任务使用完整初始化的同一上下文 | StrategyContextAlignmentTest、MerakTaskContextContractTest |
| 策略任务生命周期 | TaskLifecycle 与 AttemptController；pre 失败不进入 post，body/post 双失败保留 suppressed | UnifiedStrategyContractTest、AsyncStrategyLifecycleTest |
| 实例占用 | core.task.Task 的执行占用覆盖异步等待；任意前置 Throwable 均由 finally 释放 | UnifiedStrategyContractTest 的 CHECKED_VERIFY_FAILURE 与全部原阶段 |
| 同步整节点覆写 | 节点自定义输入/输出行为保留；同步策略调用同一生命周期 | FrozenStrategyGraphTest、StrategyContributionTest |
| 定义和运行实例 | StrategyNodeTemplate 冻结边、任务列表、配置及控制；声明工厂不得复用原型或已领取实例 | StrategyMetadataTest、FrozenStrategyGraphTest |
| 分支与 Join | StrategyNodeDeclaration 直接持有 NodeControls，owner 裁定分支与汇合 | StrategyControlAdaptationTest、NodeControlsTest |
| 版本、效果与停止合同 | TaskDescriptor 完整进入 TaskPlan，再进入图身份及持久绑定 | WriteStopContractTest、StrategyMetadataTest 的声明停止合同用例 |

删除的 TaskContext、三个中间策略基类、RuntimeTaskLifecycle、StrategyControlDeclaration、ReadyDetector / SimpleReadyDetector 均不作为入口保留。
原 122 项来源记录及 originalSha256 保留，六种删除类型明确登记替代实现和行为用例，不通过删清单隐藏迁移。

## 单一正式数据合同

C07 审查清单覆盖 48 个生产文件。版本必须由当前生成端写入，读取端只接受该对象的正式版本。
状态、动作类型和有无演进能力表达不同业务状态；不据此写旧版本，也不从旧字段缺失推断新字段。

| 数据族 | 正式版本 | 关键检查 |
| --- | --- | --- |
| 图 JSON、GraphDocument、GraphPatch | schemaVersion 1、documentVersion 1、patchVersion 1 | 图 JSON 必须显式给出 schemaVersion；未知、缺失、非整数版本先于任务解析拒绝 |
| GraphPlan | 17 | 所有图使用同一格式，图身份随正式数据变化；不保留旧摘要映射 |
| GraphBindingManifest | 4 | 任务版本、配置、效果、恢复与停止合同，以及引用图身份均校验 |
| AgentAction、GraphEvolutionResult | 各自 3 | 动作 type、结果 status 显式；所有结果使用同一字段集，旧 1/2 拒绝 |
| Agent 输入、结果、预算、图审批 | 各自 1 | 固定字段与业务限制；预算、调用归属和授权参数不能补写或忽略 |
| AgentSessionState、AgentWindow | 7、2 | 模型轮、query intent、反馈与修复计数、批次模式必填并交叉验证 |
| owner、Coordinator、RunResources | 各自 5 | 零计数、代际、scope、演进标记和资源账本显式；验证后才准入/领取 |
| AttemptEffectCheckpoint、ScopeHistory | 5、2 | 本地栈/SDK 效果镜像与父关系完整，历史 scope 身份保留 |
| 演进控制、操作、外层、预算、hold | 7、4、3、4、10 | 事务阶段、来源、已发放次数、零计数及权限预算交叉校验 |
| 停止目标、恢复确认、停止视图、排队撤回确认 | 3、4、3、2 | 本地与恢复证明是不同业务种类；各自精确校验，不将取消视图当真实退出 |
| FanOut 状态、Loop 状态、各自结果及 WaitResult/deadline/topology/journal/演进请求 | 2、1，其余各自 1 | 必须遵守各自对象合同，不共享版本号的业务含义 |
| JDBC schema、运行文档、外层 checkpoint、归档 | 2、1、2、1 | 外层 checkpoint 显式包含 execution/owner/terminal；不自动升级旧 schema，不清空旧库；归档和 payload 摘要验证 |

恢复入口先读取并校验当前外层、图身份和 owner 数据，再准备资源及领取存储 owner。
历史 P9 的六种真实输入保持原样，要求 INVALID_CHECKPOINT、原存储不变、零任务工厂调用。
新格式的提交未知、取消、停止确认及强杀接管仍由同候选完整回归裁定，不能用旧格式拒绝通过替代新格式恢复。

停止快照分类与编码统一使用一个 AttemptEffectCheckpoint.Entry 镜像，不能先查活的 confirmed 再重新捕获 Lease。
正常晚到的 SDK 结算不能改变已经交给存储线程的镜像；真实栈退出与 SDK 结果仍分别记录。

## 流程、尝试与业务效果的职责

协调器是单owner状态；后端只负责按轮次调用处理器。Worker 可以修改自己尝试的上下文与线程安全的
派发/效果租约，不能直接变更协调器、拓扑或owner账本。下面的所有路径都位于runtime-core；Akka模块只有cell承载。

| 能力 | 唯一责任链 | 必须保持的边界与真实用例 |
| --- | --- | --- |
| 完成、重试与代际 | RunController.completed → ExecutionCoordinator.complete/retry | 先校验event/attempt/node身份；取消旧计时与派发租约。BranchRaceMatrixTest、BranchRetryBudgetTest |
| 事件等待与审批 | beginEventWait / ReceiveEvent → NodeSnapshotIndex / Agent会话 | 等待先领运行级额度；原期限和事件schema不重置，重复signal显式拒绝。EventWaitContractTest、EventWaitIntegrationTest |
| SDK异步与续接 | AttemptController.Pipeline → AsyncOperations / AsyncContinuations | SDK调用前登记，跨等待归还worker，取消视图与真实结算分开。AsyncTaskIntegrationTest、CancellationActionIntegrationTest |
| Agent返回新计划 | AgentActionCodec / AgentController → GraphEvolutionRequest → beginEvolution | 模型只返回受宿主允许的文档；策略、审批、授权和预算仍由共享owner裁定。AgentGraphActionContractTest、LateAgentGraphPlanTest |
| 新子图与新图段 | applyEvolutionCandidate → 子Scope / ExecutionCoordinator.childScope | 子图增加scope深度，图段验证旧段边界；共享同一run身份、期限、配额与演进账本。RuntimeGraphSegmentExportTest、RuntimeEvolutionAdmissionDeadlineTest |
| 当前未来拓扑与自身重写 | acceptPatch → RuntimeTopology.Change / ExecutionCoordinator.completePatch | 候选准备不改原拓扑；校验原revision、控制者和hold后原子提交，退休身份保留墓碑。RuntimeGraphPatchTest、RuntimeRunningBranchPatchTest |
| 排队撤回 | preparePatchRevocation → DispatchGate.revokeAtomically → checkPatchRevocation | 领取与撤回锁同一lease，先核全部目标再提交；不能将已领取当排队，不能用Future取消代替真实退出。QueuedPatchOwnerRaceTest、QueuedGraphPatchIntegrationTest |
| 运行任务停止与恢复 | prepareStopping / checkStopping → AttemptEffectCheckpoint.Entry | 分类和编码使用同一效果镜像；本地栈、SDK、持久恢复确认分别核验。MixedStopCheckpointTest、RuntimeEvolutionWriteStopTest |
| 权限与预算 | authorizeEvolution / acceptPatch / applyEvolutionCandidate → EvolutionBudget / RunResources | 授权在工作执行域；完成后重验原source/revision/hold/期限，额度来自同一引擎及run。RuntimePatchAdmissionRaceTest、RuntimePatchBudgetBoundaryTest |
| 提交屏障 | receiveDurable / persistBoundary / confirmStored | 存储回执使用预留消息信用；提交前不派发下一步、不暴露新视图，未知提交显式失败。DurableCheckpointFormatTest、OwnerCheckpointIntegrationTest |
| 屏障中排队 | CellDeferred / bufferStoredMessage / drainStoredMessages | 延迟消息移交原信用，不旁路无界集合；drain持有自己的单一预留。ControlDeferredTest及满载JDBC强杀路径 |
| 关闭与结算 | GuardianController.Finished / Stopped → 完成回调 | 结果确定后仍等子cell真实清理，再退休运行级资源；后台清理与用户完成通知分域。HandleOwnershipTest、ResourceOwnershipTest |

DispatchGate只在同一run的结构批次串行化多lease锁，worker只锁自己的lease；没有全引擎业务互斥锁。
GraphTopology/RuntimeTopology负责结构和不可变修订；TaskGraphCompiler只负责构图、冻结和生命周期展开，
没有第二份图调度器或Future静态DAG实现。

C07审查中特别区分三种停止证明：本地真实退出、恢复后的SDK确认和未领取派发撤回确认。
它们是现行业务种类，分别精确校验字段，不是历史格式兜底。未知version即使未被种类识别，
也会被本地证明的精确字段校验拒绝；不存在按旧version重建未知效果的路径。

来源清单有两层：migration-inventory的122条搬迁记录，以及capability-inventory的134个文件/851个声明。
后一层原先使用的根src路径已逐条映射到前者的正式模块和删除替代目标，
适配/宿主来源映射到正式共享合同和独立消费者。原id、原SHA、声明位置、原mode及execution_verified均保持，
不把路径修复当逐方法行为通过。两个清单及每个方法的目标必须保持一致。


## 终态结果、完整数据与真实指标

`MerakJobResult` 为final终态类型，八个实例字段均为final，只有完整八字段 `completed` 工厂。
成功、失败、超时通过状态和独立原因表达，旧子类、可变工厂、getter转发和结果空壳已删除。
任务局部 `ValueMap` 可修改；终态 `Values` 复制并冻结外层映射。业务载荷采用浅快照所有权，
不会把任意用户对象递归冻结；需要编辑时显式创建独立副本。Throwable作为业务值不改变终态。
默认槽、命名槽、部分输出、配置期限、实际耗时与终态原因分别保留。

公共图计划、身份、请求、结果、视图、模型请求和异步上下文只保留完整正式数据合同。
普通默认值在现行builder或有业务含义的工厂表达，不保留旧签名转发，不从缺字段合成恢复数据。
调用方、反射API、中文示例和原来源身份须共同核验，不能仅证明类型名消失。

`ResourceStatistics`区分逻辑单元与真实线程、真实Actor。控制消息预留、排队、处理和唤醒义务
来自实际邮箱及调度账本。Akka控制单元对应真实Actor，PostStop后退休；EXECUTOR的Actor计数为零。
指标快照只保留完整构造合同，不把历史缺少的字段静默补零。跨邮箱和跨账本观测不承诺事务一致。

## 调用方与公共依赖

三个SDK网关只有一套模型接口，小说示例只有同一业务实现，通过配置切换后端与执行域。
当前冻结候选已更新Spring AI及公共SDK传递闭包，没有增加宿主兼容包装。
公开来源、许可及已知漏洞查询各自保留解析坐标和原件；无通告匹配只描述该查询时点及闭包，
不等于所有上游风险消失。最终资格仍须绑定双JDK空公共缓存重建后的实际依赖。

消费者必须实际加载正式JAR；不能使用工作区classes或遗漏SDK JAR的classpath代替。
Java模块路径另需真实命名模块消费者、图Schema正反例及各JDK支持的执行域。
最小EXECUTOR宿主同时检查没有Akka/Scala依赖。独立重建必须逐字节核二进制、sources和Javadoc。

## 历史问题及保留的证据

下列问题在实施中实际出现。原失败、修改前来源和相应限定复验均由证据批次保留；
修复后的最终资格由v11整轮验收裁定，不将历史成功拼接为当前完整结果。

| 问题 | 当前合同或处理 | 保留的验收要求 |
| --- | --- | --- |
| 首次派发拒绝期间丢失已结束的拥塞 | 压力代际覆盖整个offer窗口；普通拒绝仍失败 | 真实饱和、续接和原期限保持 |
| 受检异常泄漏策略实例占用 | 失败路径finally释放，原Throwable保留 | pre/body/post及同步、异步生命周期 |
| 策略编译丢失停止声明 | 任务效果、恢复及停止合同完整进入图计划身份 | 策略入口写入停止、撤回、强杀与恢复 |
| SDK intent及晚到结算改变效果镜像 | 分类与持久编码使用同一不可变镜像 | 本地栈、远端SDK和未领取派发三种证明分别核验 |
| 数据库初始化并发暴露半发布元数据 | 结构及元数据按正式初始化顺序发布和校验 | 同库并发、结构拒绝、提交及强杀 |
| 命名模块缺少Schema所需Jackson YAML | 修正正式公共传递依赖，删除两层错误排除 | 两JDK真实模块路径与空缓存重建 |
| 公共快照转发构造器静默补零 | 删除旧入口并迁移完整非零字段调用 | 实际JAR API及全部调用方 |
| 可变结果继承及旧类型壳 | 唯一final终态、Values与任务局部ValueMap分工 | 终态原因、部分输出、超时、浅载荷与观察者一致性 |
| SDK公共闭包命中已知漏洞通告 | 固定修复版本，查询全部scope与宿主闭包 | 最终公共缓存来源、许可和重建消费者 |
| 历史15秒自身重写等待超时 | 保留原期限及失败，加入受控诊断与独立JFR | [超时调查](RUNTIME-TIMEOUT-INVESTIGATION.md)；历史根因仍未确定 |

历史Actor对照使用精确生产与测试类，单独保留完整回归及执行类CRC绑定。
历史合同和当前可靠控制消息、API、格式的差异必须在性能报告中披露；不能将其当同候选阶段。

## 原件与最终验收

正式报告固定源码输入ZIP、逐文件摘要、实际制品、日志、全部XML、JDK和覆盖率输入。
参数化、重复和上游模块用例分别对账；测试方法出现不单独证明所有参数组合或所有竞争交错。
保持既定覆盖率门槛，不能缩小分母或接受跳过以换取完整通过。

采集使用独立临时根，传递到Maven、测试JVM和强杀子进程。磁盘耗尽导致的截断XML、跨suite
串写或汇总不符按失败保留。停止使用的数据库只可在确认无活动进程后无损归档，并核对解压摘要；
不改写原日志，不以压缩或重跑消除失败历史。

当前仍须完成并逐项裁定：

1. 同来源双JDK十核心组合及全部调用方，共19完整阶段；核全部方法、模块、覆盖率和制品。
2. 六配置普通及动态图成本、精确历史Actor、并发、容量、突发与公平性，及两批独立决策JVM。
3. 两后端各真实3600秒、足量短运行及取消、持久四模式轮换和独立JFR；如实报告历史超时未知边界。
4. 双JDK全新目录、空公共缓存的独立重建和全部消费者；绑定公共来源、许可及全制品扫描。
5. C07/C08/C09/C10/C11/C27/C28最终职责报告、逐任务退出条件及不可变交付封装。

源码职责审查记录和所有成功/失败批次由进度系统索引；历史实施叙述已有原件归档。
完整功能不自动证明性能优势，性能未胜出也不否认显式可替换能力。未达推广门槛保持Actor默认与
`conservative-auto-1`，不宣称Actor普遍比线程、Future或虚拟线程更快或容量更大。


## v12完整失败与诊断边界（2026-12-09）

v12首个Java17 AKKA/PLATFORM完整配置执行4865项：31失败、5错误、0跳过。
345类/1762声明方法全部出现，源码未变，原始XML/实际JAR/源码ZIP/日志摘要完整。
18项显式超时、17项进程边界标记断言及1项关闭预算错误均保留；
后续18阶段、正式性能、长稳及独立交付没有开始，不拼接v11成功。

原v11同配置Maven约18分57秒，本次50分15秒；该时间差只用于诊断，
不是受控应用性能比较。失败观察时主机load约105（8逻辑CPU）、交换使用约21GiB；
检查的测试JVM默认最大堆6GiB，不能把配置上限当作实际使用量，也不能据此证明唯一根因。
H2一处清理写失败的底层为超时中断后的ClosedByInterruptException。

当前按原四fork、原8秒/45秒等用例期限复查全部八个失败类559项，
随后用原v11完全相同用例串行对照。补查初次冻结/重复冻结/存储编码/解码的
三JVM分配，避免只凭重复冻结99.94%下降掩盖初次冻结或解码成本。
这些诊断不能代替当前候选完整19阶段、正式收益或历史超时根因修复验收。

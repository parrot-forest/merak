# API 与配置边界合同

## 命名Agent图

`AgentJobs.graph(definition, sessionName)`允许在同一个Merak运行中嵌入多个Agent。
每个实际调用使用唯一的1至64位标识名，由独立状态键与诊断保存模型轮次、工具审批
和用量。同名第二次初始化在SDK调用前拒绝；不同调用取消后的迟到用量分别结算。
`AgentEvent.latestUsage(handle, sessionName)`查询一个命名账本，不将不同Agent的
账本混加。未命名图使用其独立正式会话键；所有会话统一采用当前正式格式。

命名图首期仅用于内存运行，初始化任务显式声明Recovery.NONE，因此持久准入拒绝。
用户不得据此宣称多Agent持久恢复可用；普通图取消、deadline、worker和Actor配额
仍由同一run控制。跨角色token额度由示例应用额外提供项目账本。

本表明确当前行为和将实施的边界；每个公开方法的所属类型、继承来源和签名见 `analysis/current-public-api.xml`，按以下方法族共用合同。低层 `internal` 公开可见类型不是宿主支持API。

| 方法族 | 当前输入、输出与失败 | 处置 |
|---|---|---|
| createAndStart / 不可变配置builder | 显式允许的协调后端、有版本执行域及全部容量在创建资源前验证 | 单一正式创建/配置入口，Provider能力及JDK预检 |
| newJob | 引擎必须运行；复制引擎默认配置 | 返回可变定义，只用于配置 |
| submit / JobHandle | 非null Job与RunOptions；非法生命周期同步拒绝；构图错误FAILED；超额RejectedExecutionException；await中断取消并保留标志 | 保留一套终态，统一编译deadline、提交观察者容量预留与异步视图隔离 |
| configuration/status/count | configuration启动前抛IllegalStateException；count为瞬时值，关闭后归零过程可能异步；materializedNodeCount显示已创建尚未停止的节点控制单元 | 更丰富的运行阶段指标按后续任务提供 |
| Job getter/setter/copy/with | name非空，graph/parameters非null，Duration非负；旧setter延迟校验；同Job并发运行拒绝 | 防溢出；快照后不可受定义改动影响；运行标记不参与值比较 |
| JobHandle id/await/completion/cancel | 非null构造参数；await中断抛出；completion是不可修改引擎的stage视图；cancel=true只代表接受请求 | 结果观察者独立兼容视图；实际取消调用handle.cancel |
| 图 Builder/Node | id正则[A-Za-z0-9_.-]+；依赖不可null/重复/缺失，自环及环拒绝，pipeline非空 | 编译资源上限、版本、计划索引 |
| TaskRegistry registerVersion/bind | TaskReference必须含确切类型/版本，描述及配置非null；重复或未知版本拒绝 | JSON显式version，校验不运行工厂；没有无版本注册或resolve |
| GraphRegistry/PublishedGraph/GraphReference | 完整版本化声明纯准备，版本唯一；发布及alias切换原子、历史保留且容量有界；精确引用核对全部字段 | 选择式Job接收时固定并准入，JSON引用parse时固定并复核Limits；旧不透明身份不捏造，详见GRAPH-PUBLICATION.md |
| StrategyGraphs/StrategyNodeDeclaration | 同一编译器显式编译Dag，逻辑流水线受公共限额；原验证钩子保留，不调用运行工厂或execute | 显式声明复用TaskDescriptor并冻结配置，工厂接收声明；版本冲突/数量/实现不符拒绝，发布要求声明绑定工厂，详见STRATEGY-METADATA.md |
| JSON parse | 非null有效对象，内联nodes/tasks或显式schemaVersion=1完整graphRef；白名单字段/类型、config对象且递归无null | 显式大小/深度/数值限制、定位错误；图引用与内联定义不得混用 |
| Task pre/execute/post | pre=false仍post；pre抛错不post；execute异常仍post，post异常suppressed | 同步异步共用生命周期，控制线程不执行用户代码 |
| Strategy verify/init/name/id | 类注册需要public static TASK_TYPE；实例注册保留实例字段/显式别名；需要public构造器()或(MerakJob)，构造路径不隐式互相回退；execute前verify一次 | 字段/构造器ClassValue缓存，注销全部别名后清理 |
| TaskNode add/set/check/reset/get | 可变边数组/pipeline，start/end必须对应单起止Task；重复Task id拒绝；reset清输入 | 冻结结构；任意自定义节点需每运行工厂，不能复制用户未知状态 |
| typed input/OrDefault | 仅合法直接前驱；Try版返回失败，OrDefault版回退；默认槽只有一个对象 | 命名图整数仅明确映射；输入无隐式重编号 |
| typed parameter/output/result | 单默认槽+命名Map；同节点流水线局部共享；类型不匹配可能ClassCast或Option.empty，当前不一致 | 统一缺失/错型；参数只读快照、祖先只读、本次贡献独立 |
| CopyInput/CopyOutput/outputIsInput | Copy外层合并，payload浅引用；outputIsInput显式别名 | 明确顺序及别名生命周期，避免修改共享前驱容器 |
| Values create/from/merge/get/require | 命名键/值非null、Map冻结；缺失Optional.empty/require报NoSuchElement；错型ClassCast；mergedWith/mergeAll按传入顺序右侧覆盖，null默认槽不抹已有槽；copyTo合并到可变容器且覆盖默认槽（包括null） | 内部新Map发布后不修改；空合并可复用不可变值；业务对象不深拷贝 |
| ValueMap replace/from/get/set/snapshot | replace外层复制；from总是覆盖默认槽包括null；setter允许null；snapshot浅复制 | 仅用于局部可变数据；发布和终态使用不可变Values |
| 唯一终态结果/状态/cause/elapsed | final MerakJobResult全部字段final；完整completed入口、只读outputs和Values结果；Status/cause/默认槽/阈值/耗时独立，isFailed包含取消/超时 | 无旧结果子类、可变手工工厂、getter转发或空壳；显式toValueMap生成独立副本，诊断不渲染payload |
| 实例registerTasks/discoverTasks | 原子检查重复并整批发布；默认类型发现不构造任务，自定义别名按声明构造；失败不发布部分状态 | 删除静态登记及线程局部查找，运行只持有冻结实例；释放注册实例后不保留加载器 |
| ExtensionRegistry与engine.extensions | 配置构建固定只读快照，各实例互相隔离；注解发现由宿主显式指定包调用，默认不扫描；同名重复拒绝且CAS发布 | parser/scheduler工厂惰性每次创建；共享单例跨引擎串行且可取消锁等待，完整边界见EXTENSION-REGISTRY.md |
| JobInfo/check/tricolor | 可变构图容器；检查重复、名字及环，部分空边会抛异常；颜色可变 | 纯校验、深图迭代和错误分类 |
| TaskId/reset/util/exception | TaskId静态计数用于展示，reset不适合作生产运行身份；工具方法沿现有输入合同 | UUID runId与attempt身份独立；修null边界与日志泄漏 |
| JobContext/JobManager/ExtData/空接口 | 元信息持有器，不含执行能力；占位不承诺存储或恢复 | 逐项弃用/迁移，持久能力使用真实RunStore |
| metrics/阶段日志 | engine.metrics返回独立实例只读累计快照；submitted包括通过基本生命周期校验后发起的编译尝试，rejected计编译/准入/worker拒绝；阶段时间为累计纳秒，终态去重 | 不作为分位延迟或跨计数事务；Job结束后仍保留计数，内存常数空间 |

内存模式所有业务payload均浅引用，调用方负责不可变性。错误消息不记录参数正文。执行时创建任务实例可能有副作用，因此结构校验阶段不执行任务工厂。所有配置若被接受就必须生效或明确拒绝，不允许静默忽略。

`merak.api.MerakTaskContext`是同步任务、策略流水线与起止钩子的唯一可变上下文；同一节点使用同一实例，没有API视图缓存、复制包装或执行上下文转发。任务统一覆写`preExecute / execute / postExecute`，成功的pre（含返回false）只对应一次post；pre抛错不调用post，body/post双失败保留body并记录suppressed。策略输入/输出通知与实例占用由共用`TaskLifecycle`管理，异步续接不会重复执行pre。异步body使用不可变`AsyncTaskContext`快照；上下文不支持调用方跨线程并发写入。

`ValueMap`与`Values`的toString不渲染业务对象。Option型缺失/错型读取沿用空值合同但不再打印warn堆栈。MerakStrategyTask.taskId在未初始化策略名时明确抛IllegalStateException。每运行debug事件最多32条，节点名/阶段文本上限64/32字符，超额计数；默认关闭，不留日志缓冲。线程MDC恢复进入前的完整快照。框架支持的日志后端须遵循SLF4J的正常调用合同；阶段日志的RuntimeException被隔离并计丢弃。


AgentAction的唯一正式格式为3，所有动作使用相同版本，具体动作由type区分；
是否包含evolveGraph由宿主能力schema限制，不能让模型自行取得图执行权限。
GraphEvolutionResult的唯一正式格式为3，COMPLETED/REJECTED/EXECUTION_FAILED均要求
相同字段集合，包括显式status和failureReason列表。成功必须是空原因列表，失败必须恰有一项原因，
失败不能携带成功输出。两个类型的历史1/2格式直接拒绝，没有默认状态推断或旧格式reader。


JsonGraphParser仅接受显式schemaVersion=1的图JSON，缺失、非整数或其它版本在解析任务、运行工厂之前拒绝。
节点只使用一套正式字段合同，不再按根文档是否含版本选择字段集。匿名内存任务通过代码图Supplier使用；正式图JSON的每个任务都必须引用已登记的确切版本，
不接受无版本注册或隐式版本。


可替换运行时的正式模块、两个配置维度、路由、执行域和跨后端接管见[中文接入指南](PLUGGABLE-RUNTIME-GUIDE.md)。
取消能力仅有UNSUPPORTED/REQUEST_ONLY/CONFIRMABLE；模型默认REQUEST_ONLY，停止确认须明确声明及实际取消。
操作身份统一含零代际的operation.v2，Agent会话仅格式7，GraphPlan仅格式17；不保留旧格式降级或Reader。

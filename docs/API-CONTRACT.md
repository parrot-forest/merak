# API 与配置边界合同

## 命名Agent图

`AgentJobs.graph(definition, sessionName)`允许在同一个Merak运行中嵌入多个Agent。
每个实际调用使用唯一的1至64位标识名，由独立状态键与诊断保存模型轮次、工具审批
和用量。同名第二次初始化在SDK调用前拒绝；不同调用取消后的迟到用量分别结算。
`AgentEvent.latestUsage(handle, sessionName)`查询一个命名账本，不将不同Agent的
账本混加。原无名字入口保留旧状态键、图合同和持久格式。

命名图首期仅用于内存运行，初始化任务显式声明Recovery.NONE，因此持久准入拒绝。
用户不得据此宣称多Agent持久恢复可用；普通图取消、deadline、worker和Actor配额
仍由同一run控制。跨角色token额度由示例应用额外提供项目账本。

本表明确当前行为和将实施的边界；每个公开方法的所属类型、继承来源和签名见 `analysis/current-public-api.xml`，按以下方法族共用合同。低层 `internal` 公开可见类型不是宿主支持API。

| 方法族 | 当前输入、输出与失败 | 处置 |
|---|---|---|
| create/start/default/conf/builder/setter | 正数worker/queue/Job上限，actor执行器，非负timeout/非null单位；builder/setter延迟到start校验 | 统一验证入口，parser/scheduler名预检 |
| newJob | 引擎必须运行；复制引擎默认配置 | 返回可变定义，只用于配置 |
| submit/runJob/runJobAsync/callback | 非null Job；同步非法生命周期拒绝；构图错误FAILED；超额RejectedExecutionException；runJob中断抛出并保留标志 | 保留一套终态，统一编译deadline、回调参数预检 |
| configuration/status/count | configuration启动前抛IllegalStateException；count为瞬时值，关闭后归零过程可能异步；materializedNodeCount显示已创建尚未停止的节点Actor | 更丰富的运行阶段指标按后续任务提供 |
| Job getter/setter/copy/with | name非空，graph/parameters非null，Duration非负；旧setter延迟校验；同Job并发运行拒绝 | 防溢出；快照后不可受定义改动影响；运行标记不参与值比较 |
| JobHandle id/await/completion/cancel | 非null构造参数；await中断抛出；completion是不可修改引擎的stage视图；cancel=true只代表接受请求 | 结果观察者独立兼容视图；实际取消调用handle.cancel |
| 图 Builder/Node | id正则[A-Za-z0-9_.-]+；依赖不可null/重复/缺失，自环及环拒绝，pipeline非空 | 编译资源上限、版本、计划索引 |
| TaskRegistry register/resolve | 非空type，非nullfactory/config；重复/未知拒绝；factory执行时不得返回null | 版本注册与能力声明；纯校验不调用用户factory |
| GraphRegistry/PublishedGraph/GraphReference | 完整版本化声明纯准备，版本唯一；发布及alias切换原子、历史保留且容量有界；精确引用核对全部字段 | 选择式Job接收时固定并准入，JSON引用parse时固定并复核Limits；旧不透明身份不捏造，详见GRAPH-PUBLICATION.md |
| StrategyGraphs/StrategyNodeDeclaration | 同一编译器显式编译Dag，逻辑流水线受公共限额；原验证钩子保留，不调用运行工厂或execute | 显式声明复用TaskDescriptor并冻结配置，工厂接收声明；版本冲突/数量/实现不符拒绝，发布要求声明绑定工厂，详见STRATEGY-METADATA.md |
| JSON parse | 非null有效对象，内联nodes/tasks或显式schemaVersion=1完整graphRef；白名单字段/类型、config对象且递归无null | 显式大小/深度/数值限制、定位错误；图引用与内联定义不得混用 |
| Task pre/execute/post | pre=false仍post；pre抛错不post；execute异常仍post，post异常suppressed | 同步异步共用生命周期，控制线程不执行用户代码 |
| Strategy verify/init/name/id | 类注册需要public static TASK_TYPE；实例注册保留实例字段/显式别名；需要public构造器()或(MerakJob)，构造路径不隐式互相回退；execute前verify一次 | 字段/构造器ClassValue缓存，注销全部别名后清理 |
| TaskNode add/set/check/reset/get | 可变边数组/pipeline，start/end必须对应单起止Task；重复Task id拒绝；reset清输入 | 冻结结构；任意自定义节点需每运行工厂，不能复制用户未知状态 |
| typed input/OrDefault | 仅合法直接前驱；Try版返回失败，OrDefault版回退；默认槽只有一个对象 | 命名图整数仅明确映射；输入无隐式重编号 |
| typed parameter/output/result | 单默认槽+命名Map；同节点流水线局部共享；类型不匹配可能ClassCast或Option.empty，当前不一致 | 统一缺失/错型；参数只读快照、祖先只读、本次贡献独立 |
| CopyInput/CopyOutput/outputIsInput | Copy外层合并，payload浅引用；outputIsInput兼容别名 | 明确顺序及别名生命周期，避免修改共享前驱容器 |
| Values create/from/merge/get/require | 命名键/值非null、Map冻结；缺失Optional.empty/require报NoSuchElement；错型ClassCast；mergedWith/mergeAll按传入顺序右侧覆盖，null默认槽不抹已有槽；copyTo合并到可变容器且覆盖默认槽（包括null） | 内部新Map发布后不修改；空合并可复用不可变值；业务对象不深拷贝 |
| ValueMap replace/from/get/set/snapshot | replace外层复制；from总是覆盖默认槽包括null；setter允许null；snapshot浅复制 | 不强改兼容数据含义，运行结果采用独立封装 |
| Result 工厂/状态/exception/elapsed | 状态/cause/默认槽/阈值/耗时分开；isFailed包含取消/超时；实际运行elapsed来自单调时钟。引擎终态冻结并复用不可变Values；静态兼容工厂仍允许改数据，其异常元信息不变 | toString只记录身份、状态、计时、数量与异常类，不渲染payload；编译预算按T03-05接入 |
| 静态register/unregister/process | 原子检查重复并整批发布；注解扫描默认类型不构造任务，自定义别名按原约定构造；失败明确抛出；类注销删除全部别名 | 静态覆盖供后续兼容引擎使用；运行同步调用栈内的全局写入拒绝 |
| ExtensionRegistry与engine.extensions | 启动固定只读快照，显式实例不合入全局；注解自动发现仅本地生效；同名重复拒绝且CAS发布 | parser/scheduler工厂惰性每次创建；旧单例跨引擎串行且可取消锁等待，完整边界见EXTENSION-REGISTRY.md |
| JobInfo/check/tricolor | 可变构图容器；检查重复、名字及环，部分空边会抛异常；颜色可变 | 纯校验、深图迭代和错误分类 |
| TaskId/reset/util/exception | TaskId静态计数用于展示，reset不适合作生产运行身份；工具方法沿现有输入合同 | UUID runId与attempt身份独立；修null边界与日志泄漏 |
| JobContext/JobManager/ExtData/空接口 | 元信息持有器，不含执行能力；占位不承诺存储或恢复 | 逐项弃用/迁移，持久能力使用真实RunStore |
| metrics/阶段日志 | engine.metrics返回独立实例只读累计快照；submitted包括通过基本生命周期校验后发起的编译尝试，rejected计编译/准入/worker拒绝；阶段时间为累计纳秒，终态去重 | 不作为分位延迟或跨计数事务；Job结束后仍保留计数，内存常数空间 |

内存模式所有业务payload均浅引用，调用方负责不可变性。错误消息不记录参数正文。执行时创建任务实例可能有副作用，因此结构校验阶段不执行任务工厂。所有配置若被接受就必须生效或明确拒绝，不允许静默忽略。

`TaskContext.asMerakContext()`在本节点上下文内复用API视图，不跨节点或运行缓存。策略pre/execute/post及起止钩子沿用同一视图；显式嵌套包装直接委托最底层状态。上下文是当前任务串行使用的可变对象，不支持调用方跨线程并发写入。

`ValueMap`与`Values`的toString不渲染业务对象。Option型缺失/错型读取沿用空值合同但不再打印warn堆栈。低层StrategyTask.taskId在未初始化策略名时明确抛IllegalStateException。每运行debug事件最多32条，节点名/阶段文本上限64/32字符，超额计数；默认关闭，不留日志缓冲。线程MDC恢复进入前的完整快照。框架支持的日志后端须遵循SLF4J的正常调用合同；阶段日志的RuntimeException被隔离并计丢弃。

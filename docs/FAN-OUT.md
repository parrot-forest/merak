# 有限动态子图与共享运行时

当前是P6进行中的运行时交付。有限展开已接入TaskOutcome、MerakTaskContext和唯一
JobActor的子scope执行；父等待进入CHILD_WAIT，子图复用原WorkScope、资源账本和
运行事件流。显式有界Loop已加入同一运行时，见[循环合同](LOOPS.md)；Agent及持久
恢复尚未实现，不能把fan-out验证当作这些能力的验收。

## 定义与请求

`FanOutDefinition(name, graph, limits, failurePolicy)`由宿主提供冻结子图。graph沿用
ActorAgentGraph的结构不可变、工厂及捕获对象浅引用合同；没有通过构造定义执行工厂。
`FanOutRequest(definition, items)`只携带声明名称及有限`List<FanOutItem>`，不携带执行器、
ActorRef、Task工厂或拓扑修改函数。节点通过fanOutNode或expandingNode声明白名单。
同步任务调用context.requestFanOut；异步任务返回TaskOutcome.expanding。每次尝试
至多一个请求，未声明名称和重复请求明确拒绝。请求在整个节点流水线及post成功后
才交给owner；请求必须是流水线的最后一个执行任务产生的控制动作，后面还有任务
则拒绝，不在当前任务中同步等待子结果。

每个FanOutItem包含业务key和子图参数。key不得空白，UTF-8至多256字节；完全相同
的key在owner预检时拒绝，不静默去重。输入序号由owner按列表顺序确定，业务key不
参与实例路径。请求复制列表，参数连同独立默认槽按已有非null JSON值合同深冻结；
保留数值Java类型及容器顺序，拒绝任意业务对象，不调用其getter或toString。
每个冻结值继续受原JSON深度64、100000项、1MiB等保护；大载荷可使用明确的引用数据。
子图有参数schema或必需绑定时，在登记任何子节点额度之前验证全部输入。

## 预检与累计准入

FanOutLimits分别限制单批孩子数、展开节点数、深度、活动子实例数、输入UTF-8 JSON
字节及保留结果字节。深度和单批节点数使用long计算，先检查再转回受限int。
输入字节按真实JSON编码计量，不按字符数估算；计量流超过上限即终止，不先创建
一份可能很大的JSON字符串或字节数组。

内部FanOutState.prepare校验名称、父身份/资源所有者、深度、数量、重复key、所有
参数和字节，然后调用原RunResources.admitExpansionNodes一次累加节点额度。
失败预检不改变全局预留，也不调用业务工厂或创建Actor。一次空批次expectedChildren=0，
sealed=true并立即COMPLETED，但仍检查声明、深度和父资源是否已封闭。

累计预留包含原图与各次展开的节点，批次结束不退还累计额度；运行关闭时统一回收。
它同时受maxNodesPerRun/maxAdmittedNodes限制，并不等于实际Actor物化数。
相互竞争的运行必须共享原账本；父封闭和新增准入共用RunResources锁。long增长可
正确到达Integer.MAX_VALUE，再增长明确拒绝，不回绕成负数或减少全局计数。

## 调度与身份

账本一次准备全部有限孩子，固定expectedChildren和sealed；不支持未知长度的流式
继续追加。takeReady最多返回maxConcurrency及调用方本次调度额度允许的子实例。
JobActor只为窗口内的孩子建立子scope，各scope按轮转方式取得原Actor许可。
父Task返回请求后停止父NodeActor并等待其PostStop释放许可；CHILD_WAIT不占worker
调度窗口。单worker、maxMaterializedNodes=1也能执行有限嵌套，不额外创建线程池
或MerakEngine。节点/尝试累计额度继续保留到主运行关闭。

每个子实例保留完整父AttemptIdentity、输入序号及独立token。路径由父路径、父节点
的安全编码、父attempt UUID及序号组成，不含业务key；父重试、嵌套或轮次不能共用
同一实例键。子NodeIdentity继续保留runId及父轮次。旧父、未知序号、错误token、
未运行孩子和重复终态均拒绝，不改变已接纳快照。

主图和所有子scope共享owner协议修订、接纳事件集合和事件序号。JobHandle的
nodeSnapshots包含根图及已打开孩子的节点；根图键仍为节点名，子图键为完整路径
加节点名。plan仍描述静态模板，不随实例展开改变。fanOutSnapshots按父AttemptIdentity
给出每个已准入批次的expectedChildren、sealed、activeChildren、completedChildren、
failedChildren、phase及受限失败原因，不保留第二份结果载荷。快照历史受原累计
尝试额度约束；completedChildren不把行政取消当作业务完成或远端停止确认。

父重试和总deadline持续计入等待子图的时间；子节点重试与父尝试预算均不重置。
父取消/失败/超时关闭全部后代scope并调用原取消动作，未运行孩子不再执行工厂。
外部操作额度仍须完成或得到显式取消确认才释放。父重试要求所有潜在子模板递归
满足已声明效果的重放安全规则，不允许重试父节点绕过子图的写效果限制。

## 聚合与失败

结果槽按输入序号存放，与完成顺序无关。SUCCEEDED才冻结保留output/result；
孩子实际启动和完成顺序可以交错，输入序号只规定聚合槽位，不承诺启动顺序。
FAILED、TIMED_OUT和CANCELLED不发布其私有值，只保留状态和可选异常类型，无Throwable
及异常消息。成功终态不能同时携带异常。输出字节限制超出或出现非JSON输出时，
立即以OUTPUT_LIMIT/INVALID_OUTPUT硬失败，不能用COLLECT_ALL绕过额度。

- FAIL_FAST：首个失败/取消/超时终态关闭批次，返回当前实际活动孩子的取消清单，
  待执行孩子不创建任务，已接纳的成功槽保留供受限诊断。
- COLLECT_ALL：继续接纳其余孩子，全部结束后阶段COMPLETED，failedChildren及逐项
  终态明确保留。COMPLETED表示收集完成，不表示所有业务孩子成功；全部收集后
  父节点可成功并让后继处理逐项错误。FAIL_FAST使父节点失败，保留首个真实异常；
  输出超限和非JSON输出始终是硬失败。

retainedOutputBytes是已接纳终态结果行及预留数组框架的UTF-8字节预算；待执行和
取消行政状态另由孩子数量、key长度和输入额度约束。完成时另行检查完整fanOut包装
及投影后的output/result序列化字节，包括父节点暂存值；空列表也检查最终包装。
之后应用父NodeBindings输出映射和schema，成功才向后继发布；失败不发布暂存值。

父output的fanOut键为保留键，包含formatVersion=1、definition、failedChildren和
按输入序排列的items。FanOutResult.from(context.input(parentId))提供类型化读取。
每项output保存子图各节点的值文档，result为子图按原规则汇总的结果；值文档分别
保留named和独立default槽。默认槽使用0或1元素列表，失败项没有私有输出或结果。

GraphPlan从格式9开始把子模板摘要、可选确切GraphReference、限制和失败政策加入发布
身份；子模板配置或额度变化会改变父图摘要。发布父图递归要求子模板也满足发布
合同。JSON schemaVersion=1的节点允许fanOuts对象，每项只允许graphRef、limits、
failurePolicy；graphRef必须在GraphRegistry中精确匹配，不按alias或隐式latest漂移。
未知字段、非法额度和未知失败政策在工厂执行前拒绝。

cancel封闭后不再返回新孩子，只返回此前RUNNING孩子请求取消。取消后的迟到结果
不恢复批次或改变快照。completedChildren只计实际接纳的子终态，封闭时标记的
CANCELLED不算SDK停止确认；外部操作额度仍须沿用原AsyncOperations确认合同。

## 组件基线与运行时验证

首轮47专项、扩展后54专项通过；新增22项组件测试覆盖0/1/7/8/9、反序聚合、空集合、
计量边界、Unicode、深冻结/默认槽、重复key、schema/深度/数量拒绝、失败政策、
token/父身份、取消封闭、跨批累计、32次跨运行配额竞争、32次封闭竞争及整数上界。
没有启动子图任务；纯账本测试中所有业务工厂均以执行即失败的断言守卫。
`fanout-state-full`双JDK各649库+22默认+22宿主消费者零失败/错误/跳过，JDK21行
4602/4912、分支2978/3456，覆盖率门禁通过；349文件源码快照与实际候选一致。
报告SHA-256：`1177bb2b6f4fc9702e0e6d6e60da7260e3313d8bc8fcd008ff25b81091ad7618`。
JDK21 JAR SHA-256：`e82703945f6b2b95f3f73c9f9f295fcd010dded2bd0c173454bb006a3ce1f06a`。
消费者验证的是既有静态/异步/分支用户流程的回归，没有通过JAR实际执行动态子图。

本批运行时定向验证覆盖0/1/7/8/9个真实子图、单worker/单Actor额度、异步反序完成、
双失败政策、嵌套和累计准入、祖先深度、输入schema预检、重复key、父取消/总deadline、
最终包装字节和schema、父重试及旧孩子迟到。公开快照记录人数、封闭状态和完成数。
首轮父重试测试误用了可复用的无状态Lambda，触发既有新Task实例守卫，失败报告
fanout-snapshots-retry-targeted保留；改用每次new Task后v2共28项通过。

独立JAR消费者新增代码及严格JSON两种入口，各执行0/1/7/8/9项，并检查最终结果和
全部节点终态。fanout-runtime-full双JDK各675库+24默认+24宿主消费者零失败/错误/
跳过；JDK21行4884/5209、分支3189/3750，门禁通过；356文件摘要与候选一致。
报告SHA-256：847f139eea5d3e95c86a237f6fc9d5fe1c9e68f127b0619283859313c5a4515b。
JDK21 JAR SHA-256：257659cf14c91630ddf63941d3588168b0676121d5898d496ad52b4681db28a8。
该批完整回归不替代Loop/Agent/恢复或P6全部阶段依赖退出。

剩余工作必须完成：

1. 更多子图分支、节点退避、嵌套超时及资源压力组合，完成全阶段依赖验收。
2. 显式Loop已接线，继续更广的嵌套预算/资源压力组合及P6完整阶段退出。
3. Agent、等待与可选持久恢复继续复用此唯一owner，不另建引擎。

T07各项保持进行中或未开始；这份合同不改变原任务范围，也不将必须完成的运行时
循环、Agent或持久恢复降为可选工作。

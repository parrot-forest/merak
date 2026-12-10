# 统一图定义与结构计划

ActorAgentGraph仍是唯一可提交图定义，冻结节点、直接依赖和任务Supplier列表。
GraphPlan由同一构图校验产生，承载结构及可取得的任务绑定，没有执行、提交或恢复入口。
代码Builder、JSON、策略Dag及参数生成器都生成ActorAgentGraph，沿用原运行时。

## 查询

`graph.plan()`在构图完成后可用，同一图返回同一计划实例。`handle.plan()`在本次
运行成功编译、协调器建立后返回实际计划。编译未完成、失败、编译中取消/超时以及
初始化未成功的句柄返回空Optional；编译后的任务失败不移除计划。关闭后仍可读取。

计划包含按声明序保存的NodePlan、稳定拓扑序、由依赖推导的后继索引、根和终点、
边数、逻辑任务数及实际执行工厂数。NodePlan含节点名、声明索引、直接依赖顺序、显式整数输入别名、
逻辑流水线长度、executionFactoryCount、节点执行预算/重试策略及NodeControls声明。协调器直接使用这些依赖和后继索引。

所有计划容器均只读，原依赖列表及Builder之后的修改不会改变它。祖先按需迭代
遍历并用声明索引位图产生稳定顺序，不预存平方规模的传递闭包。定义中的Supplier及捕获业务对象
仍是浅引用，宿主须遵守并发合同。

`plan.toJson()`当前导出formatVersion=17，含schemaVersion=1、值绑定与投影、schema及配置摘要、完整逻辑任务/策略元数据、节点执行策略与执行域、出口/join/失败处理、正式NodeControls、显式停止合同、扇出/循环模板摘要与硬上限和可选发布引用；不序列化Supplier、Task、
配置正文、参数、结果或异常。equals/hashCode比较结构及可取得的绑定元数据，
sameStructure只比较结构，两者都不证明宿主工厂行为相同。版本化登记保留类型/版本、
配置schema摘要、效果及恢复声明，未版本化策略和匿名Supplier分别标为UNVERSIONED和OPAQUE。
策略原流水线仍由一个工厂执行，但每个逻辑Task按序单独描述和计数。映射声明顺序参与equals，
输入输出绑定和版本化配置摘要已接入。definitionHash(handlerVersion)对完整版本化声明生成
结构摘要，匿名/无版本工厂明确拒绝；宿主代码版本仍是声明，计划不能独自证明业务行为
或持久恢复兼容性。确切发布引用见[图发布合同](GRAPH-PUBLICATION.md)，其余见[任务注册合同](TASK-REGISTRY.md)与[值绑定合同](GRAPH-BINDINGS.md)。

每份不可变计划最多缓存一个handlerVersion的声明摘要，不缓存业务工厂、参数或结果。
并发不同版本可重复计算，版本与值原子配对，不影响equals/hashCode或导出格式；
发布引用复制不将引用自身加入摘要。局部索引、空贡献汇聚、缓存及测量边界见
[编译成本记录](COMPILATION-COSTS.md)。

`policyNode`及`configuredNode`加入不可变NodeExecutionPolicy。同步流水线支持尝试执行/
排队超时、节点总重试预算、失败类别和有界退避；开启重试要求确切效果合同及每尝试
新实例。当前统一格式17，分支与join直接保存在NodePlan.controls；策略声明只描述实际流水线和工厂。
旧版本和旧声明摘要不参与当前导出。
时间线、JSON及迁移边界见[节点执行策略](NODE-EXECUTION-POLICY.md)。

`controlledNode`和schemaVersion=1的controls包含白名单端口、JoinPolicy及明确接收
失败的输入；元数据参与完整声明hash，端口/失败输入采用规范序保证代码和JSON可对照。
历史格式5及格式6/7制品只保留为历史与拒绝输入，不承诺读取，详见[分支与汇合](BRANCHES-AND-JOINS.md)。

## 公共校验

Builder构造节点时检查ID、重复节点/依赖、空流水线及null工厂，build统一检查空图、
未知依赖、循环、整数输入别名冲突和规模。JSON保留文档/token/类型及路径诊断，
再进入公共构图校验。策略先核对整数双向边及其专门起止政策，再进入公共编译。
纯构图不调用业务工厂的get、toString、equals或hashCode。

GraphLimits默认10000节点、100000边、100000逻辑任务、每节点128逻辑任务及
256字符节点标识符、100000个输入及输出绑定。使用`ActorAgentGraph.builder(limits)`调整；JSON的相应Limits
传入同一校验。策略节点上限来自引擎maxNodesPerRun，其余采用默认结构限制。
策略Task内部流水线纳入同一逻辑任务限制，实际外层工厂数另行保存；声明与工厂绑定见[策略合同](STRATEGY-METADATA.md)。
运行时节点总量和Actor准入独立生效，放宽构图限制不会放宽运行额度。

别名冲突现在在构图时拒绝：同一输入集同时有1和node.1会使build/JSON parse失败，
早于原提交后的FAILED。代码图新增默认结构限制，较大定义须同时配置构图及运行限制。

## 参数生成

`MerakJob.generated(name, generator)`每次在有界编译池调用一次生成器，传入接收时
冻结外层的Values参数，返回完整ActorAgentGraph。withParameters/withTimeout保留生成器。
生成式Job不得再设置固定graph或策略DSL，冲突在调用生成器前返回FAILED。
返回图后按实际节点数进行资源准入，随后沿用原协调器，不在执行中改写拓扑。

生成器及捕获对象不深复制，并发安全由宿主保证。阻塞生成仍占原编译线程，不能
临时增加线程绕过上限。接收、排队、生成、准入及执行共用总deadline。抛错、null、
空图和超限统一返回FAILED。空静态图拒绝与有限动态展开的零项输入分别校验。
取消/超时后，忽略中断的晚到生成结果不能重新准入、建立计划或创建业务任务。

真实示例：`examples/consumer/src/main/java/example/GeneratedGraphExample.java`。
9个参数项生成9个根和1个汇总节点，单节点控制载体许可下得到45，核对计划与资源回收。

GraphPlanTest与GeneratedGraphTest覆盖纯编译、深只读、导出、0/1/7/8/9节点、四入口
等价示例、参数/生成器/Builder快照、失败/超限及取消/超时晚到；独立消费者从JAR调用
公开API。GraphBindingsTest与GraphBindingValidationTest补充显式schema和值绑定，独立JAR
消费者执行schemaVersion=1示例。实例注册快照及编译工厂见[扩展合同](EXTENSION-REGISTRY.md)；
版本化图、声明式策略、四字段节点执行配置及分支/Join进入同一共享内核。当前GraphPlan只导出格式17，不保留历史控制适配或旧字段推断。动态图、Agent及持久恢复按当前完整矩阵分别核验；计划查询不是checkpoint，也不能代替真实故障、性能或交付原件。详见[分支与汇合](BRANCHES-AND-JOINS.md)、[动态图指南](RUNTIME-GRAPH-EVOLUTION-USAGE.md)及[最终验收](RUNTIME-FINAL-ACCEPTANCE.md)。

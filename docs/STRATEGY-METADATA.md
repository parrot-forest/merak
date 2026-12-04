# 旧策略流水线与版本声明

旧 Dag、TaskNode 和策略 Task 仍通过 TaskGraphCompiler 转为唯一 ActorAgentGraph。
节点执行工厂继续调用原输入/输出钩子、就绪检查、起止钩子和有序任务生命周期，
本记录的历史批次补齐定义描述、规模校验和显式版本绑定。当前标准节点内部同步/
异步任务已展开到原Pipeline执行，元数据和外层工厂计数合同保持；详见[异步任务](ASYNC-TASKS.md)。

## 逻辑任务与执行工厂

GraphPlan格式5区分 `taskCount/pipelineSize` 与 `executionFactoryCount`。
前者计数真实声明的Task流水线槽位，后者计数实际提交给worker的外层执行工厂。
一个旧节点内有11个Task时，pipelineSize为11、executionFactoryCount为1，
taskBindings按真实流水线顺序保存11项；普通代码/JSON节点两种数量通常相同。

未声明版本的旧Task以LEGACY记录实现类名，不调用其可覆写taskType来猜测版本或别名。
策略节点另有StrategyPlan，保存节点实现类、钩子版本、工厂类别及已知管理元数据摘要。
该摘要包含原节点名、输入/输出边顺序、各Task的实现类、jobName和strategyName；
null与空字符串不同，原始名称不写入计划正文。可变展示TaskId不进入发布身份。
任意业务字段及Task.getJob对象不反射序列化，不能由这些摘要推断完整Java对象状态。

GraphLimits.maxTasks/maxTasksPerNode现在也限制旧流水线内的逻辑任务数，
不再把它们藏在一个外层工厂后面；默认总数100000、每节点128。空中间流水线明确拒绝，
需要无操作时提供一个显式Task。JSON解析发布引用也复核这些逻辑任务上限。

## 显式声明

StrategyTaskDeclaration包含实际实现Class、公共TaskDescriptor和Values配置。
配置在声明构造时按同一ConfigurationSchema校验并递归冻结；描述含确切类型/版本、
schema、效果与恢复声明，不选择latest。Task可有参数构造器，框架不试构造原型或运行实例。
宿主显式创建原型并按既有约定初始化jobName、TaskId及需要的strategyName。

StrategyNodeDeclaration包含节点handlerVersion和按顺序排列的任务声明。
编译检查声明数量及每槽实际Task类与原型一致；同一图中同类型/版本必须对应相同
实现类和TaskDescriptor，不同槽可绑定不同配置。未知版本不能靠空字符串或猜测补齐。
配置校验、类型/数量/版本冲突和规模失败均先于运行工厂，原型业务execute不会被调用。

`dag.addDeclaredTaskNode(prototype, declaration, factory)` 的factory接收该冻结声明，
在worker实际调用时读取 `declaration.tasks().get(i).configuration()` 创建节点及Task。
框架把声明作为真实工厂输入，提交快照复制时保留此绑定，不退化为无参数的元数据标记。
工厂须每次返回新节点和新Task；框架拒绝返回原型、复用节点、复用原型Task及
再次返回已经被声明式工厂占用的Task。工厂抛错或返回null属于运行FAILED，不试调用多次。

运行时再次核对节点类、名称、编号、边、Task类型顺序以及声明的jobName/strategyName。
改变这些内容在执行流水线前拒绝；Task初始化字段仍由宿主工厂负责，框架不复制未知业务状态。
同一冻结图可并发运行，各自创建节点和任务实例；内部每节点流水线保持串行。

已有 `addTaskNode(prototype, supplier)` 可继续运行，`declareNode`可附加显式描述用于检查。
这些入口不等同于接收冻结声明的工厂，不能只附加元数据就声称配置已交付给工厂。

## 准备发布

StrategyPlan.factoryKind区分三类：

| 类别 | 实际来源 | 当前发布 |
|---|---|---|
| COMPAT_INSTANCES | 原标准节点中的Task对象引用 | 拒绝，无法冻结任意实例业务状态 |
| PER_RUN_NODE | 原无参数节点工厂，可附加描述 | 拒绝，未建立冻结声明输入合同 |
| DECLARED_PER_RUN_NODE | addDeclaredTaskNode的声明参数工厂 | 全部任务/节点声明有效后可发布 |

`StrategyGraphs.compile(name, dag)` 用同一编译器生成不可变ActorAgentGraph，
可传GraphLimits调整规模，再交给PublishedGraph和GraphRegistry准备、发布、切换和回退。
该显式编译在调用线程执行，不提交运行、不分配Actor或执行池，也不调用运行节点工厂
或业务Task.execute；沿用原有Task/TaskNode定义验证钩子，宿主验证方法仍须遵守无业务执行合同。
它固定使用内置parser/scheduler，不继承静态覆盖。需要引擎扩展时继续提交原DSL Job，
沿用引擎实例快照及有界编译池；也可在已有参数生成器中调用此纯定义编译入口。

运行参数在实际MerakJob提交时提供，编译定义的name不代替本次参数或总deadline。
完整声明的图可经代码、引用和JSON graphRef进入同一运行时，句柄/事件保留确切发布引用。
更新节点钩子或捕获实现时须升级handlerVersion；声明仍是宿主承诺，不能证明任意代码行为，
效果/恢复声明也不表示已经完成持久恢复或幂等。

## 兼容与证据

原NodePlan五/六/七参构造器保留，未提供新字段时按普通流水线解释。
sameStructure比较逻辑拓扑和流水线长度；equals还比较执行工厂数与策略元数据。
原标准Task实例兼容入口的浅引用和并发执行保护保留；没有声明就不自动生成版本或恢复身份。

独立JAR示例：[StrategyPublicationExample.java](../examples/consumer/src/main/java/example/StrategyPublicationExample.java)。
StrategyMetadataTest验证逻辑计数/限额、原钩子/顺序、冻结配置真实交付、代码和DSL快照、
并发复用、发布/JSON引用、版本冲突、类型/名称改写、原型和缓存Task拒绝及敏感名称摘要。
原FrozenStrategyGraphTest、统一策略、回收和公共签名回归一并运行，完整证据见任务清单。

# 运行时动态图接入指南

本文对应当前交付的公开API。完整功能、性能、真实长稳及独立交付均已验收，
任务状态以[TASKS](TASKS.md)为准；各阶段证据见[逐项验收](RUNTIME-GRAPH-EVOLUTION-ACCEPTANCE.md)。

## 一个入口

运行时动态图仍使用`MerakEngine`、`MerakJob`、`JobHandle`，共用原worker、Actor、
取消、期限、权限、资源及持久存储。提交前`MerakJob.generated`生成初始图；
执行中的节点或Agent通过`GraphEvolutionRequest`提出新结构，二者时机不同。

宿主预先登记可执行的**任务能力及确切版本**，运行时才决定节点数量、名称、配置、
依赖和组合。无需把所有可能的整图注册成模板。计划是数据，不能携带Java对象、
任意类名、脚本或私有执行器。允许的宿主组合能力可通过
`TaskRegistry.registerComposedVersion`暴露；内部FanOut/Loop继续使用原调度器。

## 选择模式

| 模式 | 当前节点与后续执行 | 取结果 |
|---|---|---|
| `EXECUTE_SUBGRAPH` | 当前控制节点等待新子图，原后继随后继续 | 后继用`GraphEvolutionResult.from(ctx.input("planner"))`读取子图回执 |
| `REWRITE_SELF` | 用本次生成结构执行当前逻辑节点的新实现，完成后回接原后继 | 同一逻辑边界的回执包含新结构结果，旧attempt不能完成新代际 |
| `CONTINUE_WITH_GRAPH` | 从当前点进入新尾段，新尾段替代该scope剩余后续 | 新尾段的实际输出/结果按图投影向外导出 |
| `PATCH_SCOPE` | 原scope内原子修改允许变更的未来拓扑，当前节点收到接纳回执 | 接纳成功不等于未来节点已成功；未来结果从实际后继读取 |

四种模式共用操作身份、冻结正文和接纳协议。内存中成功的编译结果也必须经过
owner确认才可派发；持久运行还须等结构与账本的同一存储事务确认。

## 普通任务生成新图

1. 用`TaskRegistry.registerVersion`登记`TaskDescriptor`及工厂。声明真实的配置
   schema、效果类型和恢复能力；PURE不能包装实际写操作。
2. 用`GraphEvolutionPolicy.builder(tasks, handlerVersion)`允许确切任务与模式。
   把策略绑定到`ActorAgentGraph.Builder.evolvingNode`，普通静态节点默认无改图权限。
3. 在业务结果已知后构造`GraphDocument.of(Values)`，正文使用`schemaVersion=1`、
   `nodes`、`tasks`、`dependsOn`及显式配置/绑定。
4. 普通Task最后调用`ctx.requestGraphEvolution(request)`；异步任务返回
   `TaskOutcome.evolving(output, result, request)`。策略Task使用相同上下文。
5. 源任务的成功生命周期完成后交给owner接纳。不要在业务worker同步等待自己的
   子图；单worker/单物化许可也能由原调度器继续执行。

完整代码见[RuntimeGraphExample](../examples/consumer/src/main/java/example/RuntimeGraphExample.java)。
该例根据本次参数生成1至20个独立节点和一个汇合节点，再由原后继读取真实结果。

## 修改未来区域

`GraphPatch`一次提交全部操作：`addNode`、`removeNode`、`replaceNode`、`addEdge`、
`removeEdge`、`updateBindings`及`replaceRegion`。最终图统一校验；任一操作非法
则整份拒绝。删除旧节点时必须显式修复后继依赖和输入绑定，不能留下悬空引用。

```java
var patch = GraphPatch.builder()
    .replaceRegion(oldNodeIds, newNodes, reconnectBindings)
    .build();
ctx.requestGraphEvolution(GraphEvolutionRequest.patch("decision.1", revision, patch));
```

`revision`来自当前scope的拓扑版本，不能从初始`plan()`推断。两个来源竞争同版本
只有一个提交；收到版本冲突后先读取真实结构和业务状态，再决定是否重新规划。

原后继依赖当前规划节点时，规划节点的完成边界可保护未来区域。独立异步规划器
先用`ctx.evolution().prepareEvolution(...)`取得屏障或预声明region，保留其租约，
再用包含`PreparedEvolution`的请求提交。租约只属于原scope/控制attempt，不能借用
兄弟、父或子scope的租约。取消、期限或owner失效后不能再安装迟到候选。

完整例子：[RuntimePatchExample](../examples/consumer/src/main/java/example/RuntimePatchExample.java)、
[RuntimeRegionExample](../examples/consumer/src/main/java/example/RuntimeRegionExample.java)。

## 排队撤回与已启动节点

协调器显示`QUEUED`不能证明worker尚未执行。owner必须在原`DispatchGate`上原子
撤回整批尚未claim的lease，持久确认后才安装替代结构。旧任务被撤回后即使宿主
executor放行也不能调用工厂、pre、业务或post。见
[QueuedPatchExample](../examples/consumer/src/main/java/example/QueuedPatchExample.java)。

节点已经领取或执行时，普通未来PATCH会拒绝。必须显式允许停止，取得真正的
停止/无效果证明后执行替换。取消Future、请求中断、SDK返回与物理方法退出不是
同一事实；WRITE只有符合原声明的证明才能撤换，UNKNOWN仍保留原恢复责任。
见[RuntimeStopExample](../examples/consumer/src/main/java/example/RuntimeStopExample.java)。

## 嵌套再规划和自身重写

策略显式设置`allowNestedEvolution(true)`，正文中允许继续规划的节点标记
`inheritEvolution=true`。新节点仍只能使用继承的能力；子图不能自授更强策略、
提高额度或修改父/兄弟scope。嵌套结构、连续自身重写和FanOut/Loop都累计消耗
同一run资源，不能靠结束、删除或替换旧结构退还历史额度。

一个节点的最终控制动作必须明确；不要同时请求事件等待、FanOut、Loop和改图，
也不要把业务输出中同名字段当作控制请求。回执由运行时产生，普通业务值不拥有
修改结构的权限。schema、输出投影和输入绑定仍在原执行入口验证。

## Agent返回计划

给`AgentDefinition`设置`withGraphPolicy(AgentGraphPolicy.of(policy))`后，模型请求
包含只读能力清单。模型返回`new AgentAction.EvolveGraph(request)`，运行时冻结并
验证计划，执行后通过原会话的`graphPlan`反馈把结果交回下一轮模型。

实际SDK工具通过`AgentGraphPolicy.of(policy, exposedTaskToToolVersion)`显式映射到
原`ToolRegistry`。图内工具仍经过原权限、并发、调用预留、实际参数批准、调用和
费用结算。计划批准与每个实际工具批准独立，第一工具批准不能授权第二组参数。
批准绑定正文/hash、参数、权限、目标修订和原TTL，恢复不会刷新授权有效期。

完整例子：[AgentRuntimeGraphExample](../examples/consumer/src/main/java/example/AgentRuntimeGraphExample.java)、
[AgentGraphToolExample](../examples/consumer/src/main/java/example/AgentGraphToolExample.java)。
这两个例子使用本地模型实现，不需要真实模型账户或付费调用。

## 完整串联与允许组合

[EvolvingAgentWorkflowConsumerTest](../examples/consumer/src/test/java/example/EvolvingAgentWorkflowConsumerTest.java)
是设计第17节的完整可执行宿主流程：模型返回搜索图；实际搜索结果决定验证子图
是否增加detail节点；比较结果生成`replaceRegion`并显式重接原deliver的输入；
完成结果交回模型后，再生成新的尾段。它没有预注册搜索或验证整图，只登记确切
版本的任务能力。两种搜索规模分别覆盖正常、两次暂停、两个阶段取消及两个等待
点真实子JVM强杀。独立文件H2核原调用次数、预算、期限和旧事件围栏。

[ComposedEvolutionWorkflowConsumerTest](../examples/consumer/src/test/java/example/ComposedEvolutionWorkflowConsumerTest.java)
展示四种模式生成同步、异步、策略、宿主组合能力的任务流水线，组合内部继续
执行多项FanOut及每项两轮Loop。宿主通过`registerComposedVersion`公开组合能力时，
应声明`SINGLE_CHILD`结果及图输出投影，内部可保留多子项控制结构；计划不能越过
该公开边界直接选择宿主私有任务。单worker/单物化许可同样使用原调度器。

在源码根目录先安装库，再从消费者独立POM运行这两个测试：

```sh
mvn -s .mvn/settings.xml -DskipTests install
mvn -s .mvn/settings.xml -f examples/consumer/pom.xml \
    '-Dtest=EvolvingAgentWorkflowConsumerTest,ComposedEvolutionWorkflowConsumerTest' test
```

运行全部消费者时去掉`-Dtest`；验证宿主依赖版本组合时增加`-Phost-versions`。
消费者只通过安装的JAR接入，不把生产源码加入消费者编译目录。

## 从原有图升级

已有静态节点继续用`node`，无需打开演进权限。已有`MerakJob.generated`仍负责
提交前生成初始图；已有FanOut/Loop继续表示宿主定义的组合控制，不需要改成计划。
需要依据运行中结果改变结构的节点，才改为`evolvingNode`并显式配置允许能力。

不要把`handle.plan()`或其JSON作为可恢复执行正文：它保留初始编译视图；新计划
使用`GraphDocument`，结构查询使用有效计划/拓扑接口。动态修改只作用于本次run，
不会改写共享已发布定义。恢复时必须保留旧确切版本的任务、图和handler合同；
别名升级不能替换已保存计划引用的版本，普通模型/工具也不能在恢复时重新决定结构。

已启动节点的替换需要显式停止协议和效果证明，不能通过删除节点来消除历史。
跨进程部署同样先接管原RunStore帧，再由同一个MerakEngine恢复；本库不提供
跨机器调度、Java方法原地换码或脱离父取消的隐式后台run。

## 持久提交与恢复

把确切图发布到`GraphRegistry`，用`DurabilityOptions.using(store, graphs)`创建原
`MerakEngine`，再调用`submitDurable`。可恢复工厂必须真实实现对应恢复合同；
持久计划拒绝匿名或不具备恢复能力的工厂。JSON往返也要保留数值类型和默认槽。

暂停用`engine.suspend(runId)`；新Engine通过`resume(runId)`接管原存储帧。恢复核
确切版本/hash/handler/codec/schema和当前权限，保持原期限、累计预算、操作键、
等待身份和已消费批准；旧owner不能取消、提交或发事件控制新owner。

外部操作已完成但回包丢失时，只能按供应商对原operationKey的事实恢复：
COMPLETED使用原结果，NOT_STARTED才允许重发，UNKNOWN不盲目重发。模型、工具和
停止查询本身也受原预算与围栏约束。数据库事务不会让外部SDK自动变成恰好一次。

终态并ACK outbox后，`RunStore.prepareArchive`提供完整归档；`retire`按有界页退休，
保留墓碑拒绝旧提交/事件重建。长期保留的业务归档由宿主存放，运行时不会替代
宿主的备份和存储保留策略。

## 查询与故障处理

`handle.plan()`保留初始定义；`effectivePlan(scope)`和`topologySnapshot(scope, afterRevision)`
读取运行时结构。`graphEvolutions(cursor, limit, maxBytes)`是有界纯元数据分页，
不导出完整配置/业务输出或SDK凭证。持久查询读取最后确认视图。

拒绝原因通过`GraphEvolutionException.Reason`或显式回执读取。普通可恢复计划错误
可用`RETURN_OUTCOME`反馈；权限、预算、期限及取消等硬失败不会被该选项吞掉。
模型修正次数也有界，不能用持续错误计划无限校验或消耗编译队列。

更细合同：[预算](GRAPH-EVOLUTION-BUDGET.md)、[新图段](GRAPH-EVOLUTION-CONTINUATION.md)、
[查询](GRAPH-EVOLUTION-OBSERVABILITY.md)、[设计](RUNTIME-GRAPH-EVOLUTION-DESIGN.md)。

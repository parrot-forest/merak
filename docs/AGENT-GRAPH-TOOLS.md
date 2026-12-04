# 生成图中的 Agent 工具

宿主通过`AgentGraphPolicy.of(evolution, adapters)`显式开放工具任务。
`adapters`是`Map<TaskReference, TaskReference>`：key为GraphDocument使用的公开任务
版本，value为Agent已允许的ToolRegistry确切版本。可以将工具版本直接映射到自身，
也可以分配不同的公开任务名。`withToolAdapters`替换映射；`withAuthorization`
保留它。默认不开放任何适配器，普通任务仍必须由宿主加入图白名单。

工具必须存在于`AgentDefinition.allowedTools`；公开任务版本不能覆盖原TaskRegistry
中的版本。原GraphEvolutionPolicy效果、mode、授权和所有限额保持有效，增加工具
映射不会自动开放WRITE。实际只读能力清单随ModelRequest交给模型，包含公开任务
配置schema、效果、恢复、compositionHash及工具映射；凭证和SDK闭包不进入清单。

## 参数与返回值

公开任务config只接受可选的`arguments`对象，允许先给部分参数，再从前驱绑定
其余参数。节点的`inputBindings.arguments`选择一个对象，与config.arguments合并，
绑定值覆盖同名配置。完整实际参数随后进入原工具inputSchema及权限校验；编译
不会因配置不完整就调用工具，也不把父Agent目标、消息或系统指令自动转发。

下面是第二个工具从第一个工具真实输出取实参的节点形式：

```json
{
  "id": "runtime.second",
  "inputBindings": {
    "arguments": {"from": "output", "node": "runtime.first", "key": "value"}
  },
  "tasks": [{"type": "example.increment", "version": "1"}]
}
```

成功的工具节点输出`value`（工具实际返回对象）和`toolResult`（含确切工具、调用ID、
状态及结果）。普通已知工具失败输出失败toolResult，不伪造value；SDK效果未知、
授权拒绝、超时和预算失败会硬终止，已接纳图失败不会交给模型自动重规划。
原after.plan把有界实际执行结果反馈给下一模型轮，过大时明确outputOmitted。

完整可运行示例见`examples/consumer/src/main/java/example/AgentGraphToolExample.java`。
它在四种模式下由模型生成两步依赖链，真实执行40→41→42，再由下一模型轮读取
结果；可选择对两次本地模拟写分别确认。示例自动批准仅用于确定性的本地演示，
应用应沿用自己的审批事件入口。示例消费者实际从构建的Merak JAR加载公开API。

## 授权与审批

每个工具通过宿主冻结的私有组合子图，复用原ToolRegistry、ToolAuthorizer、事件
等待、toolTask及Invocation。模型不能直接引用或替换内部授权/预留/调用/结算任务。
实际参数经过DECISION、BEFORE_WAIT、AFTER_APPROVAL、BEFORE_BATCH及SDK准备/执行前的
BEFORE_INVOKE检查；不需要审批的工具不进入等待阶段。回调在原工作面运行，owner
仍能取消，取消或deadline到期后不能凭迟到允许结果发SDK。

requiresApproval针对本次实际工具参数新建AgentApproval。hash绑定调用/参数、所需
权限、审批ID、到期时间，以及ID中的原会话合同和实际等待attempt。计划审批不能
代替工具参数审批；前驱运行后产生的新参数需要新的确认。批准不能修改参数，
SDK发起前再次检查授权和有效期；等待、准备或授权回调期间到期均不能发起效果。

## 原账本与重试

所有调用和费用继续进入原AgentSessionState/AgentBudget。公开节点的稳定逻辑身份
（含run、路径、轮次和generation）决定批次键，SDK操作键沿用原toolKey；私有子路径
带父attempt UUID，但不能因此获得新的预算或发送权限。父节点重试遇到原未知操作
必须继续失败或按原供应商查询合同处理，不得重新发起。不同代际仍有不同身份。

新会话格式5用batchTurns将每个工具批次绑定原已完成模型操作，而不是用可伪造的
图参数声明模型轮次。同轮所有动态批次累计受maxCallsPerTurn约束，批次数不再被
错误限制为maxTurns；总调用、token、费用、精确工具并发、Agent并发及外部类别额度
继续生效。并发/费用准入不足明确拒绝，不临时扩大额度或另建SDK调度队列。
已证明未发起的操作退款；未知效果保留费用和未确认外部许可，实际响应到达后
经原结算通道入账，不能改写已确认的运行终态。

格式5恢复会重算批次调用量，验证每批确实位于所属模型预留和下一模型预留之间，
并核对原费用、intent、操作/批次身份及所有原账本不变量。旧3/4路径默认不改变；
启用适配器的普通CallTools路径也使用这个账本，已通过JDBC暂停恢复检查。

## 当前边界

工具适配、四模式执行、逐工具审批、撤权、费用及迟到结算已实现。普通Agent
格式5恢复与生成拓扑恢复分别验证；T13-18至21已保存并恢复实际图/manifest/
代际/操作审批/累计预算/outbox，完成真实强杀与归档矩阵。完整候选由C22至24
双JDK、实际JAR、成本长稳及独立交付裁定，详见TASKS与最终交付清单。

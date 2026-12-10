# 策略流水线与版本声明

策略Dag、TaskNode及策略任务经`TaskGraphCompiler`转换为唯一`ActorAgentGraph`，由两后端共享内核执行。任务、起止、输入输出和同步整节点覆写使用[统一策略合同](STRATEGY-TASK-MIGRATION.md)，不增加上下文、生命周期或引擎适配层。旧版本文档和测量原件单独归档。

## 逻辑任务与实际工厂

当前`GraphPlan`格式为17。`taskCount`、节点`pipelineSize`和`taskBindings`描述真实任务槽位；`executionFactoryCount`描述实际执行工厂数。声明式策略节点可包含多项任务而只有一个节点工厂，逻辑规模仍按所有槽位校验，不能藏在外层工厂后绕过限额。

`GraphPlan.NodePlan`只使用包含全部字段的正式构造，包含绑定、执行策略、`NodeControls`、FanOut、Loop及策略元数据；没有省略字段的历史构造转发。`sameStructure`只比较其声明的结构维度，不能代替完整定义身份或持久可恢复性证明。

## 确切声明与实例工厂

`StrategyTaskDeclaration`包含实际Task类、完整`TaskDescriptor`和冻结配置。注册、编译、schema与版本校验不试构造任务或调用业务来猜测类型。`StrategyNodeDeclaration`包含handler版本、有序任务声明及正式`NodeControls`，不使用旧就绪对象。

`addDeclaredTaskNode`的工厂接收冻结声明，必须据它创建本次节点和任务；附加元数据不等于实际传入配置。节点类、边、名称与任务顺序在运行前复核，原型、复用节点/任务、null与工厂异常按正式错误合同处理。分支和Join使用统一控制声明，不能把任意外部回调当就绪协议。

匿名代码工厂与任务实例可以用于其明确的内存合同；这不是历史API兼容入口，也不自动具备发布或恢复身份。当前`StrategyFactoryKind`为`TASK_INSTANCES`、`PER_RUN_NODE`和`DECLARED_PER_RUN_NODE`；发布/持久准入要求完整确切声明，不能给不透明对象补默认版本。

## 发布、查询与恢复

`StrategyGraphs.compile`只编译定义，不创建运行或派发任务；宿主定义验证钩子应保持纯验证。发布后使用确切图与handler版本，更新实现须升级声明。`GraphPlan`查询摘要不含任意Java闭包或全部运行状态，不能直接当作恢复镜像。

动态图的当前结构通过`effectivePlan`和`topologySnapshot`查询，初始`plan`保持初始含义。持久恢复还要求正式checkpoint、效果/预算及执行配置合同。可执行实例见[策略发布](../examples/consumer/src/main/java/example/StrategyPublicationExample.java)与[策略控制](../examples/consumer/src/main/java/example/StrategyControlsExample.java)，实际制品验证见[最终资格](RUNTIME-FINAL-ACCEPTANCE.md)。

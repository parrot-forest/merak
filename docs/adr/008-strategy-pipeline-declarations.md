# ADR 008：策略逻辑流水线与声明式节点

状态：2.0正式合同，采用唯一上下文和生命周期。

策略Dag与TaskNode经TaskGraphCompiler转为同一ActorAgentGraph；MerakStrategyTask及起止/输入输出钩子使用MerakTaskContext，AsyncStrategyTask使用相同生命周期及不可变异步body输入。不保留同义策略基类、上下文包装或重复pre/post。

GraphPlan分别计量逻辑任务数、pipelineSize与实际executionFactoryCount。StrategyTaskDeclaration及StrategyNodeDeclaration提供完整确切描述、冻结配置和NodeControls；发布/持久要求声明式每运行工厂，原型和任务实例不并发复用。

当前工厂类别为TASK_INSTANCES、PER_RUN_NODE、DECLARED_PER_RUN_NODE。匿名对象的明确内存合同不自动成为发布/恢复合同；不提供旧构造器省略字段或版本推断。具体边界见[策略元数据](../STRATEGY-METADATA.md)与[策略生命周期](../STRATEGY-TASK-MIGRATION.md)。

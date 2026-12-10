# ADR 005：值绑定、贡献与输出投影

状态：2.0正式合同。

值绑定声明只使用允许的参数、成功前驱贡献和本节点局部数据来源，引用节点同时参与同一拓扑校验；不添加脚本、JSONPath或任意对象反射。GraphPlan保存绑定摘要和完整身份元数据，运行时按冻结声明读取。

Values发布外层只读快照，ValueMap用于任务局部修改和显式独立副本，业务payload保留明确浅引用边界。节点流水线按顺序合并局部output/result，不重新发送祖先贡献；失败尝试不提交局部结果。输出投影及schema在成功和存储确认边界后才可观察。

同步、异步与策略共用MerakTaskContext；异步body使用不可变AsyncTaskContext。没有另一份上下文或结果适配层。合同见[值绑定](../GRAPH-BINDINGS.md)、[唯一策略生命周期](../STRATEGY-TASK-MIGRATION.md)和[终态结果](002-terminal-result.md)。

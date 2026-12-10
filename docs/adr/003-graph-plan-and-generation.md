# ADR 003：图定义、计划摘要与动态结构

状态：2.0正式合同，原阶段方案与测量单独归档。

`ActorAgentGraph`是可提交定义，`GraphPlan`为只读结构、确切绑定/策略和发布身份摘要。当前导出格式17，不保存Supplier、Task实例、SDK或任意Java业务对象。完整恢复还需确切发布定义与正式checkpoint，不能把计划查询JSON直接当作可恢复业务闭包。

`plan()`表示初始计划，运行时演进的有效结构通过`effectivePlan`与`topologySnapshot`查询。四模式生成图/未来PATCH/新图段/自身重写共享原run、权限、审批、期限及累计预算，候选经纯数据校验和提交屏障后原子发布。

旧导出格式和缺省字段在正式入口拒绝，不补版本、双读或降级；历史原件保留不变。schemaVersion、计划导出格式与各嵌套checkpoint版本各自核验。合同见[图计划](../GRAPH-PLAN.md)、[动态图指南](../RUNTIME-GRAPH-EVOLUTION-USAGE.md)和[快照](../CHECKPOINTS.md)。

# ADR 009：可选JDBC事务状态与单owner接管

状态：2.0正式合同。

生产使用JDK JDBC/DataSource接口，宿主提供驱动与RunStore；默认内存执行不携带数据库驱动。H2 2.4.240用于可重复合同、真实文件强杀及独立消费者验证，不外推其它数据库无需验证即可支持。

checkpoint、输入去重和outbox在同一事务确认，已提交投影与候选状态分开。超时、失败或UNKNOWN_COMMIT明确保留未知，不能派发未确认效果。JDBC schema2及每个嵌套数据族只接受当前格式，旧数据隔离保留，不自动升级或重置。

目标在图/任务/handler/执行配置与效果能力预检后claim新owner epoch；保留原run、期限、预算、操作键及审批消费，旧owner/回调不能覆盖新提交。未知远端写效果先按原键查询/围栏，不盲目重发。

具体入口、备份及双向后端回退见[持久运行](../DURABLE-RUNTIME.md)、[快照](../CHECKPOINTS.md)和[迁移](../../MIGRATION.md)。实际同候选功能、强杀、长稳及独立交付由[逐项验收](../RUNTIME-FINAL-ACCEPTANCE.md)固定。

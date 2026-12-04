# ADR 003：同一图上的结构计划与参数生成

状态：采纳；结构与任务合同基础已实施，完整绑定和持久身份按T04后续任务继续推进。

ActorAgentGraph继续持有可执行定义，GraphPlan承载经公共校验的不可变结构与任务绑定元数据。
不新增第二种Job、TaskContext、Result或执行后端。依赖和后继索引同时用于公开核对
与原ExecutionCoordinator调度；计划不保留业务工厂、配置、参数或运行计数。

不反射未知lambda，不调用业务Supplier的get/toString/equals/hashCode，不捏造handler
类型或版本。当前equals包含结构及可取得的绑定元数据，sameStructure仅比较结构，
两者都不能证明工厂行为相同或持久恢复兼容。版本化注册已接入确切版本、schema摘要、
效果与恢复声明，T04-04/08仍须补齐完整配置/绑定和definitionHash，元数据摘要不能替代它。

GraphLimits统一代码、JSON与策略适配的结构上限，活动节点和Actor另行准入。
策略原DSL先检查双向整数边和起止约束，普通DAG继续允许多根、多终点和独立组件。

GraphGenerator在有界编译池按本次冻结参数生成完整图，共享原deadline与资源账本。
返回后不提供拓扑重写入口；受控动态节点仍按P5/P6实施。晚到产物不能重建取消运行。

兼容：旧Builder、Node及JobHandle构造器保留。新增默认结构限制与更早的别名冲突检查
在迁移文档明确；旧手工句柄没有实际编译过程，plan返回空Optional。

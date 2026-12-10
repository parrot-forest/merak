# 当前源码、唯一内核与迁移退出审计

当前生产候选为runtime-matrix-v13，资格源码ZIP摘要为`becb43e41139c7c0ec2ce3a5a1243407bc90e48caaa4526efd8b7acd5d1ab713`，完整19阶段报告摘要为`0acee1fbc6c61d10e5f90a20b649c1cb9f5a07f6979fcf3d5c02937859e118e9`。历史P0/P9/P10审计、旧类名和数字已单独归档，不作为2.0入口。

## 当前职责

`MerakEngine`是唯一公开引擎，`RuntimeManager`负责中立装配与路由，`RuntimeServices`持有共享资源；`RunController`、`AttemptController`、`GuardianController`与`ExecutionCoordinator`只有一份业务控制实现。AKKA以真实Actor承载cell，EXECUTOR以有界控制泵/时间片承载，两者不复制Agent、动态图或持久状态机。

Task/策略/异步共用`MerakTaskContext`、`TaskLifecycle`、`TaskDispatcher`和`WorkScope`。公开句柄是`JobHandle`接口，终态结果是唯一不可变`MerakJobResult`；删除旧上下文、旧结果子类、占位字段、构造转发和坐标壳，当前实际API/消费者以同JDK资格JAR核对。

快照和恢复只有一套正式数据格式，旧格式效果前拒绝且原件保持。任务/图/handler/执行配置确切版本及预算、审批、操作身份在接管前核验，未知远端写效果先查询/围栏。外部SDK适配器只承接调用，不接管图/审批/预算/恢复。

## 范围和证据

当前结构清单为845个Java来源、7638个声明方法、433个公开类型；生产架构检查为430类型，口径不同，不能相加。十个核心配置的345测试类/1762声明方法及全部生产覆盖率分母另行核验，Java17每组4865、Java21每组4881，机制专属覆盖不冒充全部中立业务。

28项删除清单及C07/C08/C09/C10/C11/C27/C28七项职责绑定当前源码和真实报告；双JDK空公共缓存独立重建、所有消费者、实际模块路径与无Akka/Scala最小EXECUTOR均通过。99现行工具与56归档来源单独对账，工具分类不代替业务资格。

源码ZIP、实际制品、原始成功/失败、成本/长稳和追踪保存点的范围分别固定，避免跨候选拼接或用字符串零匹配代替职责审阅。当前中文文档的逐项状态由任务清单维护，全部状态和最终封套以[任务清单](TASKS.md)、[逐项验收](RUNTIME-FINAL-ACCEPTANCE.md)及[独立制品摘要](RUNTIME-DELIVERY-RESULTS.json)为准。

# 运行内任务事务状态与受限结算

`MerakTaskContext.state()`和`AsyncTaskContext.state()`返回本attempt的`TaskStateAccess`。同一运行的状态由共享`RunController`、原存储事务和确认投影管理，两协调后端共用。公开流程见[DurableRuntimeConsumerTest](../examples/consumer/src/test/java/example/DurableRuntimeConsumerTest.java)，完整接管见[持久运行](DURABLE-RUNTIME.md)。旧阶段组件与Agent接线原件单独归档。

## 读写和可见性

`read(key)`返回`CompletionStage<TaskStateSnapshot>`；不存在的键以revision=0和空数据表示。`compareAndSet(key, expectedRevision, next)`返回`TaskStateAccess.Update(applied, current)`，冲突返回当前快照，不修改数据或自动重试业务效果。

键、修订、值结构和字节额度在效果前验证；持久成功回执遵循同一次checkpoint提交。不能把未确认候选状态当作已成功预留。异步任务应组合stage，不能在控制owner等待存储；同步等待仍占选中业务执行域容量。

任务状态是显式业务数据，不是远端幂等证明。保存“准备调用”或扣除预算不能证明SDK是否发起或是否产生效果；外部恢复须结合稳定操作键、真实幂等、查询或围栏能力。

## Agent、审批与预算

当前Agent会话、工具精确参数授权/审批、已用预算和操作账本随正式checkpoint恢复；不是只保存组件却宣称完整Agent恢复。模型与工具的发起、确认、未知和已结算事实分开，未知写效果不得盲目重放或退回预算。

四模式演进及同/跨后端接管沿用原run、期限、审批消费、身份和累计用量。旧owner、旧等待/审批身份和迟到回调不能覆盖新提交。命名多Agent仍按明确内存合同执行，不能把单Agent持久证据外推为命名多Agent持久能力。

## 终态后的受限通道

`settlement()`提供有界`TaskStateAccess.Settlement`，使用完须关闭。终态对账只更新允许的既有业务记账，不能新增状态键或据此授权新的SDK调用；`isTerminalReconciliation`/`isSettlementOnly`表达该限制。未提供此能力时明确拒绝，不构造虚假可用通道。

取消、Future完成及post结束不等于外部操作已停止。迟到真实用量继续记账，未知额度按正式确认合同保留，实际结算后才释放对应租约；终态不重开，也不能让旧代际释放新资源。

当前完整矩阵、实际SDK消费者及两次审批/预算恢复覆盖这些边界；真文件强杀与内存H2审批恢复分别登记。停止与未知效果详情见[SDK停止恢复](SDK-STOP-RECOVERY.md)，原件及剩余风险见[最终资格](RUNTIME-FINAL-ACCEPTANCE.md)。

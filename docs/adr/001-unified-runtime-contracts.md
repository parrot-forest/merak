# ADR 001：统一运行时与资源合同

状态：2.0正式合同。此前阶段原文单独归档，旧兼容假设由T18修订2替换。

`MerakEngine`是唯一入口，`RuntimeManager`经中立Provider/cell/定时能力SPI装配。AKKA与EXECUTOR只承载控制单元，共用Run/Attempt/Guardian控制器、ExecutionCoordinator、TaskLifecycle和RunRecovery，不创建第二份Agent/动态图/持久状态机。

每次消息由单owner处理。worker和SDK回调仅发布带run/scope/node/attempt/owner身份的封闭事件；重复、旧代际或未知通知不能推进状态。控制消息与唤醒义务在原操作产生效果前预留有界信用，普通队列满不丢已接受结果。

RuntimeServices统一活动运行、节点/尝试、SDK/通知、等待和演进总额度，多后端不会复制限额。任务在选中平台/原生异步/受限虚拟域执行，控制owner不运行宿主业务。取消按真实退出/确认结算，不用Future取消证明停止。

完整契约见[正式API](../UNIFIED-RUNTIME-API.md)、[资源选择](../PLUGGABLE-RUNTIME-GUIDE.md)及[当前架构](../CURRENT-ARCHITECTURE.md)，实际资格见[逐项验收](../RUNTIME-FINAL-ACCEPTANCE.md)。

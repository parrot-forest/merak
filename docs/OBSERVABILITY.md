# 运行指标、事件续读与关联上下文

Merak 的指标属于引擎实例，`engine.metrics()` 返回常数空间的只读累计计数。
各计数器分别读取，不构成同一事务快照；累计耗时单位为纳秒，适合求差和平均，
不能直接当作延迟分位数。分位数由独立性能工具保存的逐次样本计算。

## 指标入口与口径

| 入口 | 内容与边界 |
|---|---|
| `metrics()` | 提交、容量拒绝、编译失败、编译/节点排队/执行耗时、节点启动/失败、四终态、回调失败、调试日志丢弃 |
| `metrics().control()` | 重试、跳过、ASYNC_WAIT/CHILD_WAIT/WAITING_EVENT 次数、按固定 CompletionRejection 枚举分类的迟到等拒绝、持久暂停及 owner 故障 |
| `metrics().storage()` | 存储调度接纳/容量拒绝/完成/失败、排队与 I/O 耗时、固定 DurabilityException.Reason 分类 |
| `storageStatistics()` | 有界存储调度的 reserved/running/queued；未启用持久化时全零 |
| `resourceStatistics()` | 准入节点、预留/已物化 Actor、等待运行、保留 attempt、事件等待及相应容量和拒绝 |
| `asyncStatistics()` | 本地异步登记、等待、续跑队列及接纳/拒绝/放弃 |
| `asyncOperationStatistics()` | 外部操作总额度、在途、取消待确认、固定类别额度/在途、结束/放弃；不证明远端已停止 |
| `observationStatistics()` | 回调、完成通知、观察者各自的容量、队列、失败和丢失计数 |
| `handle.taskDiagnostics()` / `AgentResult` | 单次 Agent 的轮数、工具调用与预算诊断，受会话/诊断限制；不提升为全局高基数标签 |

`submissions` 包含普通提交、持久提交及恢复尝试。容量拒绝单独计数，不从提交数减去；
参数校验失败也不冒称已执行。`nodesStarted` 是执行尝试计数，重试可能多次启动同一节点。
存储 `completed` 含成功和失败；`operationNanos` 不含其完成通知执行时间，
dispatcher 的 `failed` 表示调度回调逃逸异常，与业务 I/O 失败不同。

控制事件只有进入公开 journal 后才更新指标。持久运行先提交，再发布并计数；
尚未确认的候选事件、失败事务及恢复载入的旧历史不重复计数。
持久暂停完成原 owner 句柄但不是业务 FAILED，单独计 `durableSuspensions`。
存储错误导致 owner 结束、且公开视图尚无已确认终态时记 `durableOwnerFailures`。
只有已确认的业务终态进入四终态累计计数。

所有默认维度来自固定枚举或配置的有限操作类别，没有 runId、节点名、工具名、参数、
异常消息或业务对象标签。宿主采集器可以自行关联 trace，但应自行控制标签基数。

## 有界观察与持久续读

`handle.events()` 返回尾部历史及 `lastSequence/droppedHistory/droppedDeliveries/observerFailures`。
`eventHistoryCapacity` 限制单运行内存历史。`handle.observe(consumer)` 先回放保留历史，再在
独立 observer 执行面送事件；`observerBufferCapacity` 限制每个订阅，慢订阅丢弃最旧待送事件。
订阅数量受 observer 工作线程及队列限制，满额时明确拒绝。阻塞或抛错的观察者不能阻塞
控制 owner、工作线程、结果完成和普通回调；不响应中断的宿主 observer 不能被安全强杀。
终态订阅排空后自动关闭；`subscription.close()` 不取消运行。

内存历史不是可靠消息队列，重启不能恢复已丢失部分；观察者投递也不是业务提交确认。
需要可靠消费时显式使用持久模式的 outbox：

```java
var page = store.pendingEvents(runId, afterSequence, pageSize);
for (var event : page) {
    consumeIdempotently(event.eventId(), event);
    store.acknowledge(runId, currentOwnerEpoch, event.eventId());
    afterSequence = event.sequence();
}
```

`afterSequence` 为排他游标，sequence 递增但允许间隔。页同时受条数及总字节限制，
以实际最后一条续读。未确认消息可重送，消费方须按 eventId 幂等。
`pendingEvents` 返回未确认消息，不是永久审计历史；确认后不再出现在该查询中。
清理由当前 owner 显式调用 `pruneAcknowledged`，不删除未确认消息且不重置 sequence。
交接 owner 后必须使用新 epoch；全部历史保留、归档与删除边界见
[RunStore](RUN-STORE.md)及[保留维护](RUN-RETENTION.md)。

## MDC 与调试日志

工作、编译、异步本地续跑、回调、结果通知、存储和观察执行边界使用 DiagnosticScope，
设置 Merak 的 runId/nodeId，退出时恢复进入前完整 MDC，包括任务或回调抛错的情况。
借入线程池的宿主原上下文会恢复；SDK 完成线程不会执行本地 Task 续跑。
Merak 不自动跨线程传播调用方的 OpenTelemetry span 或任意 `trace.id`，宿主应通过参数或
自己的 context wrapper 显式接线；这不会改变引擎的唯一 owner 和 attempt 身份围栏。
SLF4J 后端不支持 MDC 时不承诺有值，也不强制安装后端。

公共 RunEvent 与 `merak.execution` debug 日志分别发布。调试日志每运行最多32条，
节点/阶段名截断，仅记录关联标识、阶段和耗时，不渲染业务参数或异常载荷；关闭 debug
不生成该日志。异常、丢弃均有有限计数，日志本身不参与业务状态决策。

## 验收范围

- `runtime-storage-metrics`：51项相关测试通过，覆盖计数、持久确认、存储失败/容量和当时的旧快照构造器；该构造入口现已删除，当前快照要求完整字段。
- `observability-trace-contracts-v2`：28项通过，真实 MDC adapter 验证借入 worker/compiler、SDK 完成、异步 post、抛错回调及调用方上下文；首批夹具配置错误保留。
- `patched-dependencies-contracts`：230项通过，升级依赖后的指标、JSON/schema、Agent、持久与存储合同。
- EventObservationTest 验证慢观察者和有限缓冲、独立结果/回调、异常、取消订阅和自动释放；JdbcRunStoreTest 验证排他分页、字节限额、ACK/清理和 owner 围栏。

以上裁定 T10-01/02/03 的功能合同。最终双JDK全入口、性能和60分钟长稳分别独立验收，
不把专项测试数相加作为整体完成证明。

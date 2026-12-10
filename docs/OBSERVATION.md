# 回调与事件观察

这些接口观察同一个MerakEngine运行，不创建第二种调度器。运行owner只提交状态、元数据和内部结果，不执行用户回调。内存事件有丢弃边界，持久事件续读遵守RunStore/outbox的同事务确认与去重合同。

## 结果与回调

`JobHandle.await()`读取内部结果，不等待回调执行。`completion()`返回调用方独立的CompletionStage视图；其`toCompletableFuture()`提供Future操作；取消、complete或obtrude该视图不能修改内部结果，也不取消运行。每次接收预留首个视图的发布容量；未完成运行的额外视图另行准入，完成后的新视图可直接读取已有结果。

需要轮询完成状态时，在循环外取得一次`completion().toCompletableFuture()`视图，循环中复用它的`isDone()`；同一观察者
不应每轮重新调用`completion()`。每次调用都申请独立视图，未完成的视图会一直占用
发布容量，达到`completionQueueCapacity`后明确拒绝。只需等待结果时直接使用
`handle.await()`或对取得的视图调用有期限的`get`。完整审批轮询示例见
`examples/consumer/src/main/java/example/AgentGraphToolExample.java`。

默认thenApply、thenAccept、thenRun、thenCombine、thenAcceptBoth、runAfterBoth、applyToEither、acceptEither、runAfterEither、thenCompose、handle、whenComplete、exceptionally及exceptionallyCompose都在专用回调池执行。不带Executor的Async变体使用同一执行面。回调登记预留容量，被跳过或取消的延续释放未使用登记，实际执行结束后释放其余登记。容量满时明确拒绝，不执行CallerRuns。

显式指定Executor的Async变体保留宿主选择，宿主负责线程上下文和资源生命周期。JDK静态allOf/anyOf返回的普通Future不继承本库子类行为，其同步延续可能占用发布线程；发布池独立有界，在新提交时预留容量，不能因此把Actor阻塞或把内部结果覆盖。

`engine.submit(job, RunOptions.builder().observer(observer).build())`在接收业务前预留回调容量。`RunObserver.onCompletion`失败计入metrics.callbackFailures，`onFailure`也在该回调工作中执行；失败处理函数再抛错单独计数，不修改运行结果。日志只记录runId和错误类型，不输出异常消息或业务值。

同Job的运行标记在内部终态公开前由框架释放，因此回调可重新提交该Job。回调或观察者可调用close；关闭不等待当前执行面自己的线程，已经接受的工作继续排空。关闭后仍可await、get完成视图和读取事件；新默认回调登记拒绝，显式宿主Executor仍可处理已读取结果。既有异步组合等待外部stage时可能晚于close返回，空闲执行线程允许退出，不保持无限空闲线程。

## 事件

`handle.events()`返回EventSnapshot，包含runId、lastSequence、历史丢弃、交付丢弃、观察失败计数、terminal标记及保留事件。列表和记录不可变，旧快照不随新事件变化。lastSequence从1递增，历史丢弃数加保留数量等于已提交事件数。

RunEvent分为运行状态、节点状态与完成拒绝。事件只含身份、执行revision、状态及拒绝枚举，不含Values、参数或Throwable。未经校验的完成身份不进入拒绝事件，避免把随机ID和巨量字符串保留到历史中。状态变化仍由同一RunController/ExecutionCoordinator提交，观察者错误不推进执行修订。

事件新增可选graphReference，记录当时已经确定的发布图完整身份。提交时固定的引用进入
接收及后续全部事件；参数生成图在编译前引用为空，历史事件不事后改写。句柄的
graphReference可在接收固定图时查询，编译计划仍按原时点提供，详见[图发布合同](GRAPH-PUBLICATION.md)。

引擎身份快照的lastSequence包含早期ACCEPTED/COMPILING、节点状态、运行终态及拒绝事件，与事件流序号一致；transitionCount只统计运行状态转换。各只读视图分别发布，不提供跨视图事务快照。只用一个节点状态不能替代运行完成结果。

`handle.observe(consumer)`先重放保留历史，再交付新事件。每个订阅有独立邮箱，回调串行、按序、最多一次交付同一事件；不同观察者可以并行。订阅数满时抛RejectedExecutionException。邮箱满丢弃最旧事件，所以序号可能有间隙；运行终态不依赖事件交付完成。观察者长期阻塞时，运行结果和其他执行面仍推进，观察者继续占用其名额与有限缓冲。

观察函数抛Throwable时计数并继续处理后续事件，不改写主结果。EventSubscription.close幂等，丢弃尚未执行的邮箱内容并计数；正在执行的一次回调可以完成，退订不取消运行。终态后订阅排空并自动释放，运行已结束但引擎仍开放时可以重放保留历史；引擎关闭后拒绝新订阅。owner停止后的dead letter不能计入owner事件或拒绝计数。

## 配置与计数

| 配置 | 默认 | 限制对象 |
|---|---:|---|
| callbackThreads | 2 | 用户默认Future延续及callback API并发 |
| callbackQueueCapacity | 4096 | 回调从登记到执行完的预留总量，同时为实际队列上限 |
| completionThreads | 2 | 公共结果视图发布并发 |
| completionQueueCapacity | 4096 | 尚未发布完的预留视图总量，同时为实际队列上限 |
| observerThreads | 2 | 不同观察者的执行并发 |
| observerQueueCapacity | 1024 | 活跃/重放/排空订阅总量及待调度邮箱上限 |
| eventHistoryCapacity | 128 | 每运行保留的事件数 |
| observerBufferCapacity | 128 | 每观察者邮箱的事件数 |

所有限制必须为正。预留量不额外加worker数，防止工作释放登记到线程真正退场之间产生无法兑现的排队容量。各池独立，终态结果不借用回调或观察者队列。

observationStatistics.callbacks/completions报告登记、拒绝、执行完成、逃逸工作异常、预留量与在跑/排队工作数；用户函数的失败以metrics.callbackFailures记录。observationStatistics.observers报告事件总量、历史/邮箱丢弃、观察失败、登记拒绝与订阅负载；running/queued是邮箱工作负载，不是事件数量。EventSnapshot计数只属于该运行，EventSubscription.droppedEvents只属于该订阅。计数是瞬时读取，不是多字段事务。

相关测试包括CallbackFutureTest的全部默认延续族、CallbackIsolationTest、EventJournalTest、EventObservationTest，以及独立消费者从真实JAR调用的取消/事件/回调流程。完整报告按TASKS.md关联的原始批次核对，不能把本文能力说明当作验收报告。

# 异步任务与统一流水线

`AsyncTask extends Task` 接入已有 MerakEngine / ActorRuntime、图编译与协调器。
代码图和 JSON TaskRegistry 都可以返回 AsyncTask，旧同步 Task 继续使用原方法。
没有增加第二个引擎或业务执行池，也不引入额外SDK依赖。

## API 与数据

```java
var task = new AsyncTask() {
    public CompletionStage<TaskOutcome> executeAsync(AsyncTaskContext input) {
        return client.read(input.boundInputs()).thenApply(reply ->
                TaskOutcome.result(Values.of("answer", reply)));
    }
    public void postExecute(MerakTaskContext context) {
        // 与同步Task相同，在引擎原有worker池执行。
    }
};
```

AsyncTask 继承原 preExecute / postExecute。同步 execute 方法仅作为接口兼容保留，
手工直接调用会明确拒绝；引擎会识别 AsyncTask 并调用 executeAsync。
TaskRegistry 不需要另一份注册表；版本、配置、效果声明和工厂冻结继续复用原合同。
宿主仍需用确切版本/handlerVersion描述实现，纯编译不会试构造任务来推断其Java类型。

AsyncTaskContext 只包含本次 AttemptIdentity、参数、输入绑定、直接前驱输入、
已有局部 output/result 和独立 inheritedResult 的只读快照，以及取消查询/登记能力。
不把可变 MerakTaskContext 传给异步函数，也没有 setOutput/setResult。
Values 和业务负载沿用浅快照合同，宿主仍负责 payload 对象自身的并发安全。
保留的异步输入快照不会随着后续 post 或流水线修改而改变。

TaskOutcome(output, result) 是本任务的局部贡献，按流水线顺序合入当前局部容器，
命名键后写覆盖，最后非null默认槽胜出。它不自动复制祖先贡献。post 能读取合入后的
结果；后续 Task 严格等待异步完成及其 post。节点全部任务成功后才做输出投影/schema
并向协调器提交，失败尝试的局部数据不进入后继或最终部分结果。

## 执行线程

| 阶段 | 线程与行为 |
|---|---|
| 工厂、pre、同步 execute | 原有界worker池 |
| executeAsync 发起与whenComplete登记 | 原有界worker池；发起函数本身阻塞仍占worker |
| 异步等待 | 不占worker，节点状态ASYNC_WAIT |
| 外部stage完成回调 | 只将不可变完成信号存入桥并唤醒续跑登记，不运行post或其它Task |
| 续跑投递 | 单个内部调度线程只投递到原worker；队列暂满后延后重试，登记及调度数量有界 |
| 合入结果、post、后续任务 | 原有界worker池，重新进入原MDC及引擎扩展快照 |

同步和异步都只用 NodeCompleted 完成协议携带 event/run/node/attempt 身份，
由原 ExecutionCoordinator 串行接纳。等待与恢复执行的节点状态同样由owner更新。
不会通过 join/get 阻塞worker等待 CompletionStage。

每个异步尝试预留一个续跑登记，容量当前取 maxMaterializedNodes。登记覆盖
等待、待续跑及取消后尚未执行完的post，并一直保留到该尝试收尾。
容量不足在外部异步函数调用前明确拒绝，适用post仍在当前worker执行一次。
同一尝试的多个异步任务复用一份登记；控制队列和待续跑集合受该容量限制。
worker队列暂满不会把post转到完成回调或控制线程执行，也不会另建线程绕过限制。

同一运行的初始调度窗口按worker宽度和有限队列份额计算；ASYNC_WAIT不再占用该
窗口。owner按完整AttemptIdentity去重登记等待，在续跑、完成、重试和运行终结时
撤销；旧尝试或重复状态不能额外释放窗口。接纳ASYNC_WAIT后立即尝试调度其它就绪
节点，不必等外部请求完成。异步等待仍占节点Actor、续跑登记、累计尝试及外部操作
额度，不能据此绕过maxMaterializedNodes、maxInFlightAsyncOperations或worker有界队列。
等待通知在whenComplete登记返回后才发送；登记函数本身阻塞时仍占用worker及逻辑窗口。
事件等待的调度语义留给后续专门能力，不把它与ASYNC_WAIT混算。

`engine.asyncStatistics()`提供容量、存活/等待/排队登记、累计接纳/拒绝/续跑/异常
遗弃及关闭标记。runningTaskCount只计真正占worker的阶段；等待异步不混入运行线程数。
这些计数是引擎尝试和续跑登记，**不是底层网络操作已经停止的证明**。
外部操作使用下文独立的类别和总量额度，均由原资源总账持有；节点Actor额度继续生效。
原metrics.executionNanos记录整个节点尝试的墙钟耗时，异步等待也包括在内，不是worker
CPU时间；runningTaskCount/queuedTaskCount才用于查看当前工作池占用。

## 错误与一次收尾

- pre返回false：不发起异步，仍执行一次post；pre本身抛错：沿用原合同，不执行post。
- executeAsync同步抛错、whenComplete登记失败、stage异常完成：统一为尝试失败，post一次。
- null stage / null outcome：永久接口合同错误，不自动重试，适用post仍执行一次。
- CompletionException / ExecutionException包装在worker上解开；Error、中断、取消和
  容量失败仍沿用不可自动重试合同。
- post抛错：已有主因时加入suppressed，否则成为主因；不会再调用第二次post。
- 自定义stage重复回调：仅接纳第一份信号；已经回调后再抛登记异常也不能覆盖首信号。

完成桥不保留可变上下文，取消或完成后断开续跑登记与信号。无法移除的外部stage
回调此后不能保留整个流水线、引擎或工厂闭包。真实弱引用/GC测试保留一个未完成的
外部Future，确认已取消任务的工厂载荷可被回收，再验证迟到值不会进入运行结果。

## 取消、预算与关闭

AsyncTaskContext.onCancellation(action)沿用每尝试取消scope。宿主应在外部操作发起前
预留动作登记，取消动作在原专用取消池执行；成功完成撤销登记。动作可请求SDK停止，
但调用CompletionStage.cancel或收到本地取消不等于远端副作用已经回滚或停止。
完成后的scope拒绝新增登记，并解除对原工作scope/取消执行面的引用。

取消、尝试超时、失败及作业关闭会封闭异步桥，取消本次动作并请求收尾续跑。
即使外部stage永不完成，适用post也可在原worker执行一次；它可能发生在取消终态
交付之后，不能再提交局部值或重启后续任务。新尝试有新上下文、Task、stage和身份。
旧stage在新尝试等待期间完成不能结束新尝试；取消后迟到成功不能覆盖终态。

原attemptTimeout覆盖发起、异步等待、续跑等待、post及后续流水线，不重置；
节点retry.maxElapsed与作业总deadline同样继续生效。queueTimeout同时用于初始尝试
排队和每次异步完成后的独立续跑排队，0表示该项无限，具体门槛及证据见下文。

正常engine.close先取消作业、请求异步post并等待登记排空，再关闭拥有的worker；
借入worker保持宿主所有权。所有等待共用原close预算。post阻塞或worker不可用导致
无法在预算内清理时，close明确失败，并将未排空登记计入abandoned，解除框架引用；
不伪报已完成post或外部操作停止。忽略中断的业务/SDK无法由Java框架强制停止，
适用边界与原同步任务相同。外部直接终止ActorSystem属于异常终止，不是正常排空证明。

## 核心路径历史证据

`async-core-full`：JDK17/21各502项库、12项默认消费者、12项宿主版本消费者，
零失败/错误/跳过；JDK21行3944/4215、分支2410/2823，原覆盖率门禁通过。
sources/Javadoc/JAR均生成。真实JAR示例AsyncTaskExample从JSON登记异步任务并发布
固定引用，异步等待期间唯一worker先完成其它作业，返回21后继续同步Task得到42。

报告SHA-256：`34d6bdbf8f6871a3765e14688a85495fc272fbce0d8566575d2485c873065e8d`。
JDK21 JAR SHA-256：`f839ef98745b53becab302edb9f23093f0ab25c3e432509e88ccd77b8ea551d7`。

AsyncTaskIntegrationTest覆盖混合顺序、只读快照、即时/重复回调、同步发起及登记错误、
null与异常、主因/suppressed、退避重试、超时旧新stage并存、取消/正常关闭、24个未完成
调用释放唯一worker、借入池队列饱和、待清理占用容量及阻塞post使关闭明确失败。
AsyncRetentionTest覆盖未完成stage的真实GC边界；原同步预算、取消/扩展及完整回归保留。

该历史批次不裁定之后的续跑排队预算和类别额度；新增合同与证据见后文。
该历史批次没有累计尝试边界或旧策略内部适配的证据；这些能力的当前合同见后文。
更多跨功能竞争矩阵、分支/动态图/Agent/恢复仍须独立实施及验收。
后续分支/动态图/Agent/持久恢复和整个P4依赖门槛继续保留，不按测试数量裁定完成度。

## 独立续跑排队预算

`queueTimeout`现在覆盖每次尝试的初始排队，以及每一份异步完成信号触发的续跑。
完成信号被首次接纳时创建ContinuationDeadline；它同时覆盖AsyncContinuations等待
投递、worker队列已接纳但尚未开始，以及原工作段尚未让出时的待续跑信号。
外部stage尚未完成的网络等待不计入本次续跑排队时间。

每份续跑时钟有独立UUID；timer键同时带AttemptIdentity和续跑身份，owner只保留
每个活动尝试当前待开始的时钟。worker和owner共享此时钟的开始/过期门槛，及时通过
worker开始门槛后冻结排队预算。owner即使晚处理排队/开始通知，也不能把已经及时开始
的post或后续任务误判成排队超时。旧时钟不能影响同尝试后来的异步任务或新attempt。
时间采用单调差值，负基点、long跨界、0无限、精确边界及开始/过期争用均有测试。
续跑排队时节点仍为ASYNC_WAIT，原QUEUED表示本次尝试初始入队；全局待续跑数见
asyncStatistics，真正进入续跑worker后才回RUNNING。

owner观察到过期后先复核原作业deadline及该attempt的既有预算，再通过统一身份协议
提交失败。新局部阶段为`AttemptTimeoutException.Phase.CONTINUATION_QUEUE`，按原
`RetryPolicy.FailureKind.QUEUE_TIMEOUT`决定是否重试。未开启重试时作业FAILED，节点及
最近attempt为TIMED_OUT；原作业总预算耗尽仍为作业TIMED_OUT。已经耗尽的执行或节点
预算不会被改写成新的队列原因，续跑也不会重置它们。

独立预算不依赖worker腾空，也不需要实际进入worker队列才开始：只有queueTimeout
非0而其它三项总预算都为0时，借入worker一直被宿主占用，owner仍可有限交付失败。
失败尝试的异步贡献不会发布。取消或队列超时后，已经预留的清理登记/受保护续跑仍
保留，worker可用后执行适用post一次；没有在owner线程执行post或丢弃清理来提前释放
容量。post可能晚于失败终态，超时不证明底层网络停止，也不证明post已经结束。

queueTimeout为0时不创建续跑时钟，沿用无限排队语义，仍受其它预算和关闭约束。
取消触发的纯清理不会再创建新排队时钟；清理超出正常关闭预算仍明确失败并计abandoned。
终态后的post不能改写已交付结果；其迟到异常现由下文独立有界收尾诊断保存。
本节历史批次自身不作为新增诊断实现的验证依据。

JSON字段和GraphPlan格式6不变，原`queueTimeoutMillis`同时约束续跑；声明hash不证明
不同引擎版本运行语义等价，持久恢复兼容性仍须后续独立验收。公开JAR示例见
`examples/consumer/src/main/java/example/AsyncContinuationQueueExample.java`：从JSON设定
300ms队列预算，宿主占满借入worker与队列，先得到CONTINUATION_QUEUE失败，释放worker
后post一次，且失败贡献未进入结果、借入池没有被引擎关闭。

最终`continuation-queue-full`：JDK17/21各513项库、13项默认消费者、13项宿主版本
消费者，零失败/错误/跳过；JDK21行4015/4289、分支2479/2907，原覆盖率门禁通过。
44项定向及完整回归保留原始报告；没有覆盖掉历史core批次。

- 完整报告SHA-256：`8b6955fee4173e7be9e4aa0de52cd918c99e59a4f6af05ba1dae8391b5e43efa`。
- JDK21 JAR SHA-256：`fc2a0813c07a14e2ca16734ffbe1987c16c1b39694b98fb6c531c4b0c732073b`。
- ContinuationDeadlineTest和AttemptDeadlineTest验证共享开始门槛、同尝试不同续跑身份、
  旧计时器、预算不重置、已完成不误判及其它局部预算优先。
- AsyncContinuationQueueTest使用真实引擎与借入worker，覆盖待准入/已入worker队列两种
  饱和、网络等待不消耗排队预算、正常开始后长post不被旧队列计时器误杀、两个异步
  任务的新时钟、QUEUE_TIMEOUT专类重试保留旧post、取消先接纳及失败贡献隔离。

## 外部操作类别与取消确认

引擎配置`maxInFlightAsyncOperations`限制整个引擎的外部异步操作，默认4096。
`asyncCategoryLimits(Map.of("http", 16, "database", 8))`进一步限制指定类别。
没有单独配置的类别仍受引擎总上限限制。AsyncTask可覆盖`operationCategory()`，
默认返回`default`；该方法在worker调用，类别为1–128字符且不得带首尾空白。
配置最多1024个类别并在启动时复制，运行中的类别计数只保留当前占额条目。

每次AsyncTask发起前，同时核对总量、类别、原续跑登记及worker额度；额度不足
以RejectedExecutionException失败，不调用executeAsync，也不自动重试或排入无界
请求队列。pre已通过时适用post仍执行一次。其它类别及同步作业可继续使用worker。
同一节点流水线有多个异步任务时，每个任务分别准入；前一个SDK返回终止信号后
才释放其额度，后一个任务仍需重新准入。重试不会复用旧请求的额度。

操作结束与本地收尾分开核算：

| 信号 | 外部额度 |
|---|---|
| stage成功或以非取消、非显式未知异常终止 | 首次信号释放；重复回调不重复释放 |
| 发起函数同步抛错或返回null stage | 接口发起失败，释放预留；宿主不得遗留未返回句柄的外部调用 |
| 显式UncertainAsyncOperationException（同步或stage） | 保留原额度，不自动重放；直到真实完成/宿主确认或关闭记录abandoned |
| 本地取消、超时、post完成、原续跑登记关闭 | 保留额度，直到SDK终止或宿主确认 |
| stage以CancellationException终止，包括包装异常和Future.cancel | 保留额度，不推断底层网络已停止 |
| whenComplete登记抛错而没有先到终止回调 | 保留额度；登记失败并不证明外部调用停止 |
| 引擎关闭时仍未确认 | 计入abandoned并封闭账本，不计为完成或取消确认 |

取消动作仍通过`onCancellation`进入原有界取消执行面。宿主确认远端已停止后，
调用该次AsyncTaskContext的`acknowledgeCancellation()`；首次释放返回true。
本地尚未取消/超时时返回false，重复确认、旧请求已释放、引擎关闭后确认也返回false。
调用取消方法、执行取消动作或Future.cancel本身都不足以调用这个确认方法。

无法确定SDK是否已经发送请求时，适配器应显式抛出或以stage返回
`UncertainAsyncOperationException`，不能走普通发起失败路径假称外部操作未开始。
该异常即使任务声明可安全重放也不自动重试。普通同步发起异常的旧合同保留；宿主必须
确保它确实没有遗留外部调用。Agent适配器对SDK同步抛错/null stage采用显式未知合同。

`AsyncTaskContext.control()`提供只含AttemptIdentity与合作取消/确认能力的
`AsyncTaskControl`，不保存参数、output/result或历史。需要长期保留取消能力的SDK可保存
该视图，避免方法引用捕获整份AsyncTaskContext。它仍是同一attempt、同一取消scope及
原外部额度，不创建第二套控制器。AgentCallContext已经使用这个轻量视图，未完成SDK
Future保留时仍验证发送的上下文列表可以在取消后回收。
对没有独立终止确认的SDK，应等待其真实终止信号；无法确认的请求继续占额，
新请求会明确拒绝，避免反复取消绕过上限。业务副作用是否已发生仍由宿主幂等合同处理。

外部回调在本地桥detach后，只保留一个有界额度句柄及元数据，不保留运行、Task、
工厂或上下文。迟到正常SDK终止可以释放自己的额度，但不能发布旧值、重启运行，
也不能释放新请求的额度。已有真实GC回归继续检查未完成Future不保留工厂载荷。

`engine.asyncOperationStatistics()`提供总额度、在途/待确认数、只读类别上限/在途映射、
接纳/拒绝、完成释放、明确取消确认、关闭时未确认遗弃及关闭标记。
completed包括正常stage终止和发起失败后的预留释放；它不等于业务成功数。
关闭后inFlight为0须结合abandoned读取，不能据此宣称远端操作均停止。
`asyncStatistics()`继续报告本地续跑登记，两者不是相同生命周期或相同计数。

JSON schemaVersion=1和GraphPlan格式6保持不变：类别由确切版本的任务实现选择，
限额是引擎运行配置，不通过纯编译实例化任务推断类别，也不加入业务图声明hash。
独立JAR示例`examples/consumer/src/main/java/example/AsyncOperationAdmissionExample.java`
从JSON发布固定图引用，先取消旧请求并验证新请求被拒绝，宿主确认后再运行得到42。

本轮定向验证包含类别/全局并发准入、确认与正常完成竞争、类别条目回收、配置复制、
未知操作关闭、登记失败迟到回调、局部取消与Future.cancel、旧确认不释放新额度、
超时重试旧请求占额、慢取消动作、连续异步任务、反复取消仍受限及引擎隔离。
`async-operation-admission-targeted-v2`保留测试调用不存在工厂方法导致的编译失败；
修正为既有构造器后v3的38项、扩展v4的41项全部通过。完整回归独立记录，
这些证据不关闭旧策略内部异步、动态图、Agent或持久恢复。

最终`async-operation-admission-full`：JDK17/21各529库、14默认消费者及14宿主版本
消费者全部通过，零失败/错误/跳过；JDK21行4095/4375、分支2545/2977，覆盖率门禁通过。
完整报告SHA-256：`72472ee6a0f9aa5d42db9e1064457878b0b348f25034a3a2c659a2ca8ed93e79`。
JDK21 JAR SHA-256：`2e40eaa89ba7b9685b1026997b78391c96d1e2b435ddc2379b311c3e4fff6c51`。

累计尝试与接纳事件UUID另由`maxAttemptsPerRun`/`maxRetainedAttemptRecords`约束，
签发新attempt前准入，直到父Actor停止后回收；拒绝不执行下个工厂，已有成功贡献保留。
双JDK各537库+15默认+15宿主消费者完整通过，详见[运行协调](RUNTIME-COORDINATION.md)。
这部分本地记录释放不等同于未确认外部操作停止，外部类别额度仍独立保留。

## 迟到收尾诊断

`JobHandle.cleanupDiagnostics()`提供独立的CleanupSnapshot，即使await已经返回或
引擎已经关闭，也可继续查询该句柄后来发生的收尾错误。每运行容量复用
eventHistoryCapacity，默认128，但使用独立环形历史，不与owner事件竞争空间。
记录过多时覆盖最旧项并增加dropped；recorded是累计记录数，返回的列表和已读取
快照保持不可变。手工创建的旧JobHandle没有诊断来源时返回容量0的空快照。

每条CleanupDiagnostic包含该次AttemptIdentity、独立序号、阶段、错误类型、有限
错误消息及记录时是否已到运行终态。POST记录同步或异步Task的postExecute异常，
包括普通失败、取消后迟到、旧尝试重试后迟到，以及硬关闭之后仍在原worker退出的post。
ABANDONED表示本地续跑清理被迫遗弃，例如post阻塞超出关闭预算；它不表示post已完成。
ABANDONED不读取潜在自定义Throwable消息，避免控制执行面调用用户错误方法。

POST摘要只保留最多256字符类型名和512字符消息，不保留Throwable、stack trace、
suppressed对象链、Task或业务负载。读取自定义异常消息失败时用固定占位摘要，
诊断失败计入原diagnosticDrops而不改变任务结果。消息可能在worker读取，宿主自定义
异常的getMessage也应及时返回。摘要不是完整异常堆栈或持久审计；普通失败的原主因/
suppressed仍遵循已有MerakJobResult合同，诊断另外记录具体post错误。

诊断可由正在收尾的worker追加，不经过已停止owner的业务完成协议；不会推进运行
revision、owner事件序号、节点状态，也不调用事件观察者或重启后续任务。
recordedAfterTerminal仅描述追加时读取的运行快照；旧尝试标识始终保留，调用者可与
节点最近尝试比较。异常终态不会被改写成另一个结果，取消/超时不能因post错误变成成功。

32项定向验证包含取消后错误与owner事件/结果不变、第二次尝试成功后旧post错误、
关闭超时ABANDONED及随后POST双记录、原主因/suppressed、并发序号/精确覆盖数量、
文本截断/异常消息读取错误和真实GC证明摘要不保留Throwable及其业务载荷。
独立JAR示例`examples/consumer/src/main/java/example/CleanupDiagnosticsExample.java`
先拿到取消结果，再释放post抛错，验证可查询迟到摘要且结果、身份快照不变。

最终`cleanup-diagnostics-full`：JDK17/21各545库+16默认+16宿主消费者零失败/错误/跳过，
JDK21行4156/4439、分支2582/3021，覆盖率门禁通过。
完整报告SHA-256：`d133315bfa46cb8a2c1dcc50f099e863733b531a96d1759c0766e3a3317d92ed`。
JDK21 JAR SHA-256：`283433e0a93ecbfd1680232acda6cf360b8cbd9a715ede5f71f3544c2027e943`。
该诊断历史批次只裁定公共Task路径；旧策略逐任务适配的当前合同见下节，不能把
历史公共Task报告当作之后实现的证明。

## 旧策略节点内部异步

`AsyncStrategyTask extends StrategyTask implements AsyncTask`保留原策略验证、输入钩子、
pre/post和输出钩子，body通过`executeAsync(AsyncTaskContext)`返回不可变贡献。
也可以在已有core.task.Task子类实现AsyncTask。异步body不接收可变TaskContext，
继承的旧同步直接调用明确拒绝；宿主通过同一MerakEngine提交代码图、JSON或策略Dag。

标准SerialPipelineTaskNode及未覆写executeTaskPipeline的自定义节点在原worker创建
运行实例后，展开为内部生命周期适配任务，由唯一ExecutionActors.Pipeline逐项执行。
同步body仍同步调用，异步body复用原AsyncCompletion/AsyncContinuations，不创建内部
驱动器、额外线程池、子Actor或阻塞join/get。逻辑任务计数、外层工厂计数及发布声明
保持原GraphPlan定义；handlerVersion仍须由宿主描述真实实现版本。

节点输入逐项进入onInput和onReceiveTaskInputs，再调用onReady、适用onStart；
每个Task按verifyBeforeExecute、输入钩子、pre、body、post、成功后的发送钩子执行。
pre返回false仍post和发送，验证/输入/pre自身失败不post；body与post同时失败仍以前者
为主因并保留suppressed。成功末尾运行适用onEnd和节点发送钩子，最后发布节点贡献；
节点ready detector在成功或失败的worker收尾中完成一次清理。

直接代码图/JSON中的单个策略Task同样使用该适配；原公共preExecute(MerakTaskContext)/
postExecute(MerakTaskContext)位于策略生命周期外层，并保留跳过和异常语义。
每段同步修改、异步贡献和post修改按序在本次尝试的桥与公共上下文之间复制，默认槽、
已有局部结果、继承结果、绑定和命名前驱输入保持既有合同；旧异步请求快照不跟随修改。

原可变Task的实例占用跨异步等待保留到post和发送收尾结束。并发复用同一实例明确失败；
本地取消结果提前返回也不提前释放尚在post的实例。RuntimeExecution是幂等释放许可，
旧许可重复关闭不能释放后来的新占用；硬关闭遗弃不代表实例已经可安全复用。
声明式节点工厂仍须每次尝试提供新节点和新Task，编译/发布不试调用工厂。

异步等待状态、类别/总量在途额度、明确取消确认、独立续跑排队预算、尝试/节点/run
预算、整节点重试与身份拒绝均沿用原机制。迟到策略post进入同一cleanupDiagnostics，
旧stage在取消或新尝试成功后不能发布失败贡献；未完成stage也不强引用已清理工厂载荷。
未完成外部请求仍继续占其独立额度，不能因策略节点本地终态或实例释放绕过限制。

若自定义TaskNode覆写整段executeTaskPipeline，引擎保留其已有同步调用合同。
该调用栈可能自带循环、条件或同步前后处理，不能在任意位置安全切开；若其声明流水线
包含AsyncTask，编译阶段明确拒绝，节点运行工厂和业务均不执行。需要异步时，将内部
Task放入标准串行流水线，并把前后处理移入现有节点钩子；不能在覆写方法中join等待。
该限制不删除既有自定义同步节点能力，也不声称任意宿主同步调用栈已自动变成异步。

102项定向验证覆盖两种入口的11类生命周期结果、混合同步/异步默认槽及快照、节点
钩子/ready清理、声明式整流水线重试、旧stage隔离、同一续跑队列预算、借入池所有权、
实例占用与旧许可、取消后迟到策略post、公共外层钩子，以及真实GC。独立JAR示例
`examples/consumer/src/main/java/example/AsyncStrategyExample.java`分别从纯编译声明式
策略发布图和版本化JSON加载策略Task，验证等待期间唯一worker先跑其它作业、再得到42。

最终`strategy-async-adaptation-full-v2`：JDK17/21各565库+18默认+18宿主版本消费者
零失败/错误/跳过；JDK21行4234/4542、分支2657/3115，覆盖率门禁通过。
完整报告SHA-256：`c8b83a7829f762e8df4f9792e811c64323c7570e43b5b4a7500628bafc0322b4`。
JDK21 JAR SHA-256：`6d506e0bc79cc8746c5dee882dc73d9aab91ece72abb67c817aa0c6853a9f2c2`。
首轮full保留真实消费者错误：JSON示例误用dependencies字段，库565项通过但18消费者
中1项错误，未继续第二JDK；修正为既有dependsOn后新批次完整复验。
计划/JSON格式均未改变，以上证据不关闭后续分支/动态图/Agent/持久恢复。

## 同节点准备与SDK发起

`PreparedAsyncTask extends AsyncTask`在同一个attempt中分两阶段：`prepareAsync`只提交
纯数据准备（例如原owner的intent/CAS），确认后由原Pipeline在worker上调用
`executePrepared(context, prepared)`。准备阶段不得发起SDK。两阶段共用同一外部类别
额度、续跑ticket、deadline和pre/post生命周期，没有第二个调度器或额外执行器。

类别额度在准备前准入；满额拒绝不会创建业务预留。准备完成时立即把Values深冻结并
检查命名JSON/字节上限，等待worker期间修改原始集合不改变执行数据。准备输出不合入
节点贡献，只有最终TaskOutcome参与原结果/控制协议。准备失败、取消或迟到准备不会
发起SDK，并及时释放确定未发起的外部额度；SDK已发起后的取消沿用未知效果和确认规则。
业务预留仍须由调用方依照真实发起事实结算，外部在途额度不等于业务费用账本。

`PreparedAsyncTaskTest`覆盖两阶段单额度、原worker/attempt、owner确认、准备期间释放
worker、准备结果快照、8类无效准备、准备取消/迟到、SDK未知及40轮就绪/取消竞争。
JDK21的`prepared-async-final-targeted`50项相关回归与`prepared-async-final-consumer`1项
真实JAR消费者通过；旧准备阶段专项及交叉回归原件保留。本次为限定范围验证，不声明
新候选双JDK全量已通过。实际Agent模型和工具已使用本接口，见AGENT-RUNTIME-DESIGN。

## P4 组合竞争矩阵

`AsyncRaceMatrixTest`的6个JUnit参数化用例覆盖API/旧策略两种入口，共304次实际运行：
144次取消与三份重复完成竞争，64次Future.cancel与运行取消竞争，96次正常完成与
engine.close竞争。所有运行先通过输入绑定读取前驱和参数，保留成功前驱贡献，
成功时继续同步尾节点得到42。测试使用真实引擎/Actor/worker及并发门闩，不把同一
方法内的304次运行宣称为304个JUnit测试，也不据此推断生产负载上限。

每轮核对单终态、结果/节点/身份/事件快照不被迟到回调改写、post一次、取消动作
至多一次、失败不发布尾结果、只读异步快照不变，以及Job/节点/等待/累计尝试/worker/
取消登记/续跑登记回到基线。Future.cancel竞争时，本地终态可为CANCELLED或FAILED，
二者都不证明远端停止；外部额度保留到明确确认且重复确认不重复释放。关闭竞争
区分真实SDK完成与关闭时未确认abandoned，不能把清零当作外部停止证明。

定向61项通过；最终`async-race-matrix-full`双JDK各571库+18默认+18宿主版本消费者
零失败/错误/跳过，JDK21行4239/4542、分支2666/3115，覆盖率门禁通过。
报告SHA-256：`952c0b8b68f893c9150ad78ac88e0396f933c22a3e214a8aa60455744d1a6d6d`。
JDK21 JAR SHA-256：`ee43f4b07f5387f4c1c33d89e4b7623393b58baa916ed1841dea511b6fbac76e`。
三类join、分支、动态子运行和恢复的组合仍随对应能力另行验收，不能提前关闭整个计划。

## 分支竞争与等待窗口

`BranchRaceMatrixTest`增加6个JUnit参数化用例，共320次实际运行：96次三路同时成功与
重复完成、128次分支选择/空选择与总取消、96次明确接收失败/取消的ANY_SUCCESS与
总取消竞争。API及直接旧策略Task均在唯一运行时执行，单worker、三个Actor/外部
请求额度和五个累计尝试额度；核对唯一胜者及其继承贡献、Join至多一次、未选路径
不创建工厂/尝试、终态/快照不变、post一次、取消至多一次和全部登记基线。

首轮真实失败暴露异步等待仍占逻辑调度窗口，单worker第三个请求无法启动；修正owner
计数及唤醒后，三路均能等待。v2中竞争6项均通过，但新纯协调测试重复ASYNC_WAIT
触发非法转换，另请求了不存在的测试类；重复状态现明确忽略，v3更正类名后94项通过。
旧失败报告原件保留，不将它们改写为成功。

`examples/consumer/src/main/java/example/AsyncWindowExample.java`从真实JAR使用一个worker、
四项队列容量、32个未完成请求，同时执行另一作业，再逆序完成请求并按声明输入序聚合
得到528。首轮`branch-race-matrix-full`双JDK各618库+22默认+22宿主消费者全部通过，
随后受控阻塞反例发现whenComplete登记未返回就提前报告等待；`async-registration-window-red`
15项中1项实际失败。等待通知移到登记返回后，反例通过。v4另有1项竞争夹具把post
次数误等同于body次数，在pre成功而body前取消时错误；改为pre/post配对并限定body
至多一次后，v5最终95项定向通过，包含借入池饱和、准入、旧扩展和原304次竞争。
最终`branch-race-matrix-full-v2`双JDK各619库+22默认+22宿主消费者零失败/错误/跳过，
JDK21行4476/4785、分支2868/3338，覆盖率门禁通过；338文件源码快照与实际候选一致。
报告SHA-256：`4cf7a9bb850cf28c94093913ff020edee0f17e590a47be69796ef2a9e20c8c1f`。
JDK21 JAR SHA-256：`ab0ce228723274098dcde6c7ca05c638847516f220c8c2e10027173c5a467c39`。
历史成功和失败报告均保留。后续分支重试/总超时、动态子运行、Agent及持久恢复仍有
必需验收，不以此批关闭整个计划。

# 节点执行预算与有界重试

节点策略属于唯一 ActorAgentGraph / MerakEngine / RuntimeManager共享内核。本记录保存同步任务
流水线的尝试超时、尝试排队预算、有界退避重试和效果准入证据；后续已接入
CompletionStage核心路径和独立续跑排队预算，见[异步任务合同](ASYNC-TASKS.md)。
当前另有工具类别在途配额、累计尝试记录和标准策略内部异步流水线；各自证据见异步合同，
不能将本记录的历史同步批次解释为之后实现或整个P4已完成。

## 定义与入口

`NodeExecutionPolicy(attemptTimeout, queueTimeout, retry, executionProfile)` 是不可变声明，0 时长表示
该项无限。全部 Duration 均检查非负及可表示的纳秒范围，溢出不会饱和成别的值。
默认 `NodeExecutionPolicy.defaults()` 为两项无限、最大一次尝试、不自动重试。
`node` / `boundNode`的builder入口使用默认策略；直接构造Node时显式提供完整策略。
executionProfile为null时继承运行默认，否则引用宿主登记的有版本执行域。

```java
var retry = new RetryPolicy(3, Duration.ofMillis(10), Duration.ofMillis(200),
        2, 0.2, Duration.ofSeconds(5), Set.of(RetryPolicy.FailureKind.TRANSIENT));
var policy = new NodeExecutionPolicy(Duration.ofSeconds(1), Duration.ofMillis(500), retry, null);
var graph = ActorAgentGraph.builder()
        .policyNode("read", List.of(), policy, registry.bind(new TaskReference("read", "1"), Values.empty()))
        .build();
```

有输入输出绑定时使用 `configuredNode(id, dependencies, bindings, policy, factories...)`。
仍进入同一个图编译器、协调状态与工作池；未增加第二个引擎入口。
登记、build、发布和 JSON 解析均不为检查重试合同而试构造任务。

## 时间与状态

- 尝试排队预算从协调器发出该尝试开始，包括节点控制单元 物化及工作池排队。
  编译、初次等待控制单元额度和之前的图依赖等待不属于这一次尝试的排队时间，
  仍受原作业总 deadline 约束。
- 每次异步完成触发续跑后，用同一queueTimeout配置建立独立的排队预算，覆盖等待
  进入worker池和已入队等待worker两种情况，到worker通过开始门槛冻结。等待网络完成
  不消耗这一排队预算；新续跑不会重置原attemptTimeout、节点总预算或作业deadline。
- 尝试执行预算从 worker 实际开始，到该次整个流水线及 post 完成，包含工厂、
  pre、execute、post 和输出合同检查。不会为每个 Task 重置。
- `retry.maxElapsed` 从该节点第一次尝试排队开始，覆盖这次执行、全部后续排队、
  退避及重试后等待控制单元额度。它也约束第一次尝试，0 表示无限。
- 总作业 deadline 沿用接收时的同一预算，优先裁定作业 TIMED_OUT；重试不重置它。
  节点局部预算耗尽且没有后续尝试时，作业 FAILED，cause 说明局部超时。
- 计时使用单调差值。worker 开始/完成与 owner 的超时判断使用同一个 AttemptDeadline，
  已在限时内完成的工作不会因 owner处理消息延迟被改判超时。负 nanoTime 基点及 long
  边界跨越有确定性时钟测试。

队列超时会在业务工厂前失败。执行超时请求停止旧尝试控制单元、取消该尝试动作并中断
worker，但不声称已停止忽略中断的业务代码或外部请求。新尝试使用新的上下文、
Task 实例及 AttemptIdentity；旧尝试即使迟到成功，也不能覆盖已接纳的新结果。
在飞尝试、节点控制单元 和等待运行继续使用原有共享配额，不新增绕过配额的执行池。

## 重试合同

`RetryPolicy` 包含最大尝试数、初始/最大退避、倍率、抖动、节点总预算及失败类别。
最大尝试数在 1–1000 内，包含第一次执行。退避随失败尝试号增长，加入抖动后仍
不超过 maxBackoff；倍率必须有限且至少 1，抖动有限且位于 0–1。
退避和截止时间用 中立控制定时器，长时间分段复核；不使用 worker sleep。

| retryOn | 来源 |
|---|---|
| TRANSIENT | Task 显式抛出的 RetryableTaskException |
| FAILURE | 可重试业务阶段的其它 Exception，包括工厂、pre、execute 或 post 的异常 |
| TIMEOUT | 执行尝试预算耗尽，或业务抛出的 TimeoutException |
| QUEUE_TIMEOUT | AttemptTimeoutException 的 QUEUE 或 CONTINUATION_QUEUE 阶段 |

取消、InterruptedException、Error、工作池拒绝、空工厂结果和重复实例不会重试。
编译校验、输入绑定与输出合同错误不会因声明 FAILURE 而反复执行；节点总重试预算
和总作业 deadline 耗尽也不会重试。只有重试类别匹配、尚有次数，并且退避同时能
放入剩余节点预算及作业预算时，才安排下一次尝试。无法放入时保留本次失败作为主因。

重试边界是整个节点流水线。失败尝试中的 output / result 全部丢弃，不向后继或
最终部分结果提交；成功的其它节点贡献仍按既有合同保留。每次尝试重跑工厂、pre、
execute 和适用的 post；execute 与 post 同时失败时，execute 为主因，post 作为
suppressed 保存。pre 本身抛错时沿用原合同，不再调用该任务 post。

重试开启的所有 Task 必须确切版本化，声明 PURE / READ_ONLY，或者 WRITE 加
IDEMPOTENT。UNKNOWN、匿名/旧无版本及没有幂等承诺的写任务在 build 时拒绝。
WRITE + RECONCILE 当前也不能直接自动重试，后续需要实际效果确认协议。
声明只是宿主合同，Merak 不会从 Java 方法体推断效果或替宿主实现幂等。

每个重试 Task 工厂必须为每次尝试创建新实例。弱身份登记不调用业务 equals/hashCode，
不强引用历史实例；缓存 Task 或无捕获单例 lambda 可能因复用而被拒绝。需要重试时
用显式 `new Task() { ... }`，不要依靠 lambda 分配是否复用的实现细节。
局部任务对象中断与外部写入幂等是不同问题，两者都必须满足。

幂等写入的键应来自稳定 NodeIdentity，跨该节点的所有尝试保持一致；AttemptIdentity.id
每次变化，不能把它误当跨尝试的幂等键。不同 run 的 NodeIdentity 不同。
测试用宿主 ConcurrentHashMap 演示“写已完成但回复丢失”后的去重，只证明明确提供
幂等效果存储时的行为，不声称远程系统具有 exactly-once，也不替代持久 intent 验收。

## JSON 与计划身份

图JSON必须显式给出 `schemaVersion: 1`；无版本文档及未知字段在解析时直接拒绝，
不保留旧节点文档读取分支，也不静默忽略字段。

```json
{
  "schemaVersion": 1,
  "nodes": [{
    "id": "read",
    "tasks": [{"type": "read", "version": "1"}],
    "executionPolicy": {
      "attemptTimeoutMillis": 1000,
      "queueTimeoutMillis": 500,
      "retry": {
        "maxAttempts": 3,
        "initialBackoffMillis": 10,
        "maxBackoffMillis": 200,
        "multiplier": 2,
        "jitter": 0.2,
        "maxElapsedMillis": 5000,
        "retryOn": ["TRANSIENT"]
      }
    }
  }]
}
```

毫秒值必须为非负整数并能转换到受支持的纳秒范围。拒绝未知字段、任意类名、
脚本、无效或重复失败类别、错误 JSON 类型、非有限数字和越界次数。
配置只引用 TaskRegistry 已登记类型，不引入按配置反射加载任意类的入口。

GraphPlan 统一导出 **formatVersion=17**，NodePlan 包含纳秒级 executionPolicy、完整 retry 声明及可选执行域引用。
执行域为 null 时继承运行默认，具名域必须由宿主登记；动态图还要满足能力白名单。
equals 和 definitionHash 包含这些正式声明，sameStructure 只比较拓扑和流水线结构，不能判断行为等价。
默认停止合同、扇出结果模式和节点控制均显式进入计划身份，不根据是否使用某个能力输出不同格式。

宿主更换声明或实现版本后重新编译、准备和发布图，不能填入旧 definitionHash 冒充相同声明。
图输入 schemaVersion=1 与计划导出格式17是不同的版本域。历史摘要夹具只在测试中投影比对或作为拒绝输入，
生产没有旧计划 reader、字段省略器或降级分支。完整选择与执行资源合同见[接入指南](PLUGGABLE-RUNTIME-GUIDE.md)。

## 验证边界

`AttemptDeadlineTest` 测量可控时钟，不靠 sleep 判断边界；`NodeExecutionPolicyTest`
覆盖策略范围、深只读、代码/JSON 等价、声明 hash 和效果准入且不调用工厂。
`NodeExecutionPolicyIntegrationTest` 运行唯一真实引擎，覆盖流水线重跑、旧尝试迟到、
默认/耗尽/不可重试错误、队列和执行超时、退避取消、共享额度等待、局部与总预算、
每次尝试取消登记、主因/suppressed、失败数据隔离、实例复用拒绝及宿主幂等写入。

独立 JAR 示例 `examples/consumer/src/main/java/example/NodeExecutionPolicyExample.java`
从 JSON 构图、发布固定版本、两次瞬时读取失败后第三次得到 42，同时检查尝试数、
计划策略和句柄发布引用。最终回归证据以进度批次为准；定向通过不替代完整回归，
本记录不关闭异步、工具在途配额、动态图或持久恢复任务。

最终 `node-policy-full-v2`：JDK17/21 各487项库测试、11项默认消费者、11项宿主版本
消费者，零失败/错误/跳过；JDK21行3727/3990、分支2278/2657，既有覆盖率门禁通过，
sources、Javadoc与JAR生成成功。当前源码与该候选逐文件一致。

- 完整报告SHA-256：`c55a199943924c8091b4aa5407322d5be30b5a1dfafa4e660e8b679ab4ac4156`。
- JDK21 JAR SHA-256：`2fa80fa4c8a5a60acf98b9df6fa470b239eff75591d1880e20b5847040404ccf`。
- `node-policy-targeted-v2`保留59项中1项测试错误：把编译阶段缺参错误误当成已有节点
  尝试。修正断言并加入真正的worker前驱缺值后，`targeted-v3`的59项全部通过。
- 首轮`node-policy-full`双JDK各486+11+11通过；之后统一退避唤醒与节点总预算定时器
  竞争时的RETRY_BUDGET原因和节点TIMED_OUT，v2另加两种等待态与null输入不变性断言。

该历史批次只裁定同步路径；后续异步完成与旧新stage并存等新增证据见[异步合同](ASYNC-TASKS.md)。
工具在途限额及累计尝试/事件去重内存边界等继续随P4与资源总账整合，不能提前关闭整阶段。

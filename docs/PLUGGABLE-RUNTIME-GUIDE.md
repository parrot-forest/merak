# Merak 可替换运行时接入指南

本文对应 `2.0.0-SNAPSHOT` 正式 API。当前候选已完成功能、一致性、性能裁定、双后端真实长稳及双JDK独立交付验收，中文文档和全24项总收口以各任务当前证据为准；逐项结果以[任务清单](TASKS.md)及原始报告裁定。本文给出当前源码用法，不把开发候选描述为已发布版本。

## 1. 协调后端与任务执行资源

Merak 的任务图、Agent、权限、审批、预算、取消及持久状态机只有一份。协调后端负责串行处理控制消息；执行配置负责调用任务工厂、任务代码及异步续接。

| 维度 | 选择 | 含义 |
| --- | --- | --- |
| 协调后端 | `AKKA` | 以 Actor 承载控制单元及生命周期 |
| 协调后端 | `EXECUTOR` | 以共享协调池承载有界控制单元，依赖中可完全去掉 Akka/Scala |
| 执行资源 | `PLATFORM` | 有界平台线程池，用于同步任务或异步调用的短发起/续接 |
| 执行资源 | `NATIVE_ASYNC` | 有界发起及续接资源，SDK 等待期间归还执行容量 |
| 执行资源 | `VIRTUAL` | Java21 受限虚拟执行，真实执行栈退出后才归还占用 |

两个维度可组合。选择 Actor 仍可使用平台、原生异步或虚拟执行；一个运行的协调后端在准入时固定，节点可以引用不同执行配置。

`NATIVE_ASYNC` 不会把阻塞方法自动变成异步方法。宿主需要提供返回 `CompletionStage` 的真实异步客户端，或通过独立卸载适配器承载同步 SDK。同步调用也不能占用协调 owner；忽略中断的同步栈会继续计入执行占用。

## 2. 依赖模块

从源码在本地安装：

```sh
mvn -s .mvn/settings.xml -DskipTests install
```

默认编译要求 Java17；Java21 构建会加入虚拟执行模块。完整验证命令见[测试说明](../TESTING.md)。

宿主导入 BOM，并选择核心及需要的后端：

```xml
<dependencyManagement>
    <dependencies>
        <dependency>
            <groupId>io.github.actoragentgraph</groupId>
            <artifactId>merak-bom</artifactId>
            <version>2.0.0-SNAPSHOT</version>
            <type>pom</type>
            <scope>import</scope>
        </dependency>
    </dependencies>
</dependencyManagement>
<dependencies>
    <dependency>
        <groupId>io.github.actoragentgraph</groupId>
        <artifactId>merak-runtime-core</artifactId>
    </dependency>
    <dependency>
        <groupId>io.github.actoragentgraph</groupId>
        <artifactId>merak-runtime-executor</artifactId>
    </dependency>
</dependencies>
```

Actor 宿主使用 `merak-runtime-akka`；同引擎允许两种后端时同时加入两者。Java21 的虚拟执行另加 `merak-dispatch-virtual`。公共外部调用与模型框架适配器位于 `adapters`，依赖共享核心，不能反向依赖特定协调后端。

## 3. 显式配置与提交

配置在构建时冻结。以下配置允许两种后端，并登记一个原生异步资源域：

```java
var defaults = RuntimeConfiguration.defaults();
var configuration = MerakConfigurator.builder()
        .runtime(new RuntimeConfiguration(
                BackendId.AKKA,
                Set.of(BackendId.AKKA, BackendId.EXECUTOR),
                defaults.coordinationThreads(),
                defaults.mailboxCapacity(),
                defaults.controlCellCapacity(),
                defaults.eventsPerTurn()))
        .workerThreads(4)
        .queueCapacity(256)
        .executionProfiles(List.of(
                new ExecutionProfile("io-native", 1, ExecutionMode.NATIVE_ASYNC, 4, 256)))
        .defaultExecutionProfile("platform")
        .build();

try (var engine = MerakEngine.createAndStart(configuration)) {
    var options = RunOptions.builder()
            .backend(BackendSelection.fixed(BackendId.EXECUTOR))
            .executionProfile("io-native")
            .build();
    var handle = engine.submit(job, options);
    var result = handle.await();
}
```

`platform` 是内置域，其并发和队列由 `workerThreads`、`queueCapacity` 配置。`executionProfiles` 只登记额外的具名域；不能重新登记 `platform`。各域在引擎内共享，不为每个运行重新建池。

未指定后端或执行域时使用引擎默认。`BackendSelection.automatic()` 当前只按 `conservative-auto-1` 确定性选择引擎默认后端；尚未推广任何基于性能的自动规则，不依赖瞬时负载、队列拥塞或失败进行切换。

未知后端、缺少 Provider、重复声明、不支持的 SPI/JDK、未登记执行域及配置版本不符均明确失败。Java17 不能选择虚拟执行，也不会静默退回平台线程。

## 4. 节点执行域与动态图能力

节点策略使用唯一四字段构造器：

```java
var nodePolicy = new NodeExecutionPolicy(
        Duration.ofSeconds(10),
        Duration.ofSeconds(2),
        RetryPolicy.none(),
        "io-native");
```

最后一个字段为 `null` 时继承本运行默认。JSON 使用 `executionPolicy.executionProfile` 指定同一宿主目录中的名字。

节点工厂、生命周期钩子和同步/异步业务都经选中执行域派发。异步等待释放发起资源，续跑在原域重新领取容量；不同域的压力代际隔离。取消不会把尚未退出的同步栈从占用统计中抹掉。

动态图可使用新子图、当前未来拓扑修改、新图段和自身重写。模型返回数据计划，宿主通过 `GraphEvolutionPolicy` 允许确切任务、模式、效果、图引用及执行配置；使用额外域还须调用 `allowExecutionProfile("io-native")`。权限及预算在效果前校验，模型不能登记线程池或选择任意实现类。

详细图合同和完整示例见[动态图指南](RUNTIME-GRAPH-EVOLUTION-USAGE.md)。

## 5. 等待、取消及模型适配

任务、策略流水线和起止钩子使用同一 `MerakTaskContext`。异步任务使用不可变 `AsyncTaskContext`；不能把可变上下文传给其它线程并发修改。一次生命周期只执行一次 `preExecute / execute / postExecute`。

外部 SDK 的取消能力必须明确：

- `UNSUPPORTED`：不能请求可靠的外部取消。
- `REQUEST_ONLY`：可以发出合作取消请求，仍等待真实返回结算。
- `CONFIRMABLE`：宿主能够在收到取消后提供实际停止证明。

模型默认 `REQUEST_ONLY`；工具通过 `ToolDescriptor` 明确声明。只有 `CONFIRMABLE` 且本次调用已取消时，`AgentCallContext.acknowledgeCancellation()` 才接受证明。取消 Future 或发出线程中断不等于远端停止，确认也不会凭空退回未知费用。

Spring AI、LangChain4j、AgentScope Java 的模型能力由独立适配模块复用。Merak 管理执行图、工具授权/审批、预算、运行生命周期与恢复；外部框架管理其 SDK、模型连接及供应商协议。异步客户端直接复用其 stage；同步客户端使用有界卸载，避免两层等待线程。

## 6. 持久恢复与跨后端接管

持久图必须发布确切 `GraphReference`，任务声明完整效果、恢复和配置合同。远端操作可能产生效果时，宿主必须提供真实幂等或按操作键查询/围栏能力，不能仅靠一个类型声明保证只执行一次。

运行先 `suspend`，待已提交的暂停与停止合同满足后，目标通过 `resume(runId, RunOptions)` 接管。两种后端都支持作为来源和目标；这属于暂停后的接管，不是运行中热切换。

`ExecutionDescriptor` 保存语义版本、协调后端、默认执行域、有版本执行需求、必要能力和选择理由。目标必须满足来源执行域的版本和模式，保留原默认域及总期限。校验在 claim 和派发前完成；接管增加 ownerEpoch，旧 owner、旧审批身份及迟到回调不能覆盖新 owner 的已提交状态。

外部操作统一使用含显式节点 generation（包括 0）的 `merak.operation.v2` 身份；同一逻辑操作跨尝试及 owner 保持稳定。Agent 会话只接受格式7，图计划只导出格式17。旧 API、无版本任务登记和旧持久格式没有读取或降级分支；旧数据须隔离、保留备份，不能重置成“迁移成功”。

旧库隔离、备份还原与新格式双向后端回退的操作顺序见[迁移说明](../MIGRATION.md)。物理数据库文件可能保留历史分配空间；活动运行/outbox/回执排空不等于文件自动缩小，物理回收由宿主在一致性备份和停止条件满足后显式维护。

当前命名多 Agent 图仍按其已声明的内存合同执行，初始化任务的 `Recovery.NONE` 会使持久准入明确拒绝。不能把单 Agent 的持久恢复证据解释为命名多 Agent 已支持持久恢复。

## 7. 观察与资源

`JobHandle.executionDescriptor()` 返回运行实际选择。`runtimeStatistics()` 同时提供中立资源、各后端实际控制载体/线程及各执行域队列/运行/保留槽位。`resourceStatistics()` 中的逻辑节点和控制单元额度不等于线程数或 Actor 数。

两后端混合使用同一 `RuntimeServices`、全局活动运行、节点/尝试、SDK、等待、演进和控制信用。一个后端故障不能关闭其它后端仍在使用的共享服务。统计是观测快照，不能把两个不同时刻的字段当作跨计数事务。

本轮保留 Actor 默认。是否改默认、推广 AUTO 或宣称吞吐/容量优势，只由完整同功能、同资源样本与正式验收决定。


## 控制流量与容量观测

`runtimeStatistics().backends()` 按真实后端提供线程、物理Actor和逻辑控制单元信息。
`BackendStatistics.controlTraffic()` 是唯一控制流量投影：`reservedMessages`、
`queuedMessages`、`processingMessages` 分别记录未发布预留、队列和处理中消息；
`reservedWakeups`、`queuedWakeups`、`runningWakeups` 记录尚无可处理消息的通知义务、
实际ready队列和已领取时间片。`inFlightControlTurns` 单独记录后端已承接但尚未退出的派发。
不能只看队列长度估算可接受负载；预留和处理中同样占容量。停止通知本身也会预留信用。

消息容量按当前物化邮箱汇总，`messageCapacity` 使用long避免大量邮箱求和溢出。
每个邮箱及调度账本分别在自己的锁内读取，跨邮箱统计是瞬时观察，不承诺事务一致。
业务节点资源使用 `resourceStatistics()`，不能将逻辑控制单元或物理Actor数量当作任务数量。

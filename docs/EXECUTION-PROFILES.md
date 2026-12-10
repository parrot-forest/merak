# 协调后端与节点执行资源

一次运行选择一个协调后端。AKKA 与 EXECUTOR 都使用同一份图、Agent、等待、审批、
取消、预算和持久恢复内核。节点业务在宿主登记的执行资源上执行，不能占用协调 owner。

执行资源与协调后端分别配置。宿主只需要维护一份业务图。

```java
var runtime = new RuntimeConfiguration(
        BackendId.AKKA,
        Set.of(BackendId.AKKA, BackendId.EXECUTOR),
        4, 4096, 4096, 64);

var configuration = MerakConfigurator.builder()
        .runtime(runtime)
        .workerThreads(4)
        .queueCapacity(128)
        .executionProfiles(List.of(
                new ExecutionProfile("async", 1, ExecutionMode.NATIVE_ASYNC, 2, 128),
                new ExecutionProfile("sdk", 1, ExecutionMode.VIRTUAL, 32, 128)))
        .defaultExecutionProfile("platform")
        .build();
```

`platform` 是引擎平台 worker 的正式资源名称，其并发和排队上限只由 `workerThreads`
和 `queueCapacity` 定义。额外的具名资源各有自己的有界派发器，整个引擎的所有运行和
协调后端共享这些派发器。额外资源不能重定义 `platform`，同名登记直接拒绝。

`ExecutionProfile` 的 `version` 标识宿主配置的语义版本。配置对象和目录均不可变。
切换机器时可以调整资源并发上限；恢复仍要求原资源名称、模式及语义版本存在且一致。

## 单次提交和节点覆盖

单次提交使用 `RunOptions` 指定协调后端及默认执行资源。未指定时使用引擎默认值。
节点可以引用目录中的其它资源，覆盖本次运行的默认资源。

```java
var sdkPolicy = new NodeExecutionPolicy(
        Duration.ofSeconds(20),
        Duration.ofSeconds(5),
        RetryPolicy.none(),
        "sdk");

var graph = ActorAgentGraph.builder()
        .policyNode("lookup", List.of(), sdkPolicy, () -> lookupTask)
        .node("compose", List.of("lookup"), () -> composeTask)
        .build();

try (var engine = MerakEngine.createAndStart(configuration)) {
    var handle = engine.submit(
            MerakJob.of("workflow", graph),
            RunOptions.builder()
                    .backend(BackendSelection.fixed(BackendId.EXECUTOR))
                    .executionProfile("async")
                    .build());
}
```

`lookup` 使用 `sdk`；`compose` 继承本次运行的 `async`。节点策略中 `executionProfile`
为 `null` 表示继承。未知配置在工厂及业务效果之前拒绝。固定模板树中的配置也会被检查。
JSON 图使用 `executionPolicy.executionProfile` 引用宿主配置，不能在图中创建资源。

生命周期的工厂、pre、body、post、异步完成续接均经过同一派发合同。重试保持原作业与
排队期限，不因临时满队列重新建立尝试。各资源域的续跑压力分别登记，不能把另一个域
的压力当作当前域的背压。

## 原生异步与受限虚拟执行

`NATIVE_ASYNC` 使用有界平台资源执行准备和续接。真正的外部等待由客户端的
`CompletionStage` 表示，Merak 不创建线程阻塞等待该结果。

`VIRTUAL` 使用可选制品 `io.github.actoragentgraph:merak-dispatch-virtual`。
构建该制品需要 Java 21。其 Provider 入口使用 Java 17 字节码，Java 21 实现只有在明确
选择虚拟资源并通过版本检查后才加载。Java 17 选择虚拟资源会明确失败；不会静默换成
平台线程。普通引擎没有登记虚拟资源时不需要该模块。

创建虚拟线程前先领取总资格，最大资格为 `concurrency + queueCapacity`。等待并发许可的
虚拟线程也占用资格；运行中的同步 SDK 收到取消请求后，资格保持到真实执行包装退出。
`Future.cancel`、中断和逻辑终态均不能代替停止证明。虚拟线程适合阻塞 SDK；CPU 工作仍
应使用受限平台资源。现有异步适配器返回异步结果时，不再增加阻塞等待线程。

## 动态图执行权限

动态图策略必须明确允许计划可引用的执行资源：

```java
var policy = GraphEvolutionPolicy.builder(tasks, "handlers.1")
        .allowTask(taskReference)
        .allowExecutionProfile("sdk")
        .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH))
        .build();
```

这份白名单进入策略摘要及规划器可见能力。仅在引擎登记资源并不等于授权模型使用它；
仅在策略中允许资源也不会创建或登记资源。图、补丁和组合任务均通过同一权限检查。

## 验证边界

执行配置 v5 候选的限定回归在 Java 17/21 及两个测试后端选择下各154项通过；两后端真实
虚拟集成与派发共10项通过。这不代表全部已有用例都已经中立化，也不代替完整六组合、
持久双向恢复、性能和长稳验收。实际 Java 17 JAR 发现探针另绑定 v3 候选；原成功、失败、
源码和制品证据分别留存。当前权威状态以任务清单和进度页为准。

## 确定性自动选择

`RunOptions.backend` 只接收一套类型化选择请求：

```java
RunOptions.builder()
        .backend(BackendSelection.fixed(BackendId.EXECUTOR))
        .build();

RunOptions.builder()
        .backend(BackendSelection.automatic())
        .build();
```

当前没有经过同合同、双批次性能推广的规则。`automatic()` 因此固定使用引擎默认后端，
不读取队列长度、CPU瞬时负载或模型输出，也不会因为执行器拒绝而切换后端。
元数据明确记录 `AUTOMATIC_DEFAULT` 和 `conservative-auto-1`；显式固定请求记录
`fixed-1`。只有未来获得本计划要求的性能证据后，才会发布新的自动规则版本。

`JobHandle.executionDescriptor()` 保留本次运行实际采用的后端、默认执行配置、资源模式与
语义版本、所需控制能力、选择理由和规则版本。描述是不可变纯数据；句柄在引擎关闭后
仍可查询描述，不通过描述保留运行管理器。

持久运行采用外层格式2及 `merak.owner:2`；内部执行描述采用唯一格式2。
`submitDurable(job, options)` 和 `resume(runId, options)` 使用同一提交选项。
恢复默认保留原运行的默认执行资源，目标引擎的默认值不能静默替换它。
目标资源名称、模式或版本不满足原合同，或者格式/规则版本不受支持时，在claim和
业务派发前拒绝；不会升级、补写或重置原存储记录。后端接管仍遵守停止、租约、预算、
不确定效果和外部幂等合同，执行描述不构成外部效果恰好一次的承诺。

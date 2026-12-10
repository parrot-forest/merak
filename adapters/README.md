# 外部调用与模型框架适配

本目录提供MerakEngine的可选模块，核心要求Java17。AKKA/EXECUTOR协调后端与平台/原生异步/受限虚拟执行域独立选择，适配器复用共享内核。
任务只依赖接口，宿主注入具体客户端和执行器。没有第二套图或 Agent 运行时。

## 模块与选择

坐标前缀均为 `io.github.actoragentgraph`，版本为 `2.0.0-SNAPSHOT`。

| artifactId | Java | 用途 | 生产依赖边界 |
|---|---|---|---|
| merak-external-api | 17 | ExternalClient、ExternalCall、BlockingDispatcher 合同 | 纯 JDK |
| merak-external-executor | 17 | 受限平台线程、BlockingClient | external-api |
| merak-external-virtual | 21 | 每调用一个虚拟线程，共用相同准入合同 | external-executor |
| merak-model-api | 17 | 模型网关、映射、模型/工具/普通任务桥接 | 核心、external-api |
| merak-spring-ai | 17 | Spring AI 1.1.8 ChatModel | model-api、Spring AI |
| merak-langchain4j | 17 | LangChain4j 1.1.0 ChatModel | model-api、LangChain4j |
| merak-agentscope | 17 | AgentScope Java 1.0.0 Model | model-api、AgentScope |

`consumer` 是独立 JAR 消费者，不属于模块 reactor；`thread-benchmark` 是 Java 21
实验工具，不是应用依赖。框架模块没有生产级平台执行器依赖，应用自行选择卸载实现。
公共依赖来自 Maven Central，没有私有父工程。SDK、连接池和凭证由应用管理。

## 构建与接入

先构建核心，再构建可选模块。Java 21 自动包含虚拟线程模块；Java 17 跳过该模块。
这些命令是完整回归命令，核心 `verify` 包含原覆盖率门槛，可能需要较长时间。

```sh
mvn -s .mvn/settings.xml clean install
mvn -s .mvn/settings.xml -f adapters/pom.xml clean install
mvn -s .mvn/settings.xml -f adapters/consumer/pom.xml clean verify
```

宿主应导入已测依赖管理，并依据实际默认/宿主解析闭包选择Jackson与SLF4J组合；具体版本和来源见根目录DEPENDENCIES.md。
首次集成测试曾发现框架传递 Jackson 版本与核心不一致导致方法缺失，不能只加框架 JAR。
以下示例只选 Spring 模块和平台实现；其它框架替换相应 artifactId 即可。
当前未发布到远端 Maven 仓库，先在本地安装或发布到自己的制品仓库。

```xml
<dependencyManagement>
  <dependencies>
    <dependency>
      <groupId>io.github.actoragentgraph</groupId>
      <artifactId>merak-adapters</artifactId>
      <version>2.0.0-SNAPSHOT</version>
      <type>pom</type><scope>import</scope>
    </dependency>
  </dependencies>
</dependencyManagement>
<dependencies>
  <dependency>
    <groupId>io.github.actoragentgraph</groupId>
    <artifactId>merak-spring-ai</artifactId>
    <version>2.0.0-SNAPSHOT</version>
  </dependency>
  <dependency>
    <groupId>io.github.actoragentgraph</groupId>
    <artifactId>merak-external-executor</artifactId>
  </dependency>
</dependencies>
```

## 通用外部调用

`ExternalClient<I,O>` 是唯一调用接口。原生异步客户端可以直接实现它，同步 SDK
用 `BlockingClient` 封装。接口不依赖 HTTP、Redis、SQL 或模型框架。

```java
BlockingDispatcher dispatcher = BoundedBlockingDispatcher.platform(8, 64);
ExternalClient<String, String> client = new BlockingClient<>(dispatcher, sdk::lookup);
ExternalCall<String> call = client.execute("key", CallOptions.within(Duration.ofSeconds(3)));
call.result().thenAcceptAsync(this::useResult, applicationExecutor);
```

虚拟线程版本只替换工厂：

```java
BlockingDispatcher dispatcher = VirtualBlockingDispatcher.create(8, 64);
```

两种工厂都最多运行 8 个调用、等待 64 个调用，超限同步抛出
`RejectedExecutionException`。虚拟线程不增加远端连接数、QPS、token 或数据库容量。
共享 dispatcher 代表共享预算；需要服务间隔离时应用创建不同实例。

| 观察点 | 语义 |
|---|---|
| result() | 调用者结果；取消或有限期限可提前失败 |
| completion() | 实际响应；取消后迟到成功仍可用于计量 |
| settled() | 本地方法已退出且实际响应已发布；不证明远端回滚 |
| cancel() | 请求中断；尚在内部等待队列的调用不会进入业务方法 |
| close() | 封闭准入并请求取消；不等待 SDK 返回 |
| termination() | close 后所属执行器和期限线程真正结束 |

忽略中断的方法始终占活动配额，直到方法退出。已派发但尚未进入方法的取消
与派发存在竞争；不能用 cancel 返回值证明远端未开始。方法已退出时释放活动
配额，CompletionStage 的同步回调可能仍占线程，所以回调必须短小，耗时处理
使用显式应用执行器的异步变体。不能在 Actor、业务 worker 或这些回调中等待 termination。
期限线程同样可能执行同步完成回调，用户回调阻塞会拖慢其它期限通知。

SDK 的连接/读取/请求超时必须单独配置。若 SDK 永久忽略中断，Java 无法安全强杀，
termination 会如实保持未完成；不能创建新调用绕过未退出调用的配额。
dispatcher 只关闭自己独占的执行器，宿主 SDK/连接池由宿主关闭。

原生异步实现必须保留 result、实际 completion 和本地 settled 三种语义；不能
仅在 Future.cancel 后立即声称底层已停止。初期没有 Redis/MySQL 成品实现，
未来可通过 Lettuce/R2DBC 等独立模块实现这个接口。

普通任务可用 `ExternalTask` 将该接口接到 Merak 的原 `AsyncTask` 协议：

```java
var task = new ExternalTask<String,String>(client,
    CallOptions.within(Duration.ofSeconds(3)), "lookup",
    context -> context.parameters().require("key", String.class),
    value -> TaskOutcome.result(Values.of("value", value)));
```

## 三个框架的单轮模型接入

应用先用框架自己的配置创建低层模型，设置供应商凭证、连接池、重试和请求超时。
适配器不会创建 Spring Boot 容器，也不会替应用选择供应商。

```java
var protocol = new JsonActionProtocol(1_048_576, (inputTokens, outputTokens) -> {
    return Math.addExact(Math.multiplyExact(inputTokens, inputPriceMicros),
                         Math.multiplyExact(outputTokens, outputPriceMicros));
});
ModelGateway gateway = SpringModelGateway.jsonActions(springChatModel, dispatcher, protocol);
// ModelGateway gateway = LangChainModelGateway.jsonActions(langChainChatModel, dispatcher, protocol);
// ModelGateway gateway = AgentScopeModelGateway.jsonActions(agentScopeModel, dispatcher, protocol);
ModelClient modelClient = new GatewayModelClient(gateway,
    CallOptions.within(Duration.ofSeconds(20)));

var definition = new AgentDefinition(new TaskReference("application.model", "1"),
    modelClient, Values.empty(), "application rules", tools,
    allowedTools, permissions, ConfigurationSchema.anyObject(), AgentLimits.defaults(),
    ToolAuthorizationPolicy.declaredScopes(), Optional.empty());
var handle = engine.submit(AgentJobs.job("query", definition, AgentInput.goal("question")));
```

上例 `inputPriceMicros`/`outputPriceMicros` 是应用定义的每 token 估算价格，不是框架
提供的实际账单。真实价格可能包含缓存、批次、阶梯或推理 token，须用自定义映射
和计价处理；不要把未知价格默认为零。主接口保留原 Merak 类型和完整预算。

Merak 负责每轮模型调用、上下文、工具执行、逐参数审批、能力权限、累计计量、
图生成计划的校验与原子提交、取消及持久恢复。框架负责模型通信和供应商协议。
不安装 ChatClient advisors、AiServices 或 ReActAgent，也不运行框架工具循环。
Spring 请求显式关闭内部工具执行；AgentScope 显式单次尝试。
仍须由宿主关闭模型实例/SDK 的内部重试、默认工具和自动执行扩展。

默认协议发送动作/输出 schema、工具 schema、消息来源、图能力和剩余预算。
模型返回 Merak 原有 `finish`、`callTools`、`evolveGraph` 等 JSON 动作。
工具输出和运行反馈作为有来源的数据再次交给模型，全部执行留在同一 Agent 中。
工具网络调用可通过 `GatewayToolClient` 复用 ExternalClient，原审批与权限不变。

默认映射不接收原生 tool call 或多模态，也不静默丢弃未知内容。要复用框架原生
结构化输出、供应商字段或 tool call，用类型化 `ModelMapping<Q,R>` 映射成原
ModelResponse；映射器不能自行执行工具。`encode(request, options)` 可把原
operationKey 放到供应商支持的请求字段/请求头，不能放进提示词当作幂等保证。

## 超时、流及恢复

GatewayModelClient 返回实际 completion，以便原 Agent 结算取消后的迟到用量。
所以 CallOptions 的本地结果期限不是 Agent 即时终态保证；配置 AgentLimits 的
modelTimeout/deadline 和 SDK 的网络期限。超时后的实际响应不会恢复已终止的 Agent。
未知外部效果保持未知；桥接不实现供应商效果查询或自动安全重放。

AgentScope 首期在有界外部执行面订阅流并等待完整响应，限制 1024 个事件、
1MiB 累计文本。默认 DELTAS；供应商返回累计全文时显式使用 SNAPSHOTS。
usage 读取最后非空累计值，不能逐事件相加。取消会请求中断并取消 Reactor 订阅，
本地退出不等于供应商撤销计费。其它框架首期使用同步低层调用。
首期没有面向应用的逐 token 流接口。

缺用量、负数/非整数用量、非法动作、多结果和超限响应会失败，不自动重试。
没有供应商按键查询与未开始围栏，适配器不提供 ReconcilingModelClient；持久入口
会保留原预检限制，不能仅因图可恢复就认为未知模型/工具写可以重放。

## 验证与复现

完整合同见 [设计](../docs/EXTERNAL-ADAPTERS-DESIGN.md) 和
[执行计划](../docs/EXTERNAL-ADAPTERS-EXECUTION-PLAN.md)。
本轮结果与制品索引见 [适配验收](../docs/EXTERNAL-ADAPTERS-VERIFICATION.md)。

```sh
python3 tools/verify_adapters.py --phase regression --output target/new-adapter-regression \
  --repository "$HOME/.m2/repository" --jdk17 "$JDK17_HOME" --jdk21 "$JDK21_HOME"
python3 tools/verify_adapters.py --phase threads --output target/new-thread-comparison \
  --repository "$HOME/.m2/repository" --jdk17 "$JDK17_HOME" --jdk21 "$JDK21_HOME"
```

输出目录必须不存在。两个阶段串行运行，线程阶段不要并行构建或运行其它压力测试。
对照保留 Actor 原调度器、4 个 worker、相同 8/64 外部并发及相同堆；平台/虚拟
均使用本目录真实实现。包括真实本机 HTTP、原生异步控制、计算控制、JDK21
钉住反例和关闭检查。轻任务延迟是端到端延迟，不能称为纯 Actor 邮箱延迟。
报告不宣称线上容量、Redis/MySQL 方言、付费模型服务或内存优势已获验证。

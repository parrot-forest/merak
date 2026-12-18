<p align="center">
  <img src="assets/logo.jpg" alt="Merak Logo" width="220" />
</p>

<h1 align="center">Merak</h1>

<p align="center">
  <strong>Java 进程内与集群化的确定性任务图、持久工作流与 AI Agent 运行时</strong>
</p>

<p align="center">
  <a href="https://central.sonatype.com/artifact/io.github.parrot-forest/merak-bom"><img src="https://img.shields.io/maven-central/v/io.github.parrot-forest/merak-bom?label=Maven%20Central&color=blue" alt="Maven Central" /></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-Apache--2.0-green.svg" alt="License: Apache-2.0" /></a>
  <img src="https://img.shields.io/badge/Java-17%20%7C%2021-orange.svg" alt="Java 17 | 21" />
  <a href="CHANGELOG.md"><img src="https://img.shields.io/badge/Version-2.0.0-informational.svg" alt="Version 2.0.0" /></a>
</p>

<p align="center">
  <a href="README.md">English</a> | <strong>简体中文</strong>
</p>

---

## 简介

**Merak** 是一个面向生产系统的 Java 任务图（DAG / 控制流图）与 AI Agent 执行引擎。其核心设计原则是**单一运行时契约**：所有能力——代码构图、JSON / Scheme 声明式构图、运行时动态图演进、JDBC 持久崩溃恢复、AI Agent 控制回路、动态多 Agent 团队以及可插拔集群调度——全部收敛于统一入口 `merak.MerakEngine`，共享同一套参数快照、预算账本、人工审批、超时、取消与资源隔离机制。

### 核心特性

- **统一任务图运行时**：支持多根、多终点、条件分支、三种 Join 语义（`ALL_SUCCESS` / `ALL_TERMINAL` / `ANY_SUCCESS`）、显式有界扇出（`fanOutNode`）与循环（`loopNode`）、异步任务（`AsyncTask`）及外部事件等待（`WaitRequest`）。
- **可插拔协调后端与执行面**：在共享核心 `merak-runtime-core` 之上可自由切换 `Akka`（`merak-runtime-akka`）或 `Executor`（`merak-runtime-executor`）协调后端，并支持平台线程、原生异步与 JDK 21 受限虚拟线程执行配置。
- **运行时动态图演进（Runtime Graph Evolution）**：运行中的节点或 Agent 可返回 `GraphDocument` / `GraphPatch`，在同一个 `runId`、预算与取消域内原子地展开子图、重写未来节点或追加图段，具备排队撤回、停止确认与操作级审批防线。
- **确定性 JDBC 持久执行与崩溃恢复**：`JdbcRunStore`（schema v2）提供事务快照、Revision CAS、Owner Epoch 围栏、`suspend` / `resume` 跨进程接管、事件去重、任务事务状态与终态对账，未知写副作用绝不盲目重放。
- **可控的 AI Agent 运行时与动态多 Agent 团队**：
  - 将 Agent 编译为确定性图控制回路，凭证保留在宿主闭包中，工具调用实施版本化注册、参数哈希审批绑定与前置 Token/费用预留。
  - 提供 `merak-adapter-agent-kit`（工作区工具、容器沙箱、无损可分支 JSONL 会话树、上下文压缩、`SKILL.md` 技能目录、图内 Hooks 与工作流蓝图）、`merak-adapter-mcp`（标准 MCP 协议与 Schema 冻结）以及 Spring AI / LangChain4j / AgentScope 单轮模型适配。
  - 支持命名会话持久化（`AgentJobs.durableGraph` / `resumableGraph`）、`DynamicTeamCoordinator` 动态扩编、原子预算切片（`BudgetSlice`）与持久 `PeerMailbox`。
- **可插拔远程与集群执行**：中立集群 SPI（`merak-cluster-api`）支持声明式 `ExecutionPlacement` 远程节点路由与 JDBC 租约围栏，提供 Parrot 原生控制面（`merak-cluster-parrot`）与 Akka Typed Cluster Sharding（`merak-cluster-akka`）两种集群后端。
- **Scheme 双向集成与 Parrot 多语言联邦**：JSON 与 R6RS Scheme 共享底层 `GraphDocumentCompiler` 编译底座；支持 L0 `.sexp` / L1 `.ss` 配置与纯 Scheme 宿主库 `(merak)`，并可通过 `merak-adapter-parrot` 接入 Rust / Python / Erlang 多语言网络（JSON + `+datum` 双协议）。

---

## 模块矩阵

| 分层 | Maven 坐标 (`io.github.parrot-forest:*`) | 说明 |
|---|---|---|
| **BOM** | `merak-bom` | 统一管理 Merak 全部模块版本 |
| **核心与协调后端** | `merak-runtime-core`、`merak-runtime-akka`、`merak-runtime-executor`、`merak-dispatch-virtual` (JDK 21+) | 共享任务图核心、Akka/Executor 协调后端与虚拟线程派发 |
| **集群与远程执行** | `merak-cluster-api`、`merak-cluster-parrot`、`merak-cluster-akka` | 集群 SPI、JDBC 租约围栏、Parrot/HTTP Worker 池与 Akka Cluster Sharding |
| **Agent 套件与 MCP** | `merak-adapter-agent-kit`、`merak-adapter-mcp` | Workspace 工具、Docker 沙箱、会话树、技能、Hooks、蓝图与 MCP 传输 |
| **模型与外部调用适配** | `merak-external-api`、`merak-external-executor`、`merak-external-virtual` (JDK 21+)、`merak-model-api`、`merak-spring-ai`、`merak-langchain4j`、`merak-agentscope` | 受限异步卸载与三大 Java AI 框架单轮适配 |
| **Scheme & Parrot 适配** | `merak-adapter-scheme`、`merak-adapter-parrot` | R6RS Scheme 双向集成、Scheme 图解析与 Parrot Wire 1.0 多语言联邦 |

---

## 快速开始

### 环境要求

- **JDK 17+**（推荐 **JDK 21** 以启用受限虚拟线程派发模块）
- **Maven 3.8+**（全部依赖来自 Maven Central，日志后端由宿主应用提供）

### 引入 Maven 依赖

推荐使用 `merak-bom` 统一管理版本：

```xml
<dependencyManagement>
  <dependencies>
    <dependency>
      <groupId>io.github.parrot-forest</groupId>
      <artifactId>merak-bom</artifactId>
      <version>2.0.0</version>
      <type>pom</type>
      <scope>import</scope>
    </dependency>
  </dependencies>
</dependencyManagement>

<dependencies>
  <dependency>
    <groupId>io.github.parrot-forest</groupId>
    <artifactId>merak-runtime-core</artifactId>
  </dependency>
  <dependency>
    <groupId>io.github.parrot-forest</groupId>
    <artifactId>merak-runtime-akka</artifactId>
  </dependency>
</dependencies>
```

> 若无需 Akka 依赖，可将 `merak-runtime-akka` 替换为纯 JDK 协调后端 `merak-runtime-executor`。

### 1. 构建并运行第一个任务图

```java
import merak.MerakEngine;
import merak.api.MerakJob;
import merak.api.Values;
import merak.graph.ActorAgentGraph;
import java.util.List;

var graph = ActorAgentGraph.builder()
    .node("left", List.of(), () -> ctx -> ctx.setOutput("value", 12))
    .node("right", List.of(), () -> ctx -> ctx.setOutput("value", 30))
    .node("sum", List.of("left", "right"), () -> ctx -> {
        int answer = ctx.input("left").require("value", Integer.class)
                   + ctx.input("right").require("value", Integer.class);
        ctx.setResult("answer", answer);
    })
    .build();

try (var engine = MerakEngine.createAndStart()) {
    var job = MerakJob.of("sum_job", graph)
        .withParameters(Values.of("requestId", "r1"));
    var result = engine.submit(job).await();
    if (result.isFailed()) throw new IllegalStateException("任务失败", result.cause());
    System.out.println(result.result().require("answer", Integer.class)); // 42
}
```

### 2. 混入策略子类（`MerakStrategyTask`）

已有策略任务子类实现统一 `Task` 接口，可直接与 lambda 节点在同一张图中协作：

```java
class DoubleValue extends merak.api.MerakStrategyTask {
    public boolean preExecute(merak.api.MerakTaskContext ctx) { return true; }
    public void postExecute(merak.api.MerakTaskContext ctx) { }
    public void execute(merak.api.MerakTaskContext ctx) {
        ctx.setOutput("value", ctx.input("source").require("value", Integer.class) * 2);
    }
}

var graph = ActorAgentGraph.builder()
    .node("source", List.of(), () -> ctx -> ctx.setOutput("value", 21))
    .node("double", List.of("source"), DoubleValue::new)
    .build();
```

### 3. 版本化任务注册与声明式构图（JSON / Scheme）

通过 `TaskRegistry` 注册确切版本的任务工厂，即可用 JSON 或 R6RS Scheme 声明式构图（两者共享底层 `GraphDocumentCompiler`）：

```java
var registry = new merak.graph.TaskRegistry()
    .registerVersion(
        merak.graph.TaskDescriptor.inMemory("constant", "1"),
        configuration -> context -> context.setOutput(
            "value", configuration.require("value", Integer.class)))
    .registerVersion(
        merak.graph.TaskDescriptor.inMemory("double", "1"),
        configuration -> context -> context.setOutput(
            "value", context.input("source").require("value", Integer.class) * 2));
var graph = new merak.graph.JsonGraphParser(registry).parse(json);
var job = MerakJob.of("json_job", graph);
```

对应 JSON 图定义（`schemaVersion: 1`）：

```json
{"schemaVersion":1,"nodes":[
  {"id":"source","tasks":[{"type":"constant","version":"1","config":{"value":21}}]},
  {"id":"double","dependsOn":["source"],"tasks":[{"type":"double","version":"1"}]}
]}
```

引入 `merak-adapter-scheme` 后，也可使用完全同构的 Scheme `.sexp` / `.ss` 定义同一张图（详见 [examples/scheme-config/](examples/scheme-config/README.md)）：

```scheme
((schemaVersion . 1)
 (nodes . #(((id . "source")
             (tasks . #(((type . "constant") (version . "1") (config . ((value . 21)))))))
            ((id . "double")
             (dependsOn . #("source"))
             (tasks . #(((type . "double") (version . "1"))))))))
```

### 4. 异步提交、超时与取消

```java
var handle = engine.submit(job.withTimeout(java.time.Duration.ofSeconds(2)));
handle.completion().thenAccept(result -> System.out.println(result.status()));
handle.cancel();
```

### 5. 为 AI Agent 开启受控动态图演进与人工审批

```java
var authorization = new AgentGraphAuthorizationPolicy(
    new TaskReference("host.graph.authorization", "1"),
    Set.of("plan.execute"), true,
    request -> request.grantedScopes().contains("plan.execute"));
var enabled = definition.withGraphPolicy(
    AgentGraphPolicy.of(policy).withAuthorization(authorization));
```

### 6. 配置引擎并发与资源边界

```java
var config = merak.MerakConfigurator.builder().workerThreads(8).queueCapacity(4096).maxActiveJobs(1024).build();
try (var engine = MerakEngine.createAndStart(config)) {
    // 8 个工作线程，最多 4096 个排队节点，最多 1024 个活动 Job
}
```

---

## 核心 API 速览

| 核心类型 | 职责 |
|---|---|
| `merak.MerakEngine` | 引擎生命周期、任务提交（内存 / 持久）、查询、取消与资源统计 |
| `merak.MerakConfigurator` | 协调后端、工作池、队列容量、编译池、准入配额与持久化配置 |
| `merak.api.MerakJob` / `MerakJobResult` | 作业定义（图、参数、超时）与不可变终态结果（`SUCCEEDED`/`FAILED`/`TIMED_OUT`/`CANCELLED`） |
| `merak.api.Task` / `AsyncTask` | 同步与非阻塞异步任务接口（生命周期：`preExecute → execute → postExecute`） |
| `merak.api.MerakTaskContext` | 参数、前驱输出、命名绑定、协作取消、事务状态与事件等待上下文 |
| `merak.graph.ActorAgentGraph` | 不可变任务图定义与流式 Builder |
| `merak.graph.TaskRegistry` / `GraphRegistry` | 版本化任务注册表与图版本发布 / Alias 切换 |
| `merak.agent.AgentJobs` | 编译确定性 AI Agent 控制图与持久化命名多 Agent 会话 |

---

## 文档与实战示例

### 架构与使用指南

- **运行时与核心契约**：[可插拔运行时指南](docs/PLUGGABLE-RUNTIME-GUIDE.md) · [分支与汇合](docs/BRANCHES-AND-JOINS.md) · [异步任务](docs/ASYNC-TASKS.md) · [任务注册表](docs/TASK-REGISTRY.md) · [可观测性](docs/OBSERVABILITY.md)
- **动态图与持久化**：[运行时动态图指南](docs/RUNTIME-GRAPH-EVOLUTION-USAGE.md) · [JDBC 持久运行与恢复](docs/DURABLE-RUNTIME.md) · [强杀恢复矩阵](docs/DURABLE-CRASH-TESTS.md)
- **AI Agent、多 Agent 团队与集群**：[Agent 运行时设计](docs/AGENT-RUNTIME-DESIGN.md) · [全能 Agent、动态团队与集群架构](docs/AGENT-TEAM-AND-CLUSTER-DESIGN.md) · [Agent 与集群实战教程](docs/agent-cluster-guide/README.md) · [外部模型适配](adapters/README.md)
- **Scheme 与 Parrot 生态**：[Scheme 双向集成](docs/SCHEME-INTEGRATION-DESIGN.md) · [Scheme 数据与配置层](docs/SCHEME-DATA-AND-CONFIG-DESIGN.md) · [Parrot 多语言联邦](docs/PARROT-POLYGLOT-INTEGRATION-DESIGN.md) · [全生态双向互调实战指南](docs/ECOSYSTEM-INTEROP-GUIDE.md)
- **升级与测试**：[迁移指南](MIGRATION.md) · [测试报告](TESTING.md) · [依赖说明](DEPENDENCIES.md)

### 完整可运行示例

- [`examples/consumer/`](examples/consumer/src/main/java/example/Main.java)：涵盖基础 DAG、策略任务、JSON/发布、异步、动态图、事件等待、Agent 与持久恢复的独立消费者集合
- [`examples/agent-cluster/`](examples/agent-cluster/README.md)：Agent Kit、MCP、动态团队、Parrot/Akka 集群与双向互调 6 合 1 演示工程
- [`examples/novelist/`](examples/novelist/README.md)：真实模型驱动的多角色（策划/人物/作者/审校）共著小说工作台
- [`examples/scheme-config/`](examples/scheme-config/README.md)：Scheme L0 `.sexp` / L1 `.ss` 可计算图配置示例
- [`examples/parrot-polyglot/`](examples/parrot-polyglot/README.md)：JVM / Rust / Python / Erlang 多语言联邦示例

---

## 构建与验证

```sh
mvn clean verify
```

> 本 README 中的 6 个 Java 示例均由 `DocumentationExamplesTest` 在构建期自动提取、动态编译并实际运行验证，确保文档与代码零漂移。

---

## Parrot Forest 生态

| 项目 | 定位 |
|---|---|
| **[parrot](https://github.com/parrot-forest/parrot)** | 多引擎 Rust Actor 框架与 Wire 1.0 多语言联邦运行时 |
| **[merak](https://github.com/parrot-forest/merak)** | 进程内与集群化的 Java 任务图、持久工作流与 AI Agent 运行时 *（本仓库）* |
| **[merak-fsm](https://github.com/parrot-forest/merak-fsm)** | 确定性 Java 17 有限状态机库（含 Spring / Scheme / Parrot 适配） |
| **[parrot-scheme-jvm](https://github.com/parrot-forest/parrot-scheme-jvm)** | 面向 JVM 的 R6RS Scheme 解释器、分层字节码沙箱与百万级 Actor 运行时 |
| **[parrot-scheme-rust](https://github.com/parrot-forest/parrot-scheme-rust)** | 面向嵌入式的 `no_std + alloc` Rust R6RS Scheme 字节码虚拟机 |

---

## 参与贡献

欢迎通过面向 `main` 分支的 Pull Request 参与贡献。较大的改动请先提交 Issue 讨论设计方案。
每个提交都必须带有可核验的作者身份（`git config user.name` / `user.email`），并在推送前确保
本地 `./tools/verify.sh` 通过。

---

## 更新日志与许可证

- **更新日志**：版本演进与历史验收记录见 [CHANGELOG.md](CHANGELOG.md)。
- **许可证**：基于 [Apache License 2.0](LICENSE) 开源。

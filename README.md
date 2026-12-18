<p align="center">
  <img src="assets/logo.jpg" alt="Merak Logo" width="220" />
</p>

<h1 align="center">Merak</h1>

<p align="center">
  <strong>Deterministic In-Process & Clustered Java Task-Graph, Durable Workflow & AI Agent Runtime</strong>
</p>

<p align="center">
  <a href="https://central.sonatype.com/artifact/io.github.parrot-forest/merak-bom"><img src="https://img.shields.io/maven-central/v/io.github.parrot-forest/merak-bom?label=Maven%20Central&color=blue" alt="Maven Central" /></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-Apache--2.0-green.svg" alt="License: Apache-2.0" /></a>
  <img src="https://img.shields.io/badge/Java-17%20%7C%2021-orange.svg" alt="Java 17 | 21" />
  <a href="CHANGELOG.md"><img src="https://img.shields.io/badge/Version-2.0.0-informational.svg" alt="Version 2.0.0" /></a>
</p>

<p align="center">
  <strong>English</strong> | <a href="README_CN.md">简体中文</a>
</p>

---

## Overview

**Merak** is a production-grade Java task-graph (DAG / control-flow) and AI Agent execution runtime built around a **single runtime contract**. Every capability—programmatic graphs, declarative JSON / R6RS Scheme graphs, runtime topology evolution, JDBC durable crash recovery, AI Agent control loops, dynamic multi-agent teams, and pluggable cluster dispatch—converges on one unified entry point (`merak.MerakEngine`) sharing the same parameter snapshots, budget ledgers, human-in-the-loop approvals, deadlines, cancellation, and resource isolation.

### Key Features

- **Unified Task-Graph Runtime**: Multi-root, multi-sink DAGs with conditional branching, three join semantics (`ALL_SUCCESS` / `ALL_TERMINAL` / `ANY_SUCCESS`), bounded dynamic `fanOutNode` and `loopNode` subgraphs, non-blocking `AsyncTask`, and external `WaitRequest` event gates.
- **Pluggable Coordination & Execution Profiles**: Switch freely between **Akka** (`merak-runtime-akka`) and pure-JDK **Executor** (`merak-runtime-executor`) coordination backends on top of `merak-runtime-core`, with platform-thread, native-async, and JDK 21 bounded virtual-thread execution profiles.
- **Runtime Graph Evolution**: Running nodes or AI Agents can return `GraphDocument` or `GraphPatch` to expand subgraphs, rewrite future nodes, or append stages within the same `runId`, budget, and cancellation domain—with atomic queue withdrawal, stop-proof fencing, authorization hooks, and per-operation approvals.
- **Deterministic JDBC Durability & Crash Recovery**: `JdbcRunStore` (schema v2) provides transactional checkpoints, revision CAS, owner-epoch fencing, cross-process `suspend` / `resume`, event deduplication, transactional task state, and terminal reconciliation. Unknown external write effects are never blindly replayed.
- **Governed AI Agent Runtime & Dynamic Multi-Agent Teams**:
  - Compiles Agents into deterministic control graphs where credentials stay in host closures, tools are pinned to exact versions, approvals bind parameter hashes and expiry, and token/cost/concurrency budgets are reserved before invocation.
  - Optional `merak-adapter-agent-kit` (versioned Workspace tools, Docker sandbox, lossless branching JSONL `SessionTreeStore`, `ContextCompactor`, `SKILL.md` registry, in-graph hooks, workflow blueprints), `merak-adapter-mcp` (standard MCP protocol + schema pinning), and single-turn model adapters for Spring AI, LangChain4j, and AgentScope.
  - Durable named multi-agent sessions (`AgentJobs.durableGraph` / `resumableGraph`), `DynamicTeamCoordinator` dynamic role spawning, atomic `BudgetSlice` partitioning, and durable `PeerMailbox`.
- **Pluggable Remote & Cluster Execution**: Neutral cluster SPI (`merak-cluster-api`) with declarative `ExecutionPlacement` remote routing and JDBC lease fencing, backed by Parrot control-plane workers (`merak-cluster-parrot`) or Akka Typed Cluster Sharding (`merak-cluster-akka`).
- **Scheme Bidirectional Integration & Parrot Polyglot Federation**: JSON and R6RS Scheme share the unified `GraphDocumentCompiler` core; supports L0 `.sexp` / L1 `.ss` declarative graphs, the pure-Scheme `(merak)` host library, and multi-language Parrot Wire 1.0 federation (`merak-adapter-parrot`) across Rust, JVM, Python, and Erlang (JSON + `+datum`).

---

## Module Matrix

| Layer | Maven Coordinates (`io.github.parrot-forest:*`) | Description |
|---|---|---|
| **BOM** | `merak-bom` | Centralized version management for all Merak modules |
| **Core & Backends** | `merak-runtime-core`, `merak-runtime-akka`, `merak-runtime-executor`, `merak-dispatch-virtual` (JDK 21+) | Shared graph engine, Akka / Executor coordination backends, and bounded virtual-thread dispatch |
| **Cluster & Remote** | `merak-cluster-api`, `merak-cluster-parrot`, `merak-cluster-akka` | Neutral cluster SPI, JDBC fencing leases, Parrot/HTTP worker pools, and Akka Cluster Sharding |
| **Agent Kit & MCP** | `merak-adapter-agent-kit`, `merak-adapter-mcp` | Workspace tools, Docker sandbox, branching session trees, skills, hooks, blueprints, and MCP transport |
| **Model & External Adapters** | `merak-external-api`, `merak-external-executor`, `merak-external-virtual` (JDK 21+), `merak-model-api`, `merak-spring-ai`, `merak-langchain4j`, `merak-agentscope` | Bounded external offloading and single-turn adapters for major Java AI frameworks |
| **Scheme & Parrot** | `merak-adapter-scheme`, `merak-adapter-parrot` | Bidirectional R6RS Scheme integration, Scheme graph parser, and Parrot Wire 1.0 polyglot bridge |

---

## Quick Start

### Requirements

- **JDK 17+** (**JDK 21** recommended to enable bounded virtual-thread dispatch)
- **Maven 3.8+** (all dependencies are published on Maven Central; logging backend is supplied by the host application)

### Maven Dependencies

Import `merak-bom` to align all module versions:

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

> Prefer a zero-Akka setup? Replace `merak-runtime-akka` with the pure-JDK coordination backend `merak-runtime-executor`.

### 1. Build and Run Your First Task Graph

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
    if (result.isFailed()) throw new IllegalStateException("Job failed", result.cause());
    System.out.println(result.result().require("answer", Integer.class)); // 42
}
```

### 2. Mix Strategy Subclasses (`MerakStrategyTask`) Directly

Existing `MerakStrategyTask` subclasses implement the unified `Task` interface and compose seamlessly with lambda nodes in the same graph:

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

### 3. Versioned Task Registry & Declarative Graphs (JSON / Scheme)

Register explicitly versioned task factories in `TaskRegistry` and compile graphs declaratively from JSON or R6RS Scheme (both share the underlying `GraphDocumentCompiler`):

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

JSON graph document (`schemaVersion: 1`):

```json
{"schemaVersion":1,"nodes":[
  {"id":"source","tasks":[{"type":"constant","version":"1","config":{"value":21}}]},
  {"id":"double","dependsOn":["source"],"tasks":[{"type":"double","version":"1"}]}
]}
```

With `merak-adapter-scheme`, the exact same graph can be authored as an isomorphic R6RS Scheme `.sexp` / `.ss` document (see [examples/scheme-config/](examples/scheme-config/README.md)):

```scheme
((schemaVersion . 1)
 (nodes . #(((id . "source")
             (tasks . #(((type . "constant") (version . "1") (config . ((value . 21)))))))
            ((id . "double")
             (dependsOn . #("source"))
             (tasks . #(((type . "double") (version . "1"))))))))
```

### 4. Async Submission, Deadlines & Cancellation

```java
var handle = engine.submit(job.withTimeout(java.time.Duration.ofSeconds(2)));
handle.completion().thenAccept(result -> System.out.println(result.status()));
handle.cancel();
```

### 5. Governed Agent Graph Evolution with Human Approval

```java
var authorization = new AgentGraphAuthorizationPolicy(
    new TaskReference("host.graph.authorization", "1"),
    Set.of("plan.execute"), true,
    request -> request.grantedScopes().contains("plan.execute"));
var enabled = definition.withGraphPolicy(
    AgentGraphPolicy.of(policy).withAuthorization(authorization));
```

### 6. Configuring Concurrency & Resource Bounds

```java
var config = merak.MerakConfigurator.builder().workerThreads(8).queueCapacity(4096).maxActiveJobs(1024).build();
try (var engine = MerakEngine.createAndStart(config)) {
    // 8 worker threads, up to 4096 queued nodes, up to 1024 active jobs
}
```

---

## Core API Overview

| Type | Responsibility |
|---|---|
| `merak.MerakEngine` | Engine lifecycle, in-memory/durable job submission, queries, cancellation, and resource metrics |
| `merak.MerakConfigurator` | Coordination backend, worker/compiler pools, queue bounds, admission quotas, and durability setup |
| `merak.api.MerakJob` / `MerakJobResult` | Job payload (graph, parameters, deadline) and immutable terminal result (`SUCCEEDED`/`FAILED`/`TIMED_OUT`/`CANCELLED`) |
| `merak.api.Task` / `AsyncTask` | Synchronous and non-blocking async task contracts (`preExecute → execute → postExecute`) |
| `merak.api.MerakTaskContext` | Parameters, predecessor outputs, bound inputs, cooperative cancellation, transactional state, and event waits |
| `merak.graph.ActorAgentGraph` | Immutable task graph definition and fluent builder |
| `merak.graph.TaskRegistry` / `GraphRegistry` | Versioned task registry and validated graph publication / alias routing |
| `merak.agent.AgentJobs` | Compiles deterministic AI Agent control graphs and durable named multi-agent sessions |

---

## Documentation & Examples

### Architecture & Guides

- **Runtime & Contracts**: [Pluggable Runtime Guide](docs/PLUGGABLE-RUNTIME-GUIDE.md) · [Branches & Joins](docs/BRANCHES-AND-JOINS.md) · [Async Tasks](docs/ASYNC-TASKS.md) · [Task Registry](docs/TASK-REGISTRY.md) · [Observability](docs/OBSERVABILITY.md)
- **Dynamic Evolution & Durability**: [Runtime Graph Evolution Usage](docs/RUNTIME-GRAPH-EVOLUTION-USAGE.md) · [Durable JDBC Runtime](docs/DURABLE-RUNTIME.md) · [Crash Recovery Matrix](docs/DURABLE-CRASH-TESTS.md)
- **AI Agents, Multi-Agent Teams & Clustering**: [Agent Runtime Design](docs/AGENT-RUNTIME-DESIGN.md) · [Agent, Dynamic Team & Cluster Architecture](docs/AGENT-TEAM-AND-CLUSTER-DESIGN.md) · [Agent & Cluster Practical Guide](docs/agent-cluster-guide/README.md) · [External Model Adapters](adapters/README.md)
- **Scheme & Parrot Ecosystem**: [Scheme Bidirectional Integration](docs/SCHEME-INTEGRATION-DESIGN.md) · [Scheme Data & Config Layer](docs/SCHEME-DATA-AND-CONFIG-DESIGN.md) · [Parrot Polyglot Federation](docs/PARROT-POLYGLOT-INTEGRATION-DESIGN.md) · [Full Ecosystem Interop Guide](docs/ECOSYSTEM-INTEROP-GUIDE.md)
- **Migration & Verification**: [Migration Guide](MIGRATION.md) · [Testing Report](TESTING.md) · [Dependencies](DEPENDENCIES.md)

### Runnable Examples

- [`examples/consumer/`](examples/consumer/src/main/java/example/Main.java): Standalone consumer suite covering DAGs, strategy tasks, JSON/publication, async windows, dynamic evolution, event waits, Agents, and durable recovery
- [`examples/agent-cluster/`](examples/agent-cluster/README.md): 6-in-1 runnable showcase covering Agent Kit, MCP, dynamic teams, Parrot/Akka clustering, and bidirectional Scheme/Java interop
- [`examples/novelist/`](examples/novelist/README.md): Multi-agent collaborative novel workbench (planner, character designer, author, reviewer)
- [`examples/scheme-config/`](examples/scheme-config/README.md): Declarative L0 `.sexp` & L1 `.ss` computable graph configuration examples
- [`examples/parrot-polyglot/`](examples/parrot-polyglot/README.md): Cross-language JVM / Rust / Python / Erlang federation examples

---

## Building & Testing

```sh
mvn clean verify
```

> All 6 Java examples and the JSON graph in this README are automatically extracted, dynamically compiled, and executed by `DocumentationExamplesTest` during every build to guarantee zero documentation drift.

---

## Parrot Forest Ecosystem

| Project | Description |
|---|---|
| **[parrot](https://github.com/parrot-forest/parrot)** | Multi-engine Rust Actor framework & Wire 1.0 polyglot runtime |
| **[merak](https://github.com/parrot-forest/merak)** | In-process & clustered Java task-graph, durable workflow & Agent runtime *(this repo)* |
| **[merak-fsm](https://github.com/parrot-forest/merak-fsm)** | Deterministic Java 17 finite state machine library with Spring, Scheme & Parrot adapters |
| **[parrot-scheme-jvm](https://github.com/parrot-forest/parrot-scheme-jvm)** | R6RS Scheme VM for the JVM with tiered bytecode security & 1M+ Actor runtime |
| **[parrot-scheme-rust](https://github.com/parrot-forest/parrot-scheme-rust)** | Embeddable `no_std + alloc` Rust R6RS Scheme bytecode VM with slice scheduling |

---

## Contributing

Contributions are welcome through pull requests against `main`. Please open an issue first for
larger changes so the design can be discussed. Every commit must carry a verifiable author identity
(`git config user.name` / `user.email`), and `./tools/verify.sh` must pass locally before you push.

---

## Changelog & License

- **Changelog**: See [CHANGELOG.md](CHANGELOG.md) for release notes and migration highlights.
- **License**: Licensed under the [Apache License 2.0](LICENSE).

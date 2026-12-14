# 第 5 章：远程与集群部署（Parrot / Akka Cluster / 混合架构）

> **适用模块**：`merak-cluster-api`（中立 SPI）、`merak-cluster-parrot`（Parrot + JDBC Lease 模式）、`merak-cluster-akka`（Akka Typed Cluster Sharding + Receptionist 模式）  
> **前置阅读**：[第 1 章：持久化命名会话与 RESUME](01-durable-named-sessions-and-resume.md)

---

## 5.1 核心架构原则：两面分离 + 单 Owner 事务不变

把任务图扩展到多台机器时，业界最常见的误区是试图把同一张 DAG 的控制状态拆散到多台机器上做分布式事务——结果往往是网络分区下出现脑裂、审批被双执行、预算账本被并发写穿。

Merak 集群采用与 Temporal / Restate / Akka Sharding 一脉相承的 **控制面与执行面分离（Control Plane / Execution Plane Separation）** 架构：

1. **控制面（Control Plane）—— 单 Owner + JDBC 代际 Fencing**：
   - 每个 `runId` 在任意时刻在全集群内**至多只有一个权威 Owner 节点**；
   - 该 Owner 节点独占推进图拓扑、五阶段授权、预算账本与 `GraphPatch` 原子撤回；
   - 通过 `JdbcRunLeaseStore` 的单调递增 `generation` 令牌做 CAS 围栏：节点宕机后由其他节点接管并原子推进 `generation = generation + 1`，任何网络抖动后复活的旧 Owner（脑裂僵尸）在写入或派发前立刻被 `verifyGeneration` 围栏挡出；
   - 跨机扩展方式：**按 `runId` 水平分片**（集群加机器，整体并发运行数线性扩展，单节点宕机自动故障转移）。
2. **执行面（Execution Plane）—— 跨机 Worker Pool 水平算力卸载**：
   - 单张大图内部的重算力任务（LLM 调用、容器沙箱命令、Python/Erlang/Scheme 算子、向量检索）可通过 `ExecutionPlacement.remote(workerPool)` 卸载到远程多机 Worker 池；
   - **安全合同严格透传**：`READ_ONLY` / `PURE` 任务在 Worker 掉线时自动故障转移到健康 Worker 重试；`WRITE` 任务**绝不盲目重试**，只允许通过 `operationKey` 调用远端 `reconcile(workerPool, operationKey)` 对账确认。

```mermaid
flowchart TB
    Client["业务入口 / Gateway<br/>提交 Run / 投递审批 Event / 取消 / 查询"]

    subgraph SPI["merak-cluster-api（中立集群 SPI）"]
        COORD["RunClusterCoordinator<br/>submit / routeEvent / cancel / status"]
        LEASE["JdbcRunLeaseStore<br/>merak_run_leases（generation CAS 围栏）"]
        TRANS["RemoteTaskTransport<br/>dispatch / reconcile + Composite 混合路由"]
        RTC["RemoteTaskClient（实现 ReconcilingToolClient）"]
    end

    subgraph Modes["三大可插拔部署模式（零改动业务图代码）"]
        M1["模式 A：merak-cluster-parrot<br/>ParrotClusterCoordinator + ParrotRemoteWorkerPool<br/>（零 Akka 依赖，纯 JDBC Lease + HTTP/Parrot 路由）"]
        M2["模式 B：merak-cluster-akka<br/>AkkaClusterCoordinator (ClusterSharding)<br/>+ AkkaClusterWorkerPool (Receptionist)<br/>（Artery TCP + Jackson JSON，禁 Java 序列化）"]
        M3["模式 C：混合叠加（Hybrid）<br/>Akka Cluster 控制面 + RemoteTaskTransport.Composite<br/>jvm.* → Akka Worker Pool<br/>python.* / erlang.* / scheme.* → Parrot Worker Pool"]
    end

    DB[("共享 JDBC 数据库<br/>JdbcRunStore + JdbcRunLeaseStore")]

    Client --> COORD
    COORD --> Modes
    M1 --> LEASE
    M2 --> LEASE
    M3 --> LEASE
    LEASE --> DB
    RTC --> TRANS
    TRANS --> M1
    TRANS --> M2
    TRANS --> M3
```

---

## 5.2 三种集群模式怎么选？

| 维度 | 模式 A：`merak-cluster-parrot` | 模式 B：`merak-cluster-akka` | 模式 C：混合模式（Akka + Parrot） |
|---|---|---|---|
| **核心机制** | `JdbcRunLeaseStore` 过期扫描接管 + HTTP 透明转发 + `ParrotRemoteWorkerPool` | Akka Typed `ClusterSharding`（`EntityId=runId`）+ `Receptionist` + `SplitBrainResolver` + JDBC CAS | 模式 B 控制面 + `RemoteTaskTransport.Composite` 双栈执行面 |
| **依赖体量** | 极轻（仅 JDK HTTP + JDBC + `BackendId.EXECUTOR`，**零 Akka 依赖**） | Akka Typed Cluster 2.6.20（未来可平滑替换 Apache Pekko） | 同时引入 `cluster-akka` 与 `cluster-parrot` |
| **故障转移速度** | 秒级（取决于 `leaseDuration` 与 `failoverPollInterval`） | 亚秒级～秒级（Gossip 成员检测 + Sharding 重平衡 + JDBC `claimOrAdvanceGeneration`） | 亚秒级～秒级 |
| **异构多语言支持** | 天然对接 Parrot（Python / Erlang / Scheme / JVM） | 纯 JVM Worker Pool（Artery TCP 低延迟） | **全能**：JVM 重任务走 Akka，多语言算子走 Parrot |
| **推荐场景** | 已有 JDBC/Parrot、追求极简运维与零 Actor 集群复杂度 | 大规模纯 JVM 集群、需要自动分片与毫秒级位置透明路由 | 企业生产级异构 AI 集群（Java 控制面 + Python AI Worker + Scheme/Erlang 服务） |

---

## 5.3 中立基础层：`merak-cluster-api`

无论选哪种模式，业务代码都只依赖 `merak-cluster-api` 的中立抽象：

### 1. 声明任务放置位置（`ExecutionPlacement`）

```java
import merak.cluster.api.ExecutionPlacement;

ExecutionPlacement local = ExecutionPlacement.local();
ExecutionPlacement gpuPool = ExecutionPlacement.remote("python.gpu", "a100", "sandbox");
ExecutionPlacement jvmPool = ExecutionPlacement.remote("jvm.compute", "high-mem");
```

### 2. JDBC 代际 Fencing 租约表（`JdbcRunLeaseStore`）

`JdbcRunLeaseStore` 自动创建兼容 H2 / PostgreSQL / MySQL 的 `merak_run_leases` 表：

```sql
CREATE TABLE IF NOT EXISTS merak_run_leases (
    run_id VARCHAR(128) PRIMARY KEY,
    owner_node_id VARCHAR(128) NOT NULL,
    owner_endpoint VARCHAR(256) NOT NULL,
    generation BIGINT NOT NULL,
    lease_expires_epoch_ms BIGINT NOT NULL,
    status VARCHAR(32) NOT NULL
);
```

核心原子操作：
- `tryAcquire(runId, nodeId, endpoint, leaseDuration)`：初始抢占 `generation = 1`；
- `renew(runId, nodeId, expectedGen, leaseDuration)`：仅当 `owner_node_id` 与 `generation` 均匹配时续租；
- `tryFailoverClaim(runId, newNodeId, newEndpoint, leaseDuration)`：租约过期时原子接管并递增 `generation = generation + 1`；
- `claimOrAdvanceGeneration(...)`：供 Akka Cluster Sharding 重平衡时直接抢占并推进 `generation`；
- `verifyGeneration(runId, nodeId, expectedGen)`：每次远端派发或关键提交前校验围栏令牌，旧 Owner 立即失败。

### 3. 可靠远端工具客户端（`RemoteTaskClient`）

`RemoteTaskClient` 实现 Merak 的 `ReconcilingToolClient`，把远程 Worker 池无缝接入 Agent 工具或普通任务，同时严格执行效果合同：

```java
import merak.cluster.api.*;
import merak.graph.TaskDescriptor;

// 1) READ_ONLY 工具：允许在 Worker 掉线时自动切换健康 Worker 重试最多 2 次
RemoteTaskClient readClient = new RemoteTaskClient(
        "python.search",
        TaskDescriptor.Effect.READ_ONLY,
        transport,
        () -> currentRunLease,
        leaseStore,
        2 // maxReadRetries
);

// 2) WRITE 工具：maxReadRetries 自动归零，绝不盲目重试；崩溃恢复时走 reconcile(operationKey) 对账
RemoteTaskClient writeClient = new RemoteTaskClient(
        "jvm.billing",
        TaskDescriptor.Effect.WRITE,
        transport,
        () -> currentRunLease,
        leaseStore,
        3 // 内部对 WRITE 强制按 0 次盲目重试处理！
);
```

---

## 5.4 模式 A 实战：`merak-cluster-parrot`（多机 HA + Worker 池）

### 1. 添加依赖

```xml
<dependency>
  <groupId>io.github.actoragentgraph</groupId>
  <artifactId>merak-cluster-parrot</artifactId>
  <version>2.0.0-SNAPSHOT</version>
</dependency>
```

### 2. 启动 3 节点控制面集群（带自动故障转移与跨节点审批路由）

```java
import java.time.Duration;
import java.util.Map;
import javax.sql.DataSource;
import merak.cluster.api.*;
import merak.cluster.parrot.ParrotClusterCoordinator;
import merak.graph.GraphRegistry;
import merak.store.JdbcRunStore;

// 所有控制面节点共享同一个 JDBC 数据库和相同版本的 GraphRegistry
JdbcRunStore runStore = new JdbcRunStore(sharedDataSource);
JdbcRunLeaseStore leaseStore = new JdbcRunLeaseStore(sharedDataSource);

try (ParrotClusterCoordinator nodeA = new ParrotClusterCoordinator(
                "node-a", 8101, leaseStore, runStore, graphs,
                Duration.ofSeconds(5), Duration.ofMillis(300));
     ParrotClusterCoordinator nodeB = new ParrotClusterCoordinator(
                "node-b", 8102, leaseStore, runStore, graphs,
                Duration.ofSeconds(5), Duration.ofMillis(300));
     ParrotClusterCoordinator nodeC = new ParrotClusterCoordinator(
                "node-c", 8103, leaseStore, runStore, graphs,
                Duration.ofSeconds(5), Duration.ofMillis(300))) {

    // 1) 在 node-a 提交一个含人工审批等待节点的持久图
    RunClusterCoordinator.ClusterRunStatus submitted = nodeA
            .submit("order-run-001", "approval-workflow", "1", Map.of("orderId", "ORD-9"))
            .toCompletableFuture().join();

    String persistedRunId = submitted.runId();

    // 2) 外部审批网关把事件发给任意节点（例如 node-c），node-c 自动通过租约表转发给权威 Owner node-a！
    boolean delivered = nodeC
            .routeEvent(persistedRunId, "manager.approval", Map.of("approved", true))
            .toCompletableFuture().join();

    // 3) 若 node-a 在审批到达前宕机：
    //    leaseDuration 到期后，node-b 或 node-c 自动通过 tryFailoverClaim 拿到 generation=2，
    //    调用 engine.resume(runId) 接管并继续等待审批，node-c 再次 routeEvent 自动路由到新 Owner！
}
```

### 3. 启动分布式 Parrot Worker 池

```java
import merak.cluster.parrot.ParrotRemoteWorkerPool;
import merak.graph.TaskReference;

try (ParrotRemoteWorkerPool pool = new ParrotRemoteWorkerPool(8)) {
    TaskReference summarizeRef = new TaskReference("python.summarize", "1");

    var worker1 = new ParrotRemoteWorkerPool.WorkerNode("py-worker-1", "python.ai")
            .register(summarizeRef, env -> Map.of("summary", "ok from worker-1", "len", 42));
    var worker2 = new ParrotRemoteWorkerPool.WorkerNode("py-worker-2", "python.ai")
            .register(summarizeRef, env -> Map.of("summary", "ok from worker-2", "len", 42));

    pool.registerWorker(worker1).registerWorker(worker2);

    // 某台 Worker 失联时摘除健康状态，后续 READ_ONLY 请求自动轮询到健康节点
    worker1.setHealthy(false);
}
```

> **幂等对账保障**：`ParrotRemoteWorkerPool` 内部维护池级 `operationLedger`；相同 `operationKey` 重复派发时直接返回权威结果，不重复执行副作用；调用 `pool.reconcile("python.ai", operationKey)` 可在崩溃恢复期确认任务状态（`COMPLETED` / `NOT_STARTED`）。

---

## 5.5 模式 B 实战：`merak-cluster-akka`（Akka Typed Cluster Sharding + Receptionist）

### 1. 添加依赖

```xml
<dependency>
  <groupId>io.github.actoragentgraph</groupId>
  <artifactId>merak-cluster-akka</artifactId>
  <version>2.0.0-SNAPSHOT</version>
</dependency>
```

### 2. 安全序列化硬红线

`AkkaClusterCoordinator` 在启动时**硬编码禁用 Java 原生序列化**，并配置 Split Brain Resolver 与 Jackson JSON 序列化：

```hocon
akka {
  actor {
    provider = "cluster"
    allow-java-serialization = off
    serializers {
      jackson-json = "akka.serialization.jackson.JacksonJsonSerializer"
    }
    serialization-bindings {
      "merak.cluster.akka.MerakClusterSerialization" = jackson-json
    }
  }
  remote.artery {
    transport = tcp
    canonical.hostname = "<node-host>"
    canonical.port = 2551
  }
  cluster {
    seed-nodes = ["akka://merak-cluster@<seed1>:2551", "akka://merak-cluster@<seed2>:2552"]
    downing-provider-class = "akka.cluster.sbr.SplitBrainResolverProvider"
  }
}
```

### 3. 启动多节点 Akka Cluster 控制面 + Receptionist Worker

```java
import java.time.Duration;
import java.util.List;
import java.util.Map;
import merak.cluster.akka.AkkaClusterCoordinator;
import merak.cluster.api.RunClusterCoordinator;
import merak.graph.TaskReference;

List<String> seeds = List.of(
        "akka://merak-prod@node1.example.internal:2551",
        "akka://merak-prod@node2.example.internal:2552"
);

// 节点 1（种子节点）
AkkaClusterCoordinator node1 = new AkkaClusterCoordinator(
        "merak-prod", "akka-node-1", "node1.example.internal", 2551,
        seeds, leaseStore, runStore, graphs, Duration.ofSeconds(15));

// 节点 2（加入集群，共同承载 ClusterSharding 与 Receptionist）
AkkaClusterCoordinator node2 = new AkkaClusterCoordinator(
        "merak-prod", "akka-node-2", "node2.example.internal", 2552,
        seeds, leaseStore, runStore, graphs, Duration.ofSeconds(15));

// 在 node2 上启动 JVM Worker Actor 并自动向 Cluster Receptionist 注册
TaskReference heavyCalc = new TaskReference("jvm.heavy.calc", "1");
node2.spawnWorker(
        "jvm-worker-2a",
        "jvm.compute",
        Map.of(heavyCalc, env -> Map.of("score", 99.5, "worker", "jvm-worker-2a")));

// 位置透明：向集群中任意节点提交 / 投递事件 / 取消 / 查询，ClusterSharding 自动路由到对应 EntityId=runId
RunClusterCoordinator.ClusterRunStatus status = node1
        .submit("run-akka-42", "approval-workflow", "1", Map.of("tenant", "acme"))
        .toCompletableFuture().join();

// 从 node2 投递审批事件，ClusterSharding 自动精准路由到持有该 runId 的分片实体
boolean ok = node2
        .routeEvent("run-akka-42", "manager.approval", Map.of("approved", true))
        .toCompletableFuture().join();
```

---

## 5.6 模式 C 实战：Akka Cluster + Parrot 混合叠加（Hybrid）

在真实企业生产架构中，你可以同时发挥 **Akka Cluster（纯 JVM 低延迟分片与计算）** 和 **Parrot（多语言 Python/Erlang/Scheme 生态）** 的双重优势，只需用 `RemoteTaskTransport.Composite` 按 `workerPool` 前缀路由：

```java
import java.util.Map;
import merak.cluster.api.RemoteTaskClient;
import merak.cluster.api.RemoteTaskTransport;
import merak.graph.TaskDescriptor;

// 将 Akka Receptionist Worker 池与 Parrot 多语言 Worker 池组合为统一传输面
RemoteTaskTransport hybridTransport = new RemoteTaskTransport.Composite(
        Map.of(
                "jvm.", akkaCoordinator.workerPool(),   // jvm.* 走 Akka Artery TCP + Receptionist
                "python.", parrotWorkerPool,            // python.* 走 Parrot Worker Pool
                "scheme.", parrotWorkerPool,            // scheme.* 走 Parrot Worker Pool
                "erlang.", parrotWorkerPool             // erlang.* 走 Parrot Worker Pool
        ),
        parrotWorkerPool // 默认兜底路由
);

// 同一个 Merak Agent 图内，不同工具透明路由到各自最擅长的远程集群！
RemoteTaskClient jvmTool = new RemoteTaskClient(
        "jvm.compute", TaskDescriptor.Effect.READ_ONLY, hybridTransport, leaseSupplier, leaseStore, 2);

RemoteTaskClient pythonTool = new RemoteTaskClient(
        "python.ai", TaskDescriptor.Effect.READ_ONLY, hybridTransport, leaseSupplier, leaseStore, 2);
```

---

## 5.7 生产上线检查清单与常见陷阱

### 上线前必核 6 项

1. **数据库高可用与索引**：`JdbcRunStore` 与 `JdbcRunLeaseStore` 共享同一高可用关系库（PostgreSQL / MySQL），确保 `merak_run_leases(status, lease_expires_epoch_ms)` 有索引以加速过期租约扫描。
2. **图版本一致性**：集群中所有控制面节点必须发布**完全相同版本与契约哈希**的 `PublishedGraph` 到 `GraphRegistry`，否则故障转移 `resume` 时会因找不到图版本而拒绝接管。
3. **持久等待节点的重试策略**：使用 `ParrotClusterCoordinator` / `AkkaClusterCoordinator` 并在跨机故障转移后继续等待外部事件的节点，应显式配置 `NodeExecutionPolicy`（含 `RetryPolicy` 对 `TRANSIENT` 瞬时中断可重入），确保崩溃接管后能干净地重新进入 `EVENT_WAIT`。
4. **租约时长与续租比**：`leaseDuration` 应大于单次 GC STW + DB RTT 的 3–5 倍（推荐生产环境 `15s–30s`），`ParrotClusterCoordinator` 默认按 `leaseDuration / 3` 自动续租。
5. **Akka Split Brain Resolver**：生产多节点集群务必保留 `SplitBrainResolverProvider` 并配置奇数个集群节点或 `keep-majority` 策略，并配合 `JdbcRunLeaseStore` 的 `generation` 围栏形成双重防脑裂保护。
6. **严禁序列化凭证与裸 Java 对象**：所有跨节点载荷必须通过纯 JSON/Map 传递；模型 API Key、数据库密码、MCP Token 只能留在宿主节点本地闭包。

---

## 参考实现与测试

- 中立 SPI：[ExecutionPlacement.java](../../modules/cluster-api/src/main/java/merak/cluster/api/ExecutionPlacement.java)、[JdbcRunLeaseStore.java](../../modules/cluster-api/src/main/java/merak/cluster/api/JdbcRunLeaseStore.java)、[RemoteTaskTransport.java](../../modules/cluster-api/src/main/java/merak/cluster/api/RemoteTaskTransport.java)、[RemoteTaskClient.java](../../modules/cluster-api/src/main/java/merak/cluster/api/RemoteTaskClient.java)、[RunClusterCoordinator.java](../../modules/cluster-api/src/main/java/merak/cluster/api/RunClusterCoordinator.java)
- Parrot 集群：[ParrotClusterCoordinator.java](../../modules/cluster-parrot/src/main/java/merak/cluster/parrot/ParrotClusterCoordinator.java)、[ParrotRemoteWorkerPool.java](../../modules/cluster-parrot/src/main/java/merak/cluster/parrot/ParrotRemoteWorkerPool.java)
- Akka 集群：[AkkaClusterCoordinator.java](../../modules/cluster-akka/src/main/java/merak/cluster/akka/AkkaClusterCoordinator.java)、[MerakRunEntity.java](../../modules/cluster-akka/src/main/java/merak/cluster/akka/MerakRunEntity.java)、[AkkaClusterWorkerPool.java](../../modules/cluster-akka/src/main/java/merak/cluster/akka/AkkaClusterWorkerPool.java)
- 完整集成测试：
  - [ClusterApiComprehensiveTest.java](../../modules/cluster-api/src/test/java/merak/cluster/api/ClusterApiComprehensiveTest.java)
  - [ParrotClusterComprehensiveTest.java](../../modules/cluster-parrot/src/test/java/merak/cluster/parrot/ParrotClusterComprehensiveTest.java)
  - [AkkaClusterComprehensiveTest.java](../../modules/cluster-akka/src/test/java/merak/cluster/akka/AkkaClusterComprehensiveTest.java)

---

**返回总览**：[Merak 全能 Agent、动态团队与集群实战教程总览](README.md)

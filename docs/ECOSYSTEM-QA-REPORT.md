# 全生态世界级质量保证（QA）与 P0–P2 真实加固验收报告

> **测试日期**：2026-12-14  
> **覆盖范围**：`merak`、`merak-fsm`、`parrot-scheme-jvm`、`parrot`（Java 21 / Scheme R6RS / Rust 1.97 / Python 3.12 / Docker / PostgreSQL 17.12）  
> **执行环境**：32 核 x86_64 Linux、124 GiB 内存、Temurin JDK 21.0.13.1、Maven 3.9.16、Docker Engine、PostgreSQL 17.12  
> **总体结论**：**P0–P2 全部 11 项加固与四仓库全量 8,362 项自动化测试 100% 通过（0 Failures, 0 Errors）**；零 Mock 妥协，全流程均经真实外部容器、真实数据库、真实网络协议、真实多进程 `SIGKILL` 混沌容灾与 2,000 轮长稳压测验证。

---

## 1. 四仓库全量测试汇总矩阵

| 仓库 | 模块 / 套件 | 测试层级 | 通过 / 总数 | 结果 |
|---|---|---|---|---|
| **`merak`** | `merak-runtime-conformance`（全量 347 个测试类，8 路并行） | 核心引擎、图演进、持久化、崩溃恢复、Agent & Team 全量契约 | **4,876 / 4,876** | PASS |
| **`merak`** | `merak-model-api` / `spring-ai` / `langchain4j` / `agentscope` / `external-*` / `consumer` / `novelist` | 全模型适配器、外部执行器与端到端应用示例 | **398 / 398** | PASS |
| **`merak`** | `merak-adapter-agent-kit`（含 `DockerAndSandboxHardeningTest`） | 单元 + 管道洪峰死锁防回归 + **真实 Docker 容器**（`--read-only`、`--network=none`、`/workspace` 挂载、超时零孤儿清理） | **5 / 5** | PASS |
| **`merak`** | `merak-adapter-mcp`（含 `RealMcpTransportsIntegrationTest`） | 单元 + **真实 Python JSON-RPC 2.0 Stdio 子进程** + **真实 HTTP MCP 服务端** + 实时 Schema 漂移阻断 | **3 / 3** | PASS |
| **`merak`** | `merak-cluster-api` & `merak-cluster-parrot`（含 `ClusterRealNetworkAndHardCrashTest`） | 单元 + 3 节点 HA + **真实 HTTP Remote Worker** + `JdbcOperationLedger` 跨重启幂等 + **真实多进程 `SIGKILL` 混沌故障转移** | **7 / 7** | PASS |
| **`merak`** | `merak-cluster-akka`（含 `AkkaClusterSigkillChaosTest`） | 真实 2 节点 Akka ClusterSharding + **真实多进程 `SIGKILL` 混沌容灾**（`MerakRunEntity` 自动激活、代际推进 `1 -> 2`、`engine.resume`） | **2 / 2** | PASS |
| **`merak`** | `merak-adapter-scheme` & `merak-adapter-parrot`（含 `ExampleConfigFilesVerificationTest`） | 单元 + L0/L1 DSL + JSON/`+datum` + **磁盘样例 `.sexp`/`.ss` 文件实测** | **21 / 21** | PASS |
| **`merak`** | `examples/agent-cluster`（`AllDemosVerificationTest` + `EcosystemComprehensiveQaTest` + `WorldClassBoundaryPgAndSoakTest`） | 6 大端到端 Demo + 跨仓红队安全/并发压测 + **真实 HTTP ModelClient 异常矩阵** + 边界缺口单测 + **2,000 轮长稳压测** + **真实 PostgreSQL 17.12 全链路** | **16 / 16** | PASS |
| **`merak-fsm`** | 全 7 模块 Reactor（`core`、`spring`、`scheme` 含 `ExampleFilesVerificationTest`、`parrot`、`examples/core`、`examples/spring`） | 状态机内核、Spring 自动装配、Scheme Guard/Action、Parrot 协议与 **磁盘样例实测** | **558 / 558** | PASS |
| **`parrot-scheme-jvm`** | 全 6 模块 Reactor（`core`、`akka-api`、`akka-runtime`、`actor-launcher`、`cli` 含 `PackagedCliIT` / `LanguageToolsIT` / `ReplInterruptIT`） | R6RS 内核、安全策略/字节码验证、Actor Share-Nothing 隔离、CLI/LSP/REPL 集成 | **1,525 / 1,525** | PASS |
| **`parrot`** | `interop/jvm` (`parrot-protocol-jvm`) + `crates/parrot-remote` (Rust) + `interop/python` (`test_sexpr`) | JVM Wire 协议安装、Rust 948 项库单测（含 S-Expr 1.0 与路由契约）、Python S-Expr 1.0 黄金向量 | **951 / 951** *(Rust 948 + Py 3)* | PASS |
| **合计** | **四仓库全栈** | **单元 + 集成 + 真容器 + 真 PG17 + 真网络 + `SIGKILL` 混沌 + 2,000 轮长稳** | **8,362 / 8,362** | **100% PASS** |

---

## 2. P0–P2 真实发现并修复的 6 项生产级缺陷

1. **P0.1 `DockerCommandSandbox.exec()` 超时管道死锁与孤儿容器泄漏**（[DockerCommandSandbox.java](../adapters/agent-kit/src/main/java/merak/agent/kit/workspace/DockerCommandSandbox.java)）
   - **根因**：原实现在 `p.waitFor(timeout)` 之后才串行读取 stdout/stderr，子进程输出超过 OS 64KB 管道缓冲区即发生永久阻塞直至误超时；超时后未显式 `docker rm -f` 命名容器。
   - **修复**：改为双异步守护线程并发排空 + `BoundedCollector` 截断计数 + 随机唯一 `--name merak-sb-<uuid>` 容器命名，超时后立即强杀并强制清理容器。实测 256KB 并发管道洪峰不死锁，真实 Docker 容器超时后 `docker ps` 孤儿容器数为 0。

2. **P0.2 `ParrotClusterCoordinator` 冷崩溃与 `resume` 失败孤儿租约缺陷**（[ParrotClusterCoordinator.java](../modules/cluster-parrot/src/main/java/merak/cluster/parrot/ParrotClusterCoordinator.java)、[JdbcRunLeaseStore.java](../modules/cluster-api/src/main/java/merak/cluster/api/JdbcRunLeaseStore.java)）
   - **根因**：旧版仅通过 `suspend()` 模拟崩溃，且 `engine.resume()` 瞬时失败时直接 `return` 而不释放/降级租约，留下孤儿 `RUNNING` 租约。
   - **修复**：新增 `JdbcRunLeaseStore.expireForRetry(...)` 与不调用 `suspend()` 的 `simulateHardKill()`，并通过真实外部子 JVM `Process.destroyForcibly()` (`SIGKILL`) 验证存活节点自动推进 `generation`（`1 -> 2`）接管并完成审批事件闭环。

3. **P0.3 `ParrotRemoteWorkerPool` 内存幂等账本重启丢失与缺真实网络传输**（[OperationLedger.java](../modules/cluster-api/src/main/java/merak/cluster/api/OperationLedger.java)、[JdbcOperationLedger.java](../modules/cluster-api/src/main/java/merak/cluster/api/JdbcOperationLedger.java)、[HttpRemoteWorkerServer.java](../modules/cluster-parrot/src/main/java/merak/cluster/parrot/HttpRemoteWorkerServer.java)、[HttpRemoteTaskTransport.java](../modules/cluster-parrot/src/main/java/merak/cluster/parrot/HttpRemoteTaskTransport.java)）
   - **根因**：原幂等记录仅存在 JVM `ConcurrentHashMap`，Worker 重启即失忆；且之前失败的 `WRITE` 未记录 `IN_PROGRESS`，对账误判为 `NOT_STARTED`。
   - **修复**：引入 `OperationLedger` / `JdbcOperationLedger` 持久账本，并在执行前写入 `IN_PROGRESS`（中途抛出异常后对账严格返回 `UNKNOWN`，杜绝盲目重放有副作用 `WRITE`），配套真实 TCP/HTTP Worker 服务端与客户端，验证 Worker 完全重启后跨 HTTP 幂等对账 0 重复执行。

4. **P1.1 真实 MCP JSON-RPC 2.0 Stdio & HTTP 传输层补齐**（[StdioMcpToolTransport.java](../adapters/mcp/src/main/java/merak/mcp/StdioMcpToolTransport.java)、[HttpMcpToolTransport.java](../adapters/mcp/src/main/java/merak/mcp/HttpMcpToolTransport.java)）
   - **落地**：实现真实标准输入输出子进程传输与 HTTP 传输，实测拉起真实外部 Python JSON-RPC 2.0 MCP 服务及真实 HTTP MCP 服务，验证鉴权头、并发调用、实时 Schema 漂移阻断、工具消失拒绝、超时与畸形帧容错。

5. **P1.2 `MerakRunEntity` Akka Cluster Sharding 再激活无法自动 `resume` 缺陷**（[MerakRunEntity.java](../modules/cluster-akka/src/main/java/merak/cluster/akka/MerakRunEntity.java)）
   - **根因**：旧版在拥有节点被 `SIGKILL` 后，存活节点上新激活的 `MerakRunEntity` 内存 `activeHandle == null`，收到 `DeliverEvent` 直接返回 `false`。
   - **修复**：提交时将 Merak 持久 `UUID` 写入租约 `ownerEndpoint`（`?uuid=...`），再激活处理 `DeliverEvent` / `CancelRun` / `QueryStatus` 时自动通过 `JdbcRunLeaseStore.claimOrAdvanceGeneration` 推进代际并调用 `engine.resume(uuid)` 接管运行。已通过真实多进程 `SIGKILL` Akka 集群混沌测试验证。

6. **P2.2 `JdbcRunStore` 在真实 PostgreSQL 17.12 下硬编码拒绝非 H2 数据库缺陷**（[JdbcRunStore.java](../modules/runtime-core/src/main/java/merak/store/JdbcRunStore.java)）
   - **根因**：接入真实 PostgreSQL 17.12 实测时发现，`JdbcRunLeaseStore` 与 `JdbcOperationLedger` 原生通过，而核心 `JdbcRunStore` 硬编码仅接受 `"H2"` 且 DDL 使用 `BLOB`。
   - **修复**：为 `JdbcRunStore` 增加原生 PostgreSQL 支持（`BYTEA` 列类型 + `pgjdbc` `Types.BINARY` / `Types.BIT` 元数据匹配，完整保留全部 H2 校验与 `UNSUPPORTED_DATABASE` 合同）。随后在真实 PostgreSQL 17.12 上通过 16 线程抢锁、围栏、`OperationLedger` 及 `JdbcRunStore` 跨引擎暂停/恢复全链路，且 4,876 项 `runtime-conformance`（含全量 `JdbcRunStoreTest`）零回归通过。

---

## 3. 边界矩阵、长稳压测与真实环境指标摘要

| 验证维度 | 实测结果 | 对应测试文件 |
|---|---|---|
| **真实 Docker 沙箱** | 宿主机 `/workspace` 挂载读写正常、`--read-only` 阻断 `/etc` 写入、`--network=none` 路由表仅 1 行、`sleep 30` 超时强杀后孤儿容器 = `0` | [DockerAndSandboxHardeningTest.java](../adapters/agent-kit/src/test/java/merak/agent/kit/workspace/DockerAndSandboxHardeningTest.java) |
| **真实 PostgreSQL 17.12** | 16 线程并发抢锁严格 1 胜者、代际推进 `1 -> 2 -> 3`、`JdbcOperationLedger` 持久化、`JdbcRunStore` `submitDurable` → `suspend` → 引擎 #2 `resume` → `SUCCEEDED (total=123)` | [WorldClassBoundaryPgAndSoakTest.java](../examples/agent-cluster/src/test/java/example/agentcluster/WorldClassBoundaryPgAndSoakTest.java) |
| **真实 HTTP ModelClient 异常矩阵** | HTTP `429`、`500`、截断 JSON、读超时全部干净失败不挂死；正常多轮工具调用（`add 17 25 -> 42`）2 轮精准完成 | [WorldClassBoundaryPgAndSoakTest.java](../examples/agent-cluster/src/test/java/example/agentcluster/WorldClassBoundaryPgAndSoakTest.java) |
| **2,000 轮混合长稳压测** | 2,000 轮 `MerakEngine + SchemeTask + Merak-FSM` 混合执行：**0 失败**，活跃线程 `57 -> 59`，GC 后堆内存 `19 MB -> 24 MB`（无泄漏） | [WorldClassBoundaryPgAndSoakTest.java](../examples/agent-cluster/src/test/java/example/agentcluster/WorldClassBoundaryPgAndSoakTest.java) |
| **真实磁盘样例文件验证** | 直接从磁盘加载执行 `merak-fsm/examples/scheme/{order-flow.sexp,order-flow-dsl.ss,host-drive-fsm.ss}` 与 `merak/examples/scheme-config/{static-dag.sexp,multi-region-dsl.ss,remote-eval-request.sexp}` 全部通过 | [ExampleConfigFilesVerificationTest.java](../adapters/scheme/src/test/java/merak/scheme/ExampleConfigFilesVerificationTest.java) |
| **缺口边界单测** | `SessionTreeStore` 损坏 JSONL 行拒绝、`SkillRegistry` 畸形 frontmatter 与 `../etc/passwd` 路径穿越拒绝、`AgentHook` 顺序/短路/异常隔离、16 线程 `PeerMailbox` 并发收发零丢包、`RemoteTaskClient` `IN_PROGRESS -> UNKNOWN` | [WorldClassBoundaryPgAndSoakTest.java](../examples/agent-cluster/src/test/java/example/agentcluster/WorldClassBoundaryPgAndSoakTest.java) |
| **全栈红队与跨仓并发** | 16 线程 × 64 轮 Share-Nothing 隔离、L0/L1/L1-EXPR 沙箱红队、死循环超时熔断、编解码全量保真、Java 与 Scheme 双宿主对称 | [EcosystemComprehensiveQaTest.java](../examples/agent-cluster/src/test/java/example/agentcluster/EcosystemComprehensiveQaTest.java) |

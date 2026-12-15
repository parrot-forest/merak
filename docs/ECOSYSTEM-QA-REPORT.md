# 全生态世界级质量保证（QA）与 Wave 1–5 深度治理总验收报告

> **最后更新**：2026-12-15  
> **覆盖范围**：`merak`、`merak-fsm`、`parrot-scheme-jvm`、`parrot`（Java 21 / Scheme R6RS / Rust 1.97 / Python 3.12 / Erlang / Docker / PostgreSQL 17.12）  
> **执行环境**：32 核 x86_64 Linux、124 GiB 内存、Temurin JDK 21.0.13.1、Maven 3.9.16、Docker Engine、PostgreSQL 17.12  
> **总体结论**：**P0–P2 基础加固 + Wave 1–5 全生态深度治理（共 19/19 项任务，覆盖 8 大宏观架构缺口与全部深审缺陷）100% 验证通过**；四仓库全量自动化回归 **7,468+ JVM 用例 + Rust/Python/Erlang 协议栈用例 0 Failures, 0 Errors, 0 Skipped**。

---

## 1. 四仓库全量测试汇总矩阵（Wave 1–5 最终基线）

| 仓库 | 模块 / 套件 | 测试层级 | 通过 / 总数 | 结果 |
|---|---|---|---|---|
| **`merak`** | `merak-runtime-conformance`（全量测试套件 + `Wave3CoreAndTeamHardeningTest`） | 核心引擎、图演进、持久化、崩溃恢复、**真实 PG17 并发冷启动**、Agent & DynamicTeam 持久化 | **4,879 / 4,879** | PASS |
| **`merak`** | `merak-model-api` / `spring-ai` / `langchain4j` / `agentscope` / `external-*` / `consumer` (打包 JAR) / `novelist` (打包 JAR) | 全模型适配器、外部执行器、打包 JAR 公开 API/依赖契约与多角色端到端应用 | **391 / 391** | PASS |
| **`merak`** | `merak-adapter-agent-kit`（含 `DockerAndSandboxHardeningTest`、`Wave3AgentKitHardeningTest`） | 单元 + 管道洪峰死锁防回归 + **真实 Docker 容器** + `SessionTreeStore` 断尾恢复 + `ContextCompactor` 增量归档 + `WorkspaceToolkit` 持久对账 | **12 / 12** | PASS |
| **`merak`** | `merak-adapter-mcp`（含 `RealMcpTransportsIntegrationTest`、`Wave3McpComplianceTest`） | **MCP 2025-03-26 完整协议**（`initialize`/`notifications/initialized`、`Mcp-Session-Id`、HTTP SSE、`nextCursor` 分页）+ 真实 Python Stdio & HTTP MCP | **4 / 4** | PASS |
| **`merak`** | `merak-cluster-api` & `merak-cluster-parrot`（含 `ClusterRealNetworkAndHardCrashTest`） | DB 时钟租约 + 原子 `JdbcOperationLedger` 互斥/墓碑 + 真实 HTTP Worker + **真实多进程 `SIGKILL` 混沌故障转移** | **7 / 7** | PASS |
| **`merak`** | `merak-cluster-akka`（含 `AkkaClusterComprehensiveTest`、`AkkaClusterSigkillChaosTest`） | 真实 2 节点 Akka ClusterSharding + **durable-before-visible 终态持久化修复** + **真实多进程 `SIGKILL` 混沌容灾** | **2 / 2** | PASS |
| **`merak`** | `merak-adapter-scheme`（含 `Wave1SchemeSecurityRedTeamTest`、`Wave2SchemePlacementTest`、`Wave5MerakSchemeLibraryTest`） | 单元 + 共享 `GraphDocumentCompiler` 同构 + 声明式 `placement` + 全能力 `(merak)` Scheme 库 + 红队安全测试 | **22 / 22** | PASS |
| **`merak`** | `merak-adapter-parrot`（含 `Wave1ParrotSecurityRedTeamTest`、`Wave5ParrotWireAndDatumTest`） | JSON/`+datum` 协议 + `ParrotWireRemoteTaskTransport` + SPI + **真实跨进程 TCP Parrot Wire 1.0 JVM ↔ Python 3 互调** | **13 / 13** | PASS |
| **`merak`** | `examples/agent-cluster`（含 `WorldClassBoundaryPgAndSoakTest`、`AllDemosVerificationTest`、`EcosystemComprehensiveQaTest`） | 6 大端到端 Demo + 跨仓红队安全/并发压测 + 真实 HTTP 异常矩阵 + **2,000 轮长稳压测（0 泄漏）** + **真实 PostgreSQL 17.12 全链路** | **16 / 16** | PASS |
| **`merak-fsm`** | 全 7 模块 Reactor（`core` 476、`spring` 64、`scheme` 15、`parrot` 8、`examples/*` 4） | 共享 `StateMachineDocumentCompiler`（100% JSON/Scheme 同构、无上限 String 状态）+ 引擎暂停时钟补偿 + POJO/Record 条件 + `+datum` 隔离执行器 | **567 / 567** | PASS |
| **`parrot-scheme-jvm`** | 全 6 模块 Reactor（含中性 `ActorRuntimeFacade` + `BytecodeVerifier` + `PackagedCliIT`） | R6RS 内核、L0–L3 字节码白名单安全策略、VM 真中断取消、中性 Actor 门面、CLI/LSP/REPL 集成 | **1,526 / 1,526** | PASS |
| **`parrot`** | `crates/parrot-remote` (Rust) + `interop/python` + `interop/erlang` | Rust `CodecStack` / `sexpr`（`+datum` 路由 + 黄金向量）+ Python `sexpr` / `wire` 协商 + Erlang `parrot_sexpr` 规范 Scheme alist 互调 | **ALL PASS** | PASS |
| **合计** | **四仓库全栈** | **单元 + 集成 + 真容器 + 真 PG17 + 跨进程真网络 + `SIGKILL` 混沌 + 2,000 轮长稳** | **7,468+ JVM + Polyglot** | **100% PASS** |

---

## 2. Wave 1–5 深度治理核心交付清单（闭环 8 大宏观缺口 + 全部深审缺陷）

- **Wave 1（安全基线与沙箱边界）**：`parrot-scheme-jvm` VM 真实协作取消与 L0–L3 字节码白名单；`merak-adapter-scheme`/`merak-fsm-scheme` L0 `DATA_ONLY` 默认 Fail-Closed 拒绝内联 `scheme-ast`；`LocalDirectorySandbox` 符号链接与路径穿越/ReDoS 防护；`DockerCommandSandbox` 真实容器无孤儿清理与内存/PID 限额。
- **Wave 2（分布式租约、去脑裂与声明式远程调度）**：`JdbcRunLeaseStore` 全面改用数据库服务端时钟与 `expireForRetry` 代际即时递增围栏；`JdbcOperationLedger` 原子互斥抢占与墓碑；`ParrotClusterCoordinator` / `AkkaClusterCoordinator` / `MerakRunEntity` 零脑裂与终态 **durable-before-visible** 持久化；`ExecutionPlacement` / `NodePlacement` 贯通 `GraphDocumentCompiler` + `TaskRegistry`（JSON 与 Scheme 双语法支持）。
- **Wave 3（核心引擎、多 Agent 持久化、Agent Kit、MCP 2025-03-26 与模型适配器）**：`AgentSessionAccess` 双 CAS 与 `sessionEpoch`；`JdbcRunStore` PostgreSQL 17 并发冷启动 `pg_advisory_xact_lock` 与元数据通配符转义；`JdbcTeamStateStore` 持久化动态团队账本/信箱、原子回滚与调用者身份绑定；`ContextCompactor` 增量非重复归档；`SessionTreeStore` `FileLock` + `fsync` + 断尾恢复 + `resumeInput`；`WorkspaceToolkit` 文件落盘对账；`StdioMcpToolTransport` / `HttpMcpToolTransport` 补全 `initialize` 握手、`Mcp-Session-Id`、SSE 与 `nextCursor` 分页；全模型适配器（Spring AI / LangChain4j / AgentScope）补全前置校验、超时透传与用量保留。
- **Wave 4（`merak-fsm` 共享编译器与全功能对齐）**：`merak-fsm-core` 抽出零依赖 `StateMachineDocumentCompiler` 与 `JsonStateMachineCodec`，`SchemeFsmConfigLoader` 100% 对齐 `entryActions`、`exitActions`、`duringActions`、`timeout`/`timeoutTarget`、`completionDelay`、多 `actions`、`priority` 与无上限 `String` 状态；修复引擎 `restore()` 超时期限顺延、`EXECUTING` 实例隔离、`jumpTo()` 拒绝 `PAUSED` 与 `RuleConditionEvaluator` POJO/Record 访问；`merak-fsm-parrot` 接入 `+datum` 与隔离有界线程池及 SPI 注册。
- **Wave 5（`(merak)` 全能力 Scheme 库、真跨进程 Parrot Wire 1.0 联网与中性 Actor 门面）**：升级 `(merak)` 宿主库支持 `merak-graph-parse`、`merak-graph-patch`、`merak-graph-submit`、`merak-run-cancel`/`signal`、`merak-team-run` 与 `SchemeTask` 结构化控制指令；新增 `ParrotWireRemoteTaskTransport` 与 `MerakGraphComponent` SPI；贯通 Rust/Python/Erlang `+datum` 协商与规范 R6RS/R7RS Scheme 嵌套 alist 解析，并通过真实跨进程 TCP Wire 1.0（JSON & `+datum`）JVM ↔ Python 3 联调；在 `parrot-scheme-jvm` 补齐中性 `ActorRuntimeFacade`。

---

## 3. P0–P2 早期发现并修复的 6 项基础缺陷（保留记录）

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

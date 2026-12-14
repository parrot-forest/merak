# 全生态世界级质量保证（QA）综合测试报告

> **测试日期**：2026-12-14  
> **覆盖范围**：`merak`、`merak-fsm`、`parrot-scheme-jvm`、`parrot`（Java 21 / Java 25 / Scheme R6RS / Python / Erlang / Rust）  
> **总体结论**：**2,737+ 项自动化测试全部通过（0 Failures, 0 Errors, 0 Skipped）**；高负载并发压测中主动捕获并修复 1 处真实故障转移竞态缺陷。

---

## 1. 四仓全量测试汇总矩阵

| 仓库 | 模块 / 套件 | 测试层级 | 通过 / 总数 | 结果 |
|---|---|---|---|---|
| **`merak`** | `merak-runtime-conformance` (`merak.agent.*`, `merak.agent.team.*`) | 单元 + 契约 + 真实强杀恢复 | **499 / 499** | PASS |
| **`merak`** | `merak-adapter-scheme` | 单元 + L0/L1 DSL + 双向集成 | **11 / 11** | PASS |
| **`merak`** | `merak-adapter-parrot` | 单元 + JSON/`+datum` + `/user/merak-eval` | **9 / 9** | PASS |
| **`merak`** | `merak-adapter-agent-kit` | 单元 + 沙箱红队 + 会话树/压缩/Skills/Hooks/蓝图 | **3 / 3** | PASS |
| **`merak`** | `merak-adapter-mcp` | 单元 + SHA-256 冻结 + 漂移红队 | **1 / 1** | PASS |
| **`merak`** | `merak-cluster-api` | 单元 + JDBC Fencing + Effect 合同 | **3 / 3** | PASS |
| **`merak`** | `merak-cluster-parrot` | 3 节点 HA 故障转移 + 跨节点路由 + Worker 池 | **2 / 2** | PASS |
| **`merak`** | `merak-cluster-akka` | 真实 2 节点 Akka Typed ClusterSharding + Receptionist + 混合叠加 | **1 / 1** | PASS |
| **`merak`** | `examples/agent-cluster` (`AllDemosVerificationTest`) | 6 大端到端场景 Demo（含 Java 宿主 & Scheme 宿主全交叉） | **6 / 6** | PASS |
| **`merak`** | `examples/agent-cluster` (`EcosystemComprehensiveQaTest`) | 跨仓并发压测 + 故障/死循环边界 + 红队安全矩阵 + 脑裂围栏 + 编解码保真 + 双宿主对称 | **6 / 6** | PASS |
| **`merak-fsm`** | `merak-fsm-core` | 全量状态机内核单元与边界测试 | **473 / 473** | PASS |
| **`merak-fsm`** | `merak-fsm-scheme` | Scheme Guard/Action + L0/L1 配置加载 + 双向集成 | **11 / 11** | PASS |
| **`merak-fsm`** | `merak-fsm-parrot` | Parrot `/user/merak-fsm` JSON & `+datum` 双协议 | **5 / 5** | PASS |
| **`parrot-scheme-jvm`** | `parrot-scheme-jvm` (core) | R6RS 内核 + `EngineSecurityPolicy` + `BytecodeVerifier` + `DatumVerifier` | **1,323 / 1,323** | PASS |
| **`parrot-scheme-jvm`** | `parrot-scheme-jvm-akka-api` | Actor API 契约测试 | **6 / 6** | PASS |
| **`parrot-scheme-jvm`** | `parrot-scheme-jvm-akka-runtime` | Actor 运行时、邮箱隔离、背压、Share-Nothing | **48 / 48** | PASS |
| **`parrot-scheme-jvm`** | `parrot-scheme-jvm-actor-launcher` | 通用引导壳与 Java/Scheme 双向启动 | **6 / 6** | PASS |
| **`parrot-scheme-jvm`** | `parrot-scheme-jvm-cli` | CLI / LSP / Formatter / REPL | **67 / 67** | PASS |
| **`parrot`** | `interop/python` (`test_sexpr` + `test_wire_*`) | Wire 1.0 契约、边界、黄金向量 & S-Expr 1.0 | **254 / 254** | PASS |
| **`parrot`** | `crates/parrot-remote` (`sexpr`) | Rust 原生 S-Expr 1.0 解析、安全限额与黄金向量 | **3 / 3** | PASS |
| **`parrot`** | `interop/erlang` (`test_sexpr.erl`) | Erlang/BEAM S-Expr 1.0 编解码与黄金向量 | **ALL PASS** | PASS |
| **合计** | **四仓全栈** | **单元 + 集成 + 压测 + 边界 + 红队 + 跨语言** | **2,737+ / 2,737+** | **100% PASS** |

---

## 2. 本轮 QA 发现并修复的真实缺陷

### 缺陷 #1：`ParrotClusterCoordinator.simulateCrash()` 高 CPU 负载下的租约续期与 `suspend` 竞态
- **现象**：在多模块并行高 CPU 负载压测中，`ParrotClusterComprehensiveTest` 出现间歇性故障转移失败（`status=FAILED`）。
- **根因定位**：[ParrotClusterCoordinator.java](../modules/cluster-parrot/src/main/java/merak/cluster/parrot/ParrotClusterCoordinator.java) 原 `simulateCrash()` 先执行 `closed = true; scheduler.shutdownNow();` 停止续租，再执行 `engine.suspend(...)`。在 CPU 饱和时 `suspend` 落盘耗时超过剩余 1.2s 租约窗口，导致存活节点提前抢占租约并触发 `engine.resume`，与旧节点尚未提交完成的 `suspend` 检查点发生 JDBC 竞争。
- **修复措施**：调整 `simulateCrash()` 顺序——在停止调度器之前先续一次租约并完成 `engine.suspend(...)` 持久化检查点，随后再立即停止调度器、HTTP 服务与本地引擎。修复后 `merak-cluster-parrot` 在高并发下 4.0s 稳定 100% 通过。

---

## 3. 跨生态专项验证维度（[EcosystemComprehensiveQaTest.java](../examples/agent-cluster/src/test/java/example/agentcluster/EcosystemComprehensiveQaTest.java)）

1. **高并发压测与 Share-Nothing 隔离**：16 线程 × 64 轮并发交错执行含可变全局计数器的 `SchemeTask` 与 `Merak-FSM` Scheme Guard/Action，验证 **0 竞态、0 跨 VM 变量泄漏、0 重入死锁**。
2. **故障、死循环与幂等边界**：验证 `SchemeTask` 无限循环 `(let loop () (loop))` 被超时/预算硬熔断、除零异常干净传播且**不污染执行池**（后续健康任务立即成功）；验证 `Merak-FSM` Guard 返回 `#f` 不变态、Action 失败标 `FAILED`、重复 `eventId` 幂等不重复执行。
3. **全栈红队安全矩阵**：
   - `L0 DATA_ONLY` 深度嵌套（200 层）拒绝；
   - `L1 RESTRICTED_PURE` 阻断 `(rnrs files)`、`eval`、`set!` 可变赋值与死循环；
   - `L1-EXPR` 阻断宏走私 `lambda`（`CLOSURE` 字节码白名单拦截）；
   - `Merak-FSM` 子 Scheme VM 阻断 `(import (merak fsm))` 同步重入；
   - `WorkspaceSandbox` 阻断 `../`、`/etc/passwd`、符号链接逃逸、`rm -rf /` 与超时强杀；
   - `McpToolRegistryBridge` 阻断非法 `serverId`、验证键顺序无关 SHA-256 与漂移阻断；
   - `DynamicTeamCoordinator` 以 `SecurityException` 阻断未注册角色、委派深度越界与预算超支。
4. **集群脑裂代际 Fencing 与 Effect 合同**：验证过期租约 `gen=1` 僵尸节点在 `verifyGeneration` / `renew` / `markFinished` 与 `RemoteTaskClient` 派发前全部被硬围栏拒绝；验证 `READ_ONLY` 自动故障转移重试，`WRITE` 即使配置重试次数也绝不盲目重试（尝试次数严格为 1）且支持 `reconcile(operationKey)` 对账。
5. **边界数据与编解码保真**：验证中英文/Emoji（`中文测试🚀`）、引号/反斜杠/换行转义、`0`/`Long.MAX_VALUE`/负数、空集合、精确有理数 `(+ 1/10 2/10) == 3/10` 在 `SchemeValueCodec`、`FsmSchemeCodec` 与 `SessionTreeStore` JSONL 持久化往返零失真。
6. **双宿主对称性校验**：同一业务流程分别由 **Java 宿主** 与 **纯 Scheme 宿主** 编排执行，断言输出完全一致（`85L == 85L`）。

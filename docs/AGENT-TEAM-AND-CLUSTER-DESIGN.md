# Merak 工业级演进架构设计：全能 Agent 套件、动态多 Agent 团队与可插拔远程/集群模式

> **状态**：已全面实施并通过测试验收  
> **适用范围**：`merak`（`merak-runtime-core`、`merak-adapter-agent-kit`、`merak-adapter-mcp`、`merak-cluster-api`、`merak-cluster-parrot`、`merak-cluster-akka`）  
> **实战教程**：配套从零到生产分章教程见 [Agent、动态团队与集群使用指南](agent-cluster-guide/README.md)  
> **核心铁律**：**100% 保留 Merak 原有不可变定义、凭证不入检查点、五阶段授权、事前预算预留、未知写不盲目重放、代际租约事务等全部安全与一致性合同，零回归破坏。**

---

## 1. 背景与目标

Merak 原核是极具特色的 **Java 进程内高可靠控制面引擎**（第 2–3 层），但存在三类现实短板：
1. **缺少第一层 Agent 能力套件**（对标 Pi / Claude Agent SDK）：缺少版本化 Workspace 工具（`read`/`write`/`edit`/`bash`/`glob`/`grep`）与沙箱、无损会话树与受控上下文压缩、MCP 冻结适配、Skills 目录、图内 Hooks 以及模型自主拓扑蓝图。
2. **多 Agent 能力受限**：命名会话（`AgentJobs.graph(def, sessionName)`）初始化标为 `Recovery.NONE` 无法持久恢复；已关闭会话不能带记忆续聊；团队拓扑只能静态写死，模型无法运行中按需招募同伴或中途协作。
3. **仅限单进程运行**：`merak-runtime-akka` 仅做本地线程唤醒，缺少多机控制面故障转移（HA）与单张大图内部重任务跨机卸载（水平算力扩展）。

本文档定义四阶段演进架构，在守住 Merak 全部底层合同的前提下全面补齐上述能力。

---

## 2. 总体四层解耦架构

```mermaid
flowchart TB
    subgraph L1["Layer 1: Agent 能力套件（adapters/agent-kit, adapters/mcp）"]
        WS["WorkspaceToolkit + Sandbox<br/>fs.read / write / edit / glob / grep / shell.bash"]
        MCP["McpToolRegistryBridge<br/>启动期冻结 Schema SHA-256 + 漂移拦截"]
        SK["SkillRegistry + AgentHooks<br/>SKILL.md 渐进式披露 + 图内拦截"]
        COMP["SessionTreeStore + ContextCompactor<br/>无损原文树（JSONL/JDBC/分叉）+ 受控压缩"]
        BP["WorkflowBlueprintRegistry<br/>模型动态选型执行拓扑"]
    end

    subgraph L2["Layer 2: 动态多 Agent 与持久恢复（merak-runtime-core 轻量增强）"]
        DUR["Durable Named Session & RESUME<br/>ownerNodePath + contractHash + epoch 幂等绑定"]
        TEAM["AgentTeamPolicy + DynamicTeamCoordinator<br/>运行中动态招募 / 移交 / 迭代审校 / 深度防套娃"]
        SLICE["BudgetSlice 父子预算原子切分 & 余额返还"]
        PEER["PeerMailbox 有界 Schema 同伴协作总线"]
    end

    subgraph L3["Layer 3: Merak 单 Owner 控制面内核（原合同 100% 保留）"]
        CORE["RunController + ControlCells + JDBC Generation/Revision"]
    end

    subgraph L4["Layer 4: 可插拔远程与集群模式（cluster-api / cluster-parrot / cluster-akka）"]
        CP["控制面分片集群（RunClusterCoordinator）<br/>• Parrot + JDBC Lease<br/>• Akka/Pekko Cluster Sharding (EntityId = runId) + JDBC CAS"]
        EP["远程执行面（RemoteTaskTransport）<br/>• Parrot Wire 1.0 (JSON/+datum, 多语言)<br/>• Akka Cluster Receptionist (JVM Worker Pool)<br/>• 混合路由 CompositeRemoteTaskTransport"]
    end

    L1 --> L2 --> L3
    L3 <--> CP
    L3 <--> EP
```

---

## 3. 详细技术设计

### Phase 1：多 Agent 命名会话持久化恢复与 `RESUME` 续聊合同

#### 3.1 问题根源与零破坏设计
- 现有 `AgentSessionState`（`FORMAT_VERSION = 7`）严格校验字段集合，且既有契约测试 `NamedAgentGraphTest` 断言普通 `AgentJobs.graph(def, name)` 初始化恢复模式为 `Recovery.NONE`。
- 为保证 **100% 向后兼容**，引入显式会话选项 `AgentSessionOptions` 与工厂方法：
  - `AgentJobs.durableGraph(AgentDefinition def, String sessionName)`：持久可恢复命名会话（`Recovery.REPLAY_SAFE`）。
  - `AgentJobs.resumableGraph(AgentDefinition def, String sessionName)`：允许在同一 `runId` 或续跑阶段重新打开已完成（`FINISHED`）命名会话，保留其历史窗口并递增 `epoch`。

#### 3.2 幂等所有权元数据键（Companion Metadata Key）
在同一 `TaskStateAccess` 事务通道中新增元数据键 `merak.agent.session.meta.v1.<sessionName>`（不修改 `AgentSessionState` v7 格式）：

```json
{
  "formatVersion": 1,
  "ownerNodePath": "root/fanout.author/agent.loop",
  "contractHash": "<sha256>",
  "epoch": 1,
  "status": "ACTIVE",
  "cumulativeTokens": 0,
  "cumulativeCostMicros": 0
}
```

- **首次初始化**：CAS `revision 0 → 1` 原子创建元数据 + 初始化 `merak.agent.session.v1.<sessionName>`。
- **崩溃重入恢复**：相同 `ownerNodePath` 且 `contractHash` 一致 → **幂等通过**（`REPLAY_SAFE`），从检查点断点续跑。
- **非法重名碰撞**：不同 `ownerNodePath` 且未声明 `RESUME`（或目标仍处于 `ACTIVE`）→ **在任何模型调用之前立即拒绝**。
- **合法续聊（`RESUME`）**：目标状态为 `FINISHED` 且 `contractHash` 一致 → 原子推进 `epoch = epoch + 1`、切换 `ownerNodePath`、恢复历史窗口（`merak.agent.session.window.v1.<sessionName>`）并继续累计历史用量！

---

### Phase 2：动态多 Agent 团队编排、`BudgetSlice` 与 `PeerMailbox`

包路径：`merak.agent.team`（位于 `merak-runtime-core`）。

1. **`AgentRoleTemplate` & `AgentTeamPolicy`**：
   - 宿主定义角色模板白名单（每角色独立系统指令、允许工具、Scope、模型）、`maxTotalSubAgents`、`maxConcurrentSubAgents`、`maxDelegationDepth`（防无限递归套娃）、`peerRoutes` 通信权限矩阵、`requireApprovalOnSpawn`。
   - **反提权红线**：子角色不允许突破模板预设工具/Scope；模型不能凭空发明未在白名单登记的角色。
2. **`BudgetSlice` 与 `TeamBudgetLedger`**：
   - 父 Agent 招募子 Agent 前，必须从父会话剩余预算中原子切分 `BudgetSlice(tokens, costMicros, toolCalls, turns)`；
   - 子 Agent 运行期间硬受 `BudgetSlice` 上限约束；
   - 子 Agent 完成后，将未消耗的预留余额原子返还给父账本（`settled` 终态后拒绝重复返还），保证总团队费用/Token 永不突破宿主天花板。
3. **`PeerMailbox`（结构化同伴协作总线）**：
   - 有界消息数 + 单条字节上限 + Schema 校验 + `peerRoutes` 权限矩阵检查；
   - 支持 `send`、`poll`、`peek`、`snapshot`/`restore`（可持久化重放），杜绝共享裸上下文污染。
4. **`DynamicTeamCoordinator` & `TeamTopologySpec`**：
   - 模型在运行中提交声明式拓扑计划（JSON 或 Scheme S-Expr）：
     - `PARALLEL_FANOUT_JOIN`：动态并行拉起 N 个不同/同角色专家并由汇聚节点整合；
     - `SEQUENTIAL_HANDOFF`：链式角色移交；
     - `ITERATIVE_REVIEW_LOOP`：作者 ↔ 审校多轮循环，审校不通过时自动 `RESUME` 作者会话带原记忆修订；
   - 所有动态子 Agent 均以命名会话图编译并由同一 `MerakEngine` 执行，共享取消与总期限；同时提供标准 `ToolRegistry` 工具（`team.spawn_topology@1`、`team.handoff@1`、`peer.send@1`、`peer.poll@1`）。

---

### Phase 3：对标 Pi / Claude Agent SDK 的第一层能力套件

1. **`adapters/agent-kit`（`merak-adapter-agent-kit`）**：
   - **Workspace 工具与沙箱**（`merak.agent.kit.workspace`）：`WorkspaceSandbox` SPI + `LocalDirectorySandbox`（规范路径越狱防护 + 符号链接逃逸拦截 + 命令黑白名单 + 输出截断 + 进程强杀超时）+ `DockerCommandSandbox`（容器隔离参数构造与运行）；`WorkspaceToolkit` 一键注册 `fs.read@1`、`fs.glob@1`、`fs.grep@1`、`fs.write@1`（SHA-256 幂等对账）、`fs.edit@1`（精确替换 + SHA-256 对账）、`shell.bash@1`。
   - **无损会话树与上下文压缩**（`merak.agent.kit.session`）：`SessionTreeStore`（内存 / JSONL 文件 / JDBC）记录 `(entryId, parentEntryId, turn, source, content, compactedUpToEntryId)`，支持任意节点 `fork(entryId)`；`ContextCompactor`（`DeterministicCompactor` + `ModelSummaryCompactor`）保证固定 `SYSTEM` 永不被压缩替换。
   - **Skills 技能目录**（`merak.agent.kit.skills`）：扫描 `SKILL.md` frontmatter，仅注入精简索引并通过 `skill.load@1` 按需加载全文。
   - **Hooks 拦截体系**（`merak.agent.kit.hooks`）：`beforeTurn` / `afterModel` / `beforeTool`（`ALLOW`/`DENY`/`REQUIRE_APPROVAL`）/`afterTool`，不破坏 Merak 授权账本。
   - **模型动态拓扑蓝图**（`merak.agent.kit.topology`）：`WorkflowBlueprintRegistry` 支持模型在 `react`、`plan-and-execute`、`parallel-explore-merge`、`code-test-fix` 等拓扑模式间按需切换并生成合法 `ActorAgentGraph` / `GraphDocument`。
2. **`adapters/mcp`（`merak-adapter-mcp`）**：
   - `McpToolTransport` SPI + `McpToolRegistryBridge`：启动期冻结 MCP 工具列表及 `schemaSha256` 版本号；未显式标注 `Effect` 的外部工具默认 `Effect.WRITE` 且需审批；调用前校验远端 Schema 哈希防供应链漂移（`McpSchemaDriftException`）。

---

### Phase 4：可插拔远程与集群架构

三个独立模块，零侵入 `merak-runtime-core`：

1. **`modules/cluster-api`（`merak-cluster-api`）**：
   - `ExecutionPlacement`（`LOCAL` / `REMOTE(workerPool, tags)`）；
   - `JdbcRunLeaseStore`：生产级 JDBC 租约与代际 Fencing Token 表（`tryAcquire`、`renewBatch`、`tryFailoverClaim`、`verifyGeneration`、`release`），支持 H2 / PostgreSQL / MySQL；
   - `RunClusterCoordinator` SPI、`RemoteTaskEnvelope`（纯 JSON/`+datum` 数据契约，禁 Java 原生序列化）、`RemoteTaskTransport` SPI、`RemoteTaskClient`（`Effect.READ` 失联自动重派、`Effect.WRITE` 严格走 `reconcile(operationKey)` 对账）、`CompositeRemoteTaskTransport`（混合模式路由）。
2. **`modules/cluster-parrot`（`merak-cluster-parrot`）**：
   - `ParrotClusterCoordinator`：基于 `JdbcRunLeaseStore` 的多机控制面集群，支持自动故障转移接管与节点间请求路由；
   - `ParrotRemoteWorkerPool`：基于 Parrot Wire 1.0（JSON / `+datum`）的多机多语言 Worker 池，带心跳健康检测、幂等 `operationKey` 结果缓存与 `reconcile` 端点。
3. **`modules/cluster-akka`（`merak-cluster-akka`）**：
   - 基于 `akka-cluster-typed_2.13` + `akka-cluster-sharding-typed_2.13`（2.6.20 Apache 2.0，禁用 Java 序列化）：
   - `MerakRunEntity`：按 `entityId = runId` 自动分片路由、空闲自动 Passivation、故障自动再激活，并在激活时强制执行 `JdbcRunLeaseStore` `generation` CAS 双保险防脑裂；
   - `AkkaClusterWorkerPool`：基于 Akka Typed `Cluster Receptionist`（`ServiceKey`）实现同 JVM 集群内零外部中间件远程任务卸载，并与 `ParrotRemoteWorkerPool` 组合成**混合叠加集群模式**。

---

## 4. 全方位测试验收矩阵

| 测试层次 | 覆盖内容 |
| --- | --- |
| **单元测试 & 边界测试** | 所有新建类、非法参数、空输入、超限预算、越权路径（`../`、symlink）、Schema 漂移、重名冲突、递归超深 |
| **红队安全测试** | 子 Agent 尝试提权/超父预算、未知 MCP 工具偷跑写操作、Bash 沙箱路径逃逸/超时、脑裂旧代际（stale generation）写入被 JDBC CAS 拦截 |
| **持久崩溃恢复测试** | 基于真实 H2 JDBC 运行存储，验证命名多 Agent 会话强杀（模拟进程退出）后幂等接管恢复、审校打回后 `RESUME` 保留完整上下文与累计账本 |
| **集群与故障转移集成测试** | 多节点 `ParrotClusterCoordinator` 模拟 Owner 宕机 + 租约过期自动抢占接管；真实多节点 Akka Cluster (`ClusterSharding` + `Receptionist`) 启动、跨节点路由、故障再平衡及与 Parrot 混合卸载 |
| **覆盖率与零回归** | 全新模块 JaCoCo 覆盖率审计（目标 ≥ 85% 行覆盖）+ 既有 `runtime-conformance` 核心测试集零回归 |

# Merak 全能 Agent、动态多 Agent 团队与集群部署实战教程

欢迎阅读 Merak 2.0 进阶实战手册。本教程面向希望在生产环境中构建 **企业级高可靠 Coding Agent、动态协作多 Agent 团队，以及多机容错/跨语言集群** 的 Java 开发者，在 100% 保留 Merak 内核强合同（不可变定义、凭证不入检查点、五阶段授权、事前预算预留、未知写不盲目重放、代际租约事务）的前提下，手把手带你掌握全部四大演进能力。

> **架构设计总纲**：[AGENT-TEAM-AND-CLUSTER-DESIGN.md](../AGENT-TEAM-AND-CLUSTER-DESIGN.md)  
> **全生态互调指南（Java / Scheme 双宿主 & 执行逻辑 × Actor × Merak × Merak-FSM × Parrot）**：[ECOSYSTEM-INTEROP-GUIDE.md](../ECOSYSTEM-INTEROP-GUIDE.md)  
> **一键可运行 6 合 1 示例工程**：[examples/agent-cluster/](../../examples/agent-cluster/README.md)

---

## 30 分钟学习路线图

| 阶段 | 章节 | 核心收获 |
| --- | --- | --- |
| **第 1 步：多 Agent 持久化与续聊**（5 分钟） | [01 命名会话持久恢复与 RESUME 续聊](01-durable-named-sessions-and-resume.md) | `durableGraph` / `resumableGraph`、JDBC 跨引擎崩溃接管、`ownerNodePath + contractHash` 幂等绑定、`epoch` 递增与跨轮记忆保留 |
| **第 2 步：动态多 Agent 团队编排**（8 分钟） | [02 动态多 Agent 团队、预算切分与同伴协作](02-dynamic-multi-agent-teams.md) | `AgentTeamPolicy` 角色白名单、`TeamBudgetLedger` & `BudgetSlice` 原子切分返还、`PeerMailbox` ACL 协作、模型自主调用 `team.spawn_topology@1` |
| **第 3 步：构建编码 Agent 套件**（10 分钟） | [03 Agent Kit：Workspace、沙箱、会话树压缩、Skills 与 Hooks](03-agent-kit-workspace-compaction-skills-hooks.md) | 对标 Pi / Claude Agent SDK：`fs.*` / `shell.bash` + 路径/Docker 沙箱、JSONL 可分叉会话树、上下文压缩、`SKILL.md`、Hooks 与动态拓扑蓝图 |
| **第 4 步：安全接入 MCP 生态**（4 分钟） | [04 MCP 工具冻结适配与供应链漂移拦截](04-mcp-adapter-frozen-schema-and-drift.md) | `McpToolRegistryBridge` 按 `schemaSha256` 冻结版本号、未知工具保守写审批、`McpSchemaDriftException` 漂移阻断 |
| **第 5 步：多机远程与集群上线**（10 分钟） | [05 远程执行与集群模式部署指南](05-remote-and-cluster-deployment.md) | 中立集群 SPI、Parrot 原生集群自动故障转移、Akka Typed Cluster Sharding + Receptionist、**Akka + Parrot 混合叠加模式**与脑裂防护 |

---

## 全景架构速览

```mermaid
flowchart TB
    subgraph Kit["第一层：Agent 能力套件"]
        WS["WorkspaceToolkit + Sandbox<br/>fs.read/write/edit/glob/grep + shell.bash"]
        TREE["SessionTreeStore + ContextCompactor<br/>JSONL 无损树 + 分叉 + 摘要压缩"]
        SK["SkillRegistry + AgentHook + WorkflowBlueprintRegistry"]
        MCP["McpToolRegistryBridge<br/>Schema SHA-256 冻结 + 漂移阻断"]
    end

    subgraph Team["第二层：动态多 Agent 与持久恢复"]
        DUR["AgentJobs.durableGraph / resumableGraph"]
        DYN["DynamicTeamCoordinator + AgentTeamPolicy<br/>BudgetSlice + PeerMailbox"]
    end

    subgraph Core["第三层：Merak 单 Owner 强一致内核"]
        ENG["MerakEngine + RunController + JDBC Checkpoints"]
    end

    subgraph Cluster["第四层：可插拔远程与集群"]
        API["merak-cluster-api<br/>JdbcRunLeaseStore + RemoteTaskClient + Composite"]
        PAR["merak-cluster-parrot<br/>JDBC Lease Failover + Parrot Worker Pool"]
        AKKA["merak-cluster-akka<br/>ClusterSharding + Receptionist (Jackson JSON)"]
    end

    Kit --> Team --> Core --> API
    API --> PAR & AKKA
```

---

## 模块与 Maven 坐标速查（版本 `2.0.0-SNAPSHOT`）

| 模块路径 | Maven `artifactId` | 定位与职责 |
| --- | --- | --- |
| `modules/runtime-core` | `merak-runtime-core` | 核心引擎 + Phase 1（持久命名会话与 `RESUME`）+ Phase 2（`merak.agent.team` 动态团队） |
| `adapters/agent-kit` | `merak-adapter-agent-kit` | Workspace 工具集、本地/Docker 沙箱、JSONL 会话树与压缩、Skills、Hooks、工作流蓝图 |
| `adapters/mcp` | `merak-adapter-mcp` | MCP 工具冻结与 Schema 漂移拦截适配器 |
| `modules/cluster-api` | `merak-cluster-api` | 中立集群 SPI、JDBC 代际 Fencing 租约存储、纯 JSON 远程任务信封与混合路由器 |
| `modules/cluster-parrot` | `merak-cluster-parrot` | 零 Akka 依赖的 Parrot 控制面故障转移集群与分布式 Worker 池 |
| `modules/cluster-akka` | `merak-cluster-akka` | Akka Typed Cluster Sharding + Receptionist 远程扩展（禁用 Java 序列化） |

> **相关深度文档**：
> - [完整架构设计规范](../AGENT-TEAM-AND-CLUSTER-DESIGN.md)
> - [Scheme 双向集成与配置 DSL 设计](../SCHEME-DATA-AND-CONFIG-DESIGN.md)
> - [Parrot 多语言联邦集成设计](../PARROT-POLYGLOT-INTEGRATION-DESIGN.md)

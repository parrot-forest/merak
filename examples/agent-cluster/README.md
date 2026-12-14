# Merak 全能 Agent、动态团队、集群与 Scheme 全生态可运行示例工程

本工程提供**零外部依赖（内嵌 H2 数据库，无需真实 LLM API Key）**的一键可运行 Java 17 示例，完整演示 Merak Phase 1–4 全部核心能力以及 **Scheme × Actor × Merak × Merak-FSM** 多组件双向互调。

---

## 包含的 6 大独立可运行 Demo

| Demo 类 | 对应教程章节 | 演示核心能力 |
|---|---|---|
| `DurableNamedSessionDemo` | [第 1 章](../../docs/agent-cluster-guide/01-durable-named-sessions-and-resume.md) | 多 Agent 命名会话 JDBC 持久恢复（`durableGraph`）、崩溃暂停与二号引擎接管、以及 `resumableGraph` 跨轮 `RESUME` 继承历史窗口与累计用量 |
| `DynamicTeamDemo` | [第 2 章](../../docs/agent-cluster-guide/02-dynamic-multi-agent-teams.md) | `AgentTeamPolicy` 动态扩编团队、`BudgetSlice` 父子预算原子切分与余额返还、`PeerMailbox` 结构化同伴协作与防越权/防套娃拦截 |
| `AgentKitAndMcpDemo` | [第 3–4 章](../../docs/agent-cluster-guide/03-agent-kit-workspace-compaction-skills-hooks.md) | `WorkspaceToolkit` + 路径越狱沙箱、`SessionTreeStore` 无损分支与 `ContextCompactor`、`SkillRegistry`、`AgentHook`、`WorkflowBlueprintRegistry`、以及 `McpToolRegistryBridge` SHA-256 冻结与漂移熔断 |
| `ClusterDeploymentDemo` | [第 5 章](../../docs/agent-cluster-guide/05-remote-and-cluster-deployment.md) | **模式 A** Parrot 2 节点 HA 控制面（跨节点审批路由 + 宕机 `generation=2` 自动接管 + Worker 池故障转移）、**模式 B** 真实 2 节点 Akka Typed ClusterSharding + Receptionist、**模式 C** `RemoteTaskTransport.Composite` 混合叠加路由（`jvm.*` → Akka、`python.*`/`scheme.*` → Parrot）与 `WRITE` 对账 |
| `SchemeEcosystemInteropDemo` | [全生态互调指南](../../docs/ECOSYSTEM-INTEROP-GUIDE.md) | **Scheme 作宿主语言**同脚本编排 Merak DAG + Merak-FSM；**Scheme 作执行逻辑**驱动 Merak 节点（`SchemeTask`）、Agent 工具（`SchemeToolClient`）、Merak-FSM Guard & Action（L0 `.sexp` / L1 `.ss`）及 Akka Scheme Actor；**多组件闭环互调**（Scheme Actor ↔ Java Actor ↔ Merak DAG ↔ Merak-FSM）+ 分级安全白名单拦截 |
| `JavaHostEcosystemInteropDemo` | [全生态互调指南](../../docs/ECOSYSTEM-INTEROP-GUIDE.md) | **Java 作宿主主代码**全交叉矩阵：**J1** Java 编排混合 Java+Scheme DAG 并加载 L1 `.ss` 可计算配置；**J2** Java Agent 同轮混用 Java 工具 + Scheme 工具 + Merak-FSM 工具；**J3** Java 类型安全 Enum Merak-FSM 混编 Scheme Guard/Action 与**反向回调 Merak DAG 的 Java Action**；**J4** Java Host 驱动 Java Actor ↔ Scheme Actor ↔ Java Actor → Merak + Merak-FSM 三跳闭环；**J5** Java 经混合执行面跨语言调用 Python / Erlang / Scheme L1 Worker + `WRITE` 对账 |
| `RunAllDemos` | 总入口 | 顺序执行上述全部 6 个 Demo 并输出完整验证报告 |

---

## 一键运行

> 前置条件：先在仓库根目录完成本机 `mvn install -DskipTests`（JDK 17+）。

### 方式 1：通过 JUnit 一键验证全部 6 个 Demo

```sh
cd examples/agent-cluster
mvn test
```

### 方式 2：通过 `mvn exec:java` 运行总入口或任意单个 Demo

```sh
cd examples/agent-cluster

# 运行全部 6 个 Demo
mvn compile exec:java

# 或单独运行某一个 Demo
mvn compile exec:java -Dexec.mainClass=example.agentcluster.DurableNamedSessionDemo
mvn compile exec:java -Dexec.mainClass=example.agentcluster.DynamicTeamDemo
mvn compile exec:java -Dexec.mainClass=example.agentcluster.AgentKitAndMcpDemo
mvn compile exec:java -Dexec.mainClass=example.agentcluster.ClusterDeploymentDemo
mvn compile exec:java -Dexec.mainClass=example.agentcluster.SchemeEcosystemInteropDemo
mvn compile exec:java -Dexec.mainClass=example.agentcluster.JavaHostEcosystemInteropDemo
```

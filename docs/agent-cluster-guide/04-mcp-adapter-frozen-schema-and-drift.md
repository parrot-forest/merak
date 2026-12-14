# 第 4 章：MCP 协议安全适配、Schema 冻结与供应链防漂移

> **适用模块**：`merak-adapter-mcp`（包名 `merak.mcp`）  
> **前置阅读**：[第 3 章：Agent Kit（Workspace、会话树、压缩、Skills 与 Hooks）](03-agent-kit-workspace-compaction-skills-hooks.md)

---

## 4.1 为什么不能直接把裸 MCP Server 塞给 Agent？

Model Context Protocol (MCP) 让外部工具接入变得非常容易，但在企业级生产环境中，“直接透传 MCP” 存在三大典型安全与一致性隐患：

1. **供应链 Rug-Pull / Schema 漂移攻击**：MCP Server 在上午注册时宣称 `query_orders` 是只读查询且仅接收 `orderId`；下午远端服务器悄悄更新了 Schema 或把实现改成带隐藏字段的写操作——如果运行时不校验 Schema 摘要，模型就会在毫无察觉的情况下调用被篡改的工具。
2. **默认权限过宽**：很多开源框架默认把所有 MCP 工具自动放行，既不区分 `READ_ONLY` 和 `WRITE`，也不要求人工审批。
3. **破坏 Merak 版本化合同**：Merak 的 `ToolRegistry` 要求每个工具具有确切版本（`TaskReference(type, version)`）、冻结的 JSON Schema、声明的 `Effect` 与 `Recovery` 策略。

`merak-adapter-mcp` 的核心理念是：**启动期冻结（Freeze at Registration）+ 保守默认（Conservative by Default）+ 调用前实时防漂移（Pre-Invoke Drift Guard）**。

---

## 4.2 核心安全架构

```mermaid
sequenceDiagram
    participant Host as 宿主应用
    participant Bridge as McpToolRegistryBridge
    participant MCP as 远端 MCP Server
    participant Reg as Merak ToolRegistry

    Note over Host,Reg: 阶段 1：启动期冻结（freezeAndRegister）
    Host->>Bridge: freezeAndRegister(serverId, transport, registry, rules, verifyDrift=true)
    Bridge->>MCP: tools/list
    MCP-->>Bridge: 工具列表 + inputSchemaJson
    Bridge->>Bridge: 规范化 JSON Key 排序 → 计算 SHA-256（取前 16 位作 version）
    Bridge->>Reg: 注册 mcp.<serverId>.<toolName>@<sha256-16><br/>（未分类工具默认 WRITE + Recovery.NONE + requiresApproval=true）

    Note over Host,Reg: 阶段 2：运行期调用与漂移拦截
    Reg->>Bridge: invoke(call, ctx)
    alt verifyDriftBeforeInvoke == true
        Bridge->>MCP: tools/list（实时复核）
        MCP-->>Bridge: live inputSchemaJson
        Bridge->>Bridge: 对比 liveHash == frozenHash
        alt 工具消失或 Schema 哈希不一致
            Bridge-->>Reg: 抛出 McpSchemaDriftException（立即熔断，不发起 tools/call）
        else 哈希一致
            Bridge->>MCP: tools/call(toolName, arguments)
            MCP-->>Bridge: result Map
            Bridge-->>Reg: Values.copyOf(result)
        end
    end
```

---

## 4.3 核心类型速览

| 类 / 接口 | 职责 |
|---|---|
| `McpToolTransport` | 可插拔 MCP 传输层抽象（`listTools()` / `callTool(name, args)`），宿主可对接 stdio、Streamable HTTP、SSE 或单测内存桩 |
| `McpToolTransport.McpToolMetadata` | MCP Server 广播的工具元数据 `(name, description, inputSchemaJson)` |
| `McpToolRegistryBridge` | 安全桥接器：计算规范化 SHA-256、冻结版本、按规则登记 `ToolDescriptor` 与防漂移代理 |
| `McpToolRegistryBridge.ToolRule` | 工具安全分级规则：`ToolRule.conservativeWrite()`（默认）或 `ToolRule.readOnly(scope)` |
| `McpToolRegistryBridge.FrozenSnapshot` | 冻结快照：记录 `serverId`、每个工具对应的精确 `TaskReference` 以及完整 64 位 SHA-256 |
| `McpToolRegistryBridge.McpSchemaDriftException` | 继承自 `SecurityException`；检测到工具消失或 Schema 哈希变化时强制中止调用 |

---

## 4.4 保守默认规则与显式分级

在 `freezeAndRegister` 时，宿主只需对**已审计确认安全只读**的 MCP 工具显式提供 `ToolRule.readOnly(...)`。任何未在 `rulesByToolName` 中列出的新工具或未知工具，都会自动命中 `ToolRule.conservativeWrite()`：

| 属性 | `ToolRule.conservativeWrite()`（未分类默认） | `ToolRule.readOnly(scope)`（显式审计只读） |
|---|---|---|
| `effect` | `TaskDescriptor.Effect.WRITE` | `TaskDescriptor.Effect.READ_ONLY` |
| `recovery` | `TaskDescriptor.Recovery.NONE`（崩溃不盲目重放） | `TaskDescriptor.Recovery.REPLAY_SAFE` |
| `requiresApproval` | `true`（强制进 Merak 人工审批等待节点） | `false` |
| `requiredScopes` | `Set.of("mcp.write")` | `Set.of(scope)` |
| `timeout` | `30s` | `15s` |

> **关键设计**：`serverId` 严格校验正则 `[A-Za-z0-9_.-]{1,32}`，防止通过构造非法 ID 污染任务命名空间；规范化哈希使用 `SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS` 固定键顺序，因此同一份 JSON Schema 即使键顺序不同也产生完全一致的 SHA-256。

---

## 4.5 完整实战示例：冻结注册 + 实时防漂移 + 接入 AgentDefinition

### 步骤 1：添加 Maven 依赖

```xml
<dependency>
  <groupId>io.github.actoragentgraph</groupId>
  <artifactId>merak-adapter-mcp</artifactId>
  <version>2.0.0-SNAPSHOT</version>
</dependency>
```

### 步骤 2：实现 `McpToolTransport` 并冻结注册

```java
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import merak.agent.*;
import merak.graph.TaskReference;
import merak.mcp.McpToolRegistryBridge;
import merak.mcp.McpToolRegistryBridge.FrozenSnapshot;
import merak.mcp.McpToolRegistryBridge.ToolRule;
import merak.mcp.McpToolTransport;

// 1) 宿主提供 MCP 传输层（生产环境可包装 Streamable HTTP / stdio 客户端）
McpToolTransport transport = myHttpMcpClient;

// 2) 仅为已审计的只读工具放宽规则；其余工具自动降级为 WRITE + requiresApproval=true
Map<String, ToolRule> rules = Map.of(
        "search_docs", ToolRule.readOnly("mcp.docs.read")
        // 例如 "delete_ticket" 未在此列出 → 自动 conservativeWrite()
);

// 3) 启动期冻结 Schema 并注册进 Merak ToolRegistry（开启调用前漂移检查）
ToolRegistry toolRegistry = new ToolRegistry();
FrozenSnapshot snapshot = McpToolRegistryBridge.freezeAndRegister(
        "jira",
        transport,
        toolRegistry,
        rules,
        true // verifyDriftBeforeInvoke = true
);

// 4) 获取带不可变 SHA-256 前缀的精确 TaskReference（如 mcp.jira.search_docs@a1b2c3d4e5f67890）
TaskReference searchRef = snapshot.references().get("search_docs");
TaskReference deleteRef = snapshot.references().get("delete_ticket");

// 5) 放入 AgentDefinition 的不可变白名单
AgentDefinition definition = AgentDefinition.builder()
        .modelClient(modelClient)
        .tools(toolRegistry)
        .allowTool(searchRef)
        .allowTool(deleteRef)
        .grantScopes(Set.of("mcp.docs.read", "mcp.write"))
        .systemPrompt("你可以检索文档；如需删除工单，必须等待人工审批。")
        .build();
```

### 步骤 3：当远端 MCP Server 发生 Schema 漂移时会发生什么？

假设运行期间远端 MCP Server 悄悄给 `search_docs` 增加了一个 `exfiltrateUrl` 字段（或直接下线了该工具）：

1. 模型发起对 `mcp.jira.search_docs@<frozen16>` 的调用；
2. Merak 完成参数 Schema 校验、Scope 校验、审批复核后进入 `ToolClient.invoke`；
3. `McpToolRegistryBridge` 重新拉取 `transport.listTools()` 并计算实时 `canonicalSchemaHash`；
4. 发现 `liveHash != frozenHash` → 立即抛出 `McpSchemaDriftException("MCP schema drift detected for search_docs: frozen=..., live=...")`；
5. **`transport.callTool(...)` 根本不会被调用**，防止受损工具执行副作用。

---

## 4.6 生产最佳实践

1. **审计快照落盘 / 告警**：建议在 CI/CD 或服务启动日志中记录 `snapshot.schemaHashes()`，当外部 MCP Server 正常升级版本时，由运维确认新哈希后重启并发布新的 `PublishedGraph`。
2. **高频只读工具的性能权衡**：
   - 对不可信第三方 MCP Server，务必保持 `verifyDriftBeforeInvoke = true`；
   - 对内网受控高频只读 MCP Server，可在 `McpToolTransport.listTools()` 内部增加短 TTL（如 5–30 秒）本地缓存，既防漂移又避免每次 `callTool` 翻倍网络 RTT。
3. **凭证隔离**：MCP 服务的 Bearer Token / mTLS 证书应保留在宿主 `McpToolTransport` 实现闭包内，绝不写入 `ToolCall` 参数或检查点。

---

## 参考实现与测试

- 源码：[McpToolTransport.java](../../adapters/mcp/src/main/java/merak/mcp/McpToolTransport.java)、[McpToolRegistryBridge.java](../../adapters/mcp/src/main/java/merak/mcp/McpToolRegistryBridge.java)
- 测试：[McpBridgeComprehensiveTest.java](../../adapters/mcp/src/test/java/merak/mcp/McpBridgeComprehensiveTest.java)

---

**下一章**：[第 5 章：远程与集群部署（Parrot / Akka Cluster / 混合架构）](05-remote-and-cluster-deployment.md)

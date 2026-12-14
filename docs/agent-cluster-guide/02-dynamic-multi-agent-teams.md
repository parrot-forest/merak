# 02 动态多 Agent 团队、预算切分与同伴协作

> **适用模块**：`io.github.actoragentgraph:merak-runtime-core`（包 `merak.agent.team`）  
> **参考测试**：[DynamicMultiAgentTeamTest.java](../../modules/runtime-conformance/src/test/java/merak/agent/team/DynamicMultiAgentTeamTest.java)

---

## 1. 从“静态预画团队”升级到“受控动态组队”

Merak 原生支持宿主在父图里写死多角色扇出；而在复杂研究、架构评审、代码修复等场景中，**运行前往往不知道需要几个专家、采用并行还是串行、需要修订几轮**。

`merak.agent.team` 在守住“**宿主掌握最终预算与权限宪法**”的前提下，让协调器模型在运行中自主决定团队规模与执行拓扑：

1. **角色白名单与反提权（`AgentTeamPolicy`）**：模型只能从宿主预登记的 `AgentRoleTemplate` 中招募成员，且任何子角色都不能突破团队级 `maxAllowedScopes` / `maxAllowedTools` 天花板。
2. **父子预算守恒（`TeamBudgetLedger` + `BudgetSlice`）**：每个子 Agent 启动前必须从团队总账本原子划拨预算切片，并将子 Agent 的 `AgentLimits` 硬夹紧；完成后未消耗的余额幂等返还团队总池。
3. **结构化同伴协作（`PeerMailbox`）**：不共享裸聊天窗口，所有跨 Agent 通信走有界、带 JSON Schema 与路由 ACL 校验的结构化信箱，并支持 `snapshot()` / `restore()` 持久化。

---

## 2. 第一步：制定团队宪法（`AgentTeamPolicy`）

```java
AgentTeamPolicy policy = AgentTeamPolicy.builder()
        .addRole(AgentRoleTemplate.of("researcher", "并行资料调研员", researcherDef))
        .addRole(AgentRoleTemplate.of("synthesizer", "报告综合撰写员", synthesizerDef))
        .addRole(AgentRoleTemplate.of("reviewer", "严格代码/方案审校员", reviewerDef))
        .maxTotalSubAgents(8)                 // 单次运行最多招募 8 个子 Agent
        .maxConcurrentSubAgents(4)            // 最多 4 路并发
        .maxDelegationDepth(2)                // 递归嵌套深度上限（防无限套娃）
        .maxAllowedScopes(Set.of("net.read")) // 反提权天花板：任何角色超权在构建期即抛 SecurityException
        .allowPeerRoute("researcher", "synthesizer")
        .allowPeerRoute("synthesizer", "reviewer")
        .maxPeerMessages(128)
        .maxPeerMessageBytes(32_768)
        .build();
```

---

## 3. 第二步：初始化团队账本、同伴信箱与协调器

```java
TeamBudgetLedger ledger = new TeamBudgetLedger(
        50_000L,     // 总 Token 预算
        1_000_000L,  // 总预估费用（micros）
        100,         // 总工具调用次数
        60           // 总模型轮次
);

PeerMailbox mailbox = new PeerMailbox(policy)
        .registerTopicSchema("review.note", ConfigurationSchema.of(
                "{\"type\":\"object\",\"required\":[\"score\"],\"properties\":{\"score\":{\"type\":\"integer\"}}}"));

DynamicTeamCoordinator coordinator = new DynamicTeamCoordinator(policy, ledger, mailbox);
```

---

## 4. 第三步：动态执行团队拓扑（4 种模式）

### 4.1 并行扇出 + 汇聚（`PARALLEL_FANOUT_JOIN`）

```java
TeamTopologySpec spec = new TeamTopologySpec(
        "market-study",
        TeamTopologySpec.Pattern.PARALLEL_FANOUT_JOIN,
        List.of(
                TeamTopologySpec.MemberNode.of("r1", "researcher", "调研方案 A", List.of(), 2000L),
                TeamTopologySpec.MemberNode.of("r2", "researcher", "调研方案 B", List.of(), 2000L),
                TeamTopologySpec.MemberNode.of(
                        "synth", "synthesizer", "综合对比 A 与 B", List.of("r1", "r2"), 3000L)));

DynamicTeamCoordinator.TeamExecutionResult res =
        coordinator.execute(engine, "root", spec, 0, Duration.ofMinutes(2));

// 1. synth 自动收到结构化 upstream.r1 与 upstream.r2 输出（而非混乱的裸对话历史）
// 2. 未用完的 Token/费用已自动结算返还给 ledger！
System.out.println("Spent tokens = " + res.budgetSnapshot().spentTokens());
System.out.println("Returned available = " + res.budgetSnapshot().availableTokens());
```

### 4.2 迭代审校循环（自动 `RESUME` 作者会话）

```java
DynamicTeamCoordinator.TeamExecutionResult reviewRes = coordinator.runIterativeReview(
        engine,
        "root",
        "author",    // 第 2 轮自动以 AgentSessionOptions.resume("iter_author") 续聊！
        "reviewer",  // 审校员每轮独立评审
        "撰写分布式架构评审稿",
        3,           // 最多 3 轮
        2000L        // 每成员预算切片
);
```

### 4.3 让协调器模型自己决定团队拓扑（接入 `ToolRegistry`）

只需一行注册，协调器模型即可通过标准 `AgentAction.CallTools` 自主发起动态组队与同伴消息，**全程走 Merak 原有五阶段工具授权与审批流**：

```java
ToolRegistry coordTools = new ToolRegistry();
DynamicTeamCoordinator.registerTeamTools(coordTools, engine, coordinator, 0);
// 自动注册三个版本化工具：
// - team.spawn_topology@1  (scope: team.spawn, 可通过 policy.requireApprovalOnSpawn 开启人工审批)
// - peer.send@1            (scope: team.peer, 强校验 peerRoutes ACL 与 Schema)
// - peer.poll@1            (scope: team.peer, 只读可重放)
```

模型只需返回：

```json
{
  "tool": "team.spawn_topology",
  "version": "1",
  "arguments": {
    "topologyId": "dynamic-investigation",
    "pattern": "PARALLEL_FANOUT_JOIN",
    "members": [
      { "alias": "db",  "roleId": "researcher",  "goal": "排查慢查询日志", "budgetTokens": 1500 },
      { "alias": "net", "roleId": "researcher",  "goal": "排查网关丢包",   "budgetTokens": 1500 },
      { "alias": "sum", "roleId": "synthesizer", "goal": "汇总根因报告",   "dependsOn": ["db", "net"], "budgetTokens": 2000 }
    ]
  }
}
```

---

## 5. 安全防线与边界保证

- **环依赖拦截**：`TeamTopologySpec` 构造期执行 Kahn 拓扑排序，任何循环依赖立即抛出 `IllegalArgumentException`。
- **超预算回滚**：若第 3 个成员申请预算超出剩余团队余额，前面 2 个成员已预留的 `BudgetSlice` 自动原子回滚，零预算泄漏。
- **幂等结算**：对同一个 `sliceId` 重复调用 `settle(...)` 不会双倍返还预算。
- **同伴信箱持久化**：可通过 `Values snap = mailbox.snapshot()` 落盘并在崩溃后用 `PeerMailbox.restore(policy, snap)` 精确恢复未读队列与序列号。

[← 上一章：01 命名会话持久恢复与 RESUME 续聊](01-durable-named-sessions-and-resume.md) · [下一章：03 Agent Kit 完整实战 →](03-agent-kit-workspace-compaction-skills-hooks.md)

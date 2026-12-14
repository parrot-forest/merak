# 01 命名会话持久恢复与 `RESUME` 跨轮续聊

> **适用模块**：`io.github.actoragentgraph:merak-runtime-core`（包 `merak.agent`）  
> **参考测试**：[DurableNamedAgentSessionTest.java](../../modules/runtime-conformance/src/test/java/merak/agent/DurableNamedAgentSessionTest.java)

---

## 1. 解决什么问题？

在旧版 Merak 中，多 Agent 共享父图使用 `AgentJobs.graph(definition, sessionName)` 时存在两个限制：
1. **只能内存运行**：初始化任务为了防重名被标为 `Recovery.NONE`，JDBC 持久准入会直接拒绝，进程强杀后无法接管恢复。
2. **关闭后无法带记忆续聊**：一轮审校打回后，原作者只能开一个全新的会话名（如 `author_r2`），丢失上一轮完整对话窗口。

Merak 2.0 在 **100% 保持 `AgentJobs.graph(def, name)` 既有行为不变** 的前提下，新增了 `AgentSessionOptions`、`AgentJobs.durableGraph(...)` 与 `AgentJobs.resumableGraph(...)`，彻底补齐这两个短板。

---

## 2. 三种命名会话模式对照

| 工厂方法 | `AgentSessionOptions.Mode` | 初始化恢复合同 | 适用场景 |
| --- | --- | --- | --- |
| `AgentJobs.graph(def, name)` | `EPHEMERAL_NAMED` | `Recovery.NONE` | 轻量纯内存多 Agent，严格禁止重名 |
| `AgentJobs.durableGraph(def, name)` | `DURABLE_NAMED` | `Recovery.REPLAY_SAFE` | **生产推荐**：支持 JDBC 持久化、暂停/强杀后跨引擎幂等接管 |
| `AgentJobs.resumableGraph(def, name)` | `RESUME_NAMED` | `Recovery.REPLAY_SAFE` | 重开同一运行内已 `FINISHED` 的命名会话，递增 `epoch` 并保留历史窗口 |

---

## 3. 核心工作原理：伴随元数据键与幂等所有权

为了不破坏原有 `AgentSessionState`（`FORMAT_VERSION = 7`）的严格字段校验，持久命名会话在**同一 `TaskStateAccess` JDBC 事务通道**中维护两个伴随键：

- `merak.agent.session.meta.v1.<name>`：记录 `{ ownerNodePath, contractHash, epoch, status, cumulativeTokens, cumulativeCostMicros }`
- `merak.agent.session.window.v1.<name>`：会话 `FINISH` 时原子保存包含最终 `ASSISTANT` 输出的完整 `AgentWindow`

```mermaid
stateDiagram-v2
    [*] --> ACTIVE_E1 : 首次初始化 CAS(rev 0→1)<br/>绑定 ownerNodePath + contractHash
    ACTIVE_E1 --> ACTIVE_E1 : 同 ownerNodePath 崩溃重启<br/>幂等重入 (REPLAY_SAFE)
    ACTIVE_E1 --> REJECTED : 不同节点未带 RESUME 冲突<br/>调用模型前立即失败
    ACTIVE_E1 --> FINISHED_E1 : finish 节点原子落盘<br/>保存 window + 累加用量
    FINISHED_E1 --> ACTIVE_E2 : resumableGraph (contractHash 匹配)<br/>epoch++ + 恢复历史窗口 + 切换 owner
    FINISHED_E1 --> REJECTED : contractHash 不匹配 / 并发冲突
```

---

## 4. 实战一：多 Agent 团队 JDBC 崩溃接管恢复

要让多 Agent 团队通过持久准入并支持跨引擎接管，只需三步：
1. 模型与有副作用工具实现 `ReconcilingModelClient` / `ReconcilingToolClient`；
2. 子 Agent 使用 `AgentJobs.durableGraph(def, "planner")` / `AgentJobs.durableGraph(def, "writer")`；
3. 将父图发布到 `GraphRegistry`，通过 `engine.submitDurable(...)` 提交；故障后在新引擎调用 `engine.resume(runId)`。

```java
// 1. 构造持久命名子 Agent 扇出定义
FanOutDefinition plannerChild = new FanOutDefinition(
        "planner",
        AgentJobs.durableGraph(plannerDef, "planner")
                .withOutputMapping(Map.of("agent",
                        ValueBinding.required(ValueReference.result("agent.result", "agent")))),
        new FanOutLimits(1, 2, 12, 1, 65536, 65536),
        FanOutDefinition.FailurePolicy.FAIL_FAST,
        FanOutDefinition.ResultMode.SINGLE_CHILD);

FanOutDefinition writerChild = new FanOutDefinition(
        "writer",
        AgentJobs.durableGraph(writerDef, "writer")
                .withOutputMapping(Map.of("agent",
                        ValueBinding.required(ValueReference.result("agent.result", "agent")))),
        new FanOutLimits(1, 2, 12, 1, 65536, 65536),
        FanOutDefinition.FailurePolicy.FAIL_FAST,
        FanOutDefinition.ResultMode.SINGLE_CHILD);

// 2. 发布团队父图并通过 JDBC 持久运行
GraphRegistry graphs = new GraphRegistry();
graphs.publish("durable.team", "1", "handlers.1", teamGraph, null);

try (JdbcRunStore store = new JdbcRunStore(dataSource)) {
    UUID runId;
    try (MerakEngine engine1 = MerakEngine.createAndStart(
            MerakConfigurator.builder()
                    .extensions(new ExtensionRegistry())
                    .durability(DurabilityOptions.using(store, graphs))
                    .build())) {
        JobHandle handle = engine1.submitDurable(
                MerakJob.published("team-job", graphs.resolveVersion("durable.team", "1")))
                .toCompletableFuture().join();
        runId = handle.id();
        // 模拟运行中途暂停/节点下线
        engine1.suspend(runId).toCompletableFuture().join();
    }

    // 3. 新进程 / 新引擎从 JDBC 无缝接管：已完成的 planner 绝不会重跑！
    try (MerakEngine engine2 = MerakEngine.createAndStart(
            MerakConfigurator.builder()
                    .extensions(new ExtensionRegistry())
                    .durability(DurabilityOptions.using(store, graphs))
                    .build())) {
        JobHandle resumed = engine2.resume(runId).toCompletableFuture().join();
        MerakJobResult result = resumed.await();
        // 读取各命名会话用量与元数据
        AgentUsage writerUsage = AgentEvent.latestUsage(resumed, "writer").orElseThrow();
        Values writerMeta = AgentEvent.latestSessionMetadata(resumed, "writer").orElseThrow();
    }
}
```

---

## 5. 实战二：审校打回后带原记忆 `RESUME` 续聊

第一轮用 `AgentSessionOptions.durable("author")` 写初稿；第二轮用 `AgentSessionOptions.resume("author")` 续聊：

```java
FanOutDefinition round1 = buildChild(writerDef, AgentSessionOptions.durable("author"), "epoch1");
FanOutDefinition round2 = buildChild(writerDef, AgentSessionOptions.resume("author"),  "epoch2");

// 在 round2 执行时：
// 1. writerDef.modelClient() 收到的 ModelRequest.context() 中自动包含 round1 的 ASSISTANT 输出！
// 2. 宿主固定的 SYSTEM 指令仍锁定在索引 0，不可被篡改。
// 3. AgentEvent.latestSessionMetadata(handle, "author") 中：
//    - epoch == 2
//    - cumulativeTokens == round1 + round2 总计
//    - cumulativeCostMicros == round1 + round2 总计
```

---

## 6. 常见错误与排错速查

| 异常信息 | 原因 | 解决方案 |
| --- | --- | --- |
| `Agent session name has already been used in this run` | 同一 `runId` 内不同节点复用了同名 `durableGraph` 且未启用 `RESUME`，或目标会话仍处于 `ACTIVE` | 若需并发独立实例，使用不同 `sessionName`；若需串行续聊，确保前驱已 `FINISH` 且下游使用 `AgentJobs.resumableGraph` |
| `Durable named session contract mismatch` | `RESUME` 时传入的 `AgentDefinition`（模型/工具/契约哈希）与创建 epoch 1 时不一致 | `RESUME` 必须使用同一契约版本的 `AgentDefinition` |
| 持久准入拒绝普通命名图 | 调用了旧版 `AgentJobs.graph(def, name)`（`Recovery.NONE`） | 改用 `AgentJobs.durableGraph(def, name)` |

[下一章：02 动态多 Agent 团队、预算切分与同伴协作 →](02-dynamic-multi-agent-teams.md)

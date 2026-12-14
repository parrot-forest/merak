# 03 Agent Kit：Workspace、沙箱、会话树压缩、Skills、Hooks 与动态蓝图

> **适用模块**：`io.github.actoragentgraph:merak-adapter-agent-kit`  
> **参考测试**：[AgentKitComprehensiveTest.java](../../adapters/agent-kit/src/test/java/merak/agent/kit/AgentKitComprehensiveTest.java)

本章介绍如何用 `merak-adapter-agent-kit` 为 Merak 装上对标 Pi / Claude Agent SDK 的完整第一层能力——**同时绝不把控制循环交给外部 SDK，也绝不绕开 Merak 的授权与预算账本**。

---

## 1. Workspace 编码工具包与双沙箱（`merak.agent.kit.workspace`）

### 1.1 内置 6 大版本化工具与效果合同

| 工具 `TaskReference` | `Effect` | `Recovery` | Required Scope | 安全与对账机制 |
| --- | --- | --- | --- | --- |
| `fs.read@1` | `READ_ONLY` | `REPLAY_SAFE` | `fs.read` | 行区间分页读取 + 文件大小上限 + 返回 `sha256` |
| `fs.glob@1` | `READ_ONLY` | `REPLAY_SAFE` | `fs.read` | 目录遍历 + 结果条数上限 |
| `fs.grep@1` | `READ_ONLY` | `REPLAY_SAFE` | `fs.read` | 正则检索 + 匹配数上限 + 跳过超大文件 |
| `fs.write@1` | `WRITE` | `RECONCILE` | `fs.write` | `ReconcilingToolClient` 按 `operationKey` 幂等对账 + 可选 `expectedSha256` 乐观锁 |
| `fs.edit@1` | `WRITE` | `RECONCILE` | `fs.write` | 唯一精确匹配替换（多处匹配拒绝防误改）+ `operationKey` 幂等对账 |
| `shell.bash@1` | `WRITE` | `NONE` | `shell.exec` | 默认开启人工审批 + 命令黑白名单 + 输出字节截断 + 超时强杀进程 |

### 1.2 本地路径越狱沙箱 vs Docker 容器沙箱

```java
WorkspacePolicy policy = WorkspacePolicy.builder()
        .maxReadBytes(512 * 1024)
        .maxWriteBytes(512 * 1024)
        .commandTimeout(Duration.ofSeconds(15))
        .maxCommandOutputBytes(64 * 1024)
        .requireApprovalForWrite(false)
        .requireApprovalForShell(true)        // 生产强烈建议开启 shell 审批！
        .allowedCommandPrefixes(Set.of("mvn", "git status", "ls", "cat"))
        .build();

// 方式 A：本地规范路径越狱沙箱（拦截 ../ 穿越、绝对路径与符号链接逃逸）
WorkspaceSandbox localSandbox = new LocalDirectorySandbox(Path.of("./workspace"), policy);

// 方式 B：Docker 硬隔离容器沙箱（--network=none --read-only --pids-limit=128 --memory=512m）
WorkspaceSandbox dockerSandbox = new DockerCommandSandbox(
        Path.of("./workspace"), policy, "eclipse-temurin:21-alpine", "512m", "1.0", true, true);

// 一键注册进标准 Merak ToolRegistry
ToolRegistry registry = new ToolRegistry();
WorkspaceToolkit.registerAll(registry, localSandbox, policy);
```

---

## 2. 无损可分支 JSONL 会话树与上下文压缩（`merak.agent.kit.session`）

Merak 原核 `AgentWindow` 超出窗口时会丢弃旧消息。`SessionTreeStore` + `ContextCompactor` 借鉴 Pi 的会话树设计，做到 **“压缩但不删原文，随时可回溯分叉”**：

```java
// 1. 持久化到 JSONL 的无损树状会话存储
SessionTreeStore tree = new SessionTreeStore(Path.of("./sessions/run-42.jsonl"));

// 2. 包装 ModelClient：当消息数 > 24 时自动保留 SYSTEM(index 0) + 摘要 + 最近 8 条
ModelClient compactingModel = ContextCompactor.wrap(
        rawModelClient,
        tree,
        ContextCompactor.deterministic(200), // 也可传入基于轻量模型的自定义摘要器
        24,                                  // 触发压缩阈值
        8                                    // 压缩后保留最近原文条数
);

// 3. 随时从任意历史 entryId 分叉探索另一条方案，原分支完整保留！
tree.fork(earlierEntryId);
List<AgentMessage> branchContext = tree.activeContext(tree.currentLeafId());
```

**不变式保证**：宿主固定 `SYSTEM` 指令永远锁定在索引 0，绝不会被摘要替换或覆盖。

---

## 3. `SKILL.md` 渐进式披露技能目录（`merak.agent.kit.skills`）

避免把几十个长技能文档一次性塞爆上下文：

```java
SkillRegistry skills = new SkillRegistry().scanDirectory(Path.of("./skills"));
skills.registerLoadTool(registry); // 注册只读工具 skill.load@1 (scope: skills.read)

// 仅把极简索引注入系统提示词，模型按需调用 skill.load@1 读取正文
String systemPrompt = "你是高级工程助手。\n" + skills.catalogPrompt();
```

每个技能目录放一份标准 `SKILL.md`：

```markdown
---
name: java-refactor
description: Java 17 安全重构与回归验证清单
---
# 重构步骤
1. 先运行现有单元测试建立基线...
```

---

## 4. 生命周期 Hooks（`merak.agent.kit.hooks`）

提供 Claude Agent SDK 风格的 `beforeTurn` / `afterModel` / `beforeTool` / `afterTool` 拦截器；Hooks 可以做审计打点或返回 `HookOutcome.deny(reason)` 拒绝调用，但**永远不能绕过 Merak 的权限或预算检查**：

```java
AgentHook auditAndGuard = new AgentHook() {
    @Override
    public HookOutcome beforeTool(ToolCall call, AgentCallContext ctx) {
        if ("DROP TABLE".equalsIgnoreCase(String.valueOf(call.arguments().get("sql").orElse("")))) {
            return HookOutcome.deny("Destructive SQL blocked by hook");
        }
        return HookOutcome.allow();
    }

    @Override
    public void afterTool(ToolCall call, Values result, AgentCallContext ctx) {
        logger.info("Tool {} completed cleanly", call.tool());
    }
};

ModelClient guardedModel = HookedAgentAdapters.wrapModel(compactingModel, List.of(auditAndGuard));
ToolClient guardedTool   = HookedAgentAdapters.wrapTool(rawToolClient, List.of(auditAndGuard));
```

---

## 5. 模型自主选择执行拓扑蓝图（`merak.agent.kit.topology`）

通过 `WorkflowBlueprintRegistry.registerBlueprintTool(registry, engine, coordinator)` 注册 `workflow.select_topology@1`，让模型按任务复杂度在运行期自由切换三种预审拓扑：

- `PLAN_AND_EXECUTE`：规划员 → 执行员串行交接；
- `PARALLEL_EXPLORE_MERGE`：按模型给出的 `branches` 列表（1–16 路）并行探索并汇总；
- `CODE_TEST_FIX`：编码员 ↔ 测试员多轮循环，第 2 轮起自动 `RESUME` 编码员会话带原记忆修复失败用例。

[← 上一章：02 动态多 Agent 团队](02-dynamic-multi-agent-teams.md) · [下一章：04 MCP 工具冻结与漂移拦截 →](04-mcp-adapter-frozen-schema-and-drift.md)

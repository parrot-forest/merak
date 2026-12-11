# Merak × parrot-scheme-jvm 双向集成架构与技术设计方案

- **所属仓库**：`parrot-forest/merak`（作者：`zshuo336`）
- **目标版本**：Merak `2.0.0-SNAPSHOT`（Java 17）× `parrot-scheme-jvm` `0.2.8`（Java 11+）
- **核心前提**：**零侵入 `parrot-scheme-jvm`**——所有集成代码均位于 `merak` 仓库内部，单向依赖 `parrot.lang.scheme:parrot-scheme-jvm`。
- **延伸阅读**：
  - 跨 Parrot 多语言联邦（Rust / JVM / Scheme / Merak / Merak-FSM / Erlang / Python 七方互操作）完整方案见 [PARROT-POLYGLOT-INTEGRATION-DESIGN.md](PARROT-POLYGLOT-INTEGRATION-DESIGN.md)。
  - Scheme 同像性配置、Wire `+datum` 双协议及远程程序受限执行（L0–L3 分级安全 + Engine 指令/原语白名单强保护）见 [SCHEME-DATA-AND-CONFIG-DESIGN.md](SCHEME-DATA-AND-CONFIG-DESIGN.md)。

---

## 1. 可行性结论与依赖边界

| 需求 | 是否可行 | 实现方式 | 是否需要改 `parrot-scheme-jvm` |
|---|---|---|---|
| **纯 Scheme 调用 Merak**（作为 Scheme 库） | **完全可行** | 通过 `parrot.lang.scheme.NativeLibrary` 导出 `(merak)` / `(merak agent)` 库 | **不需要** |
| **Merak 节点/Agent 逻辑用 Scheme 实现** | **完全可行** | 在 `merak` 侧提供 `SchemeTask` / `SchemeTaskNode` / `SchemeToolClient` 适配器，内部持有受控 `Engine` | **不需要** |
| **Scheme → Merak → Scheme 双向嵌套互调** | **完全可行** | 通过 `NativeLibrary.Function.asynchronous`（`PendingToken` 挂起）+ 独立子 `Engine` 工作线程隔离，避开 `IN_CALL` 重入限制 | **不需要** |

### 单向依赖拓扑

```mermaid
flowchart LR
    PSJ["parrot-scheme-jvm (core)<br/>Engine / NativeLibrary / Value / ResourceLimits"]
    MRC["merak-runtime-core<br/>TaskNode / Task / AgentDefinition / ToolClient"]
    MS["merak-adapter-scheme (新增模块)<br/>MerakSchemeLibrary + SchemeTask + SchemeToolClient + Launcher"]
    App["业务应用 / 纯 Scheme 脚本"]

    MS -->|"单向依赖"| PSJ
    MS -->|"单向依赖"| MRC
    App --> MS
```

> `parrot-scheme-jvm` 保持零 Merak 依赖；`merak-runtime-core` 保持零 Scheme 依赖；所有桥接逻辑完全收敛在新增可选模块 `adapters/scheme` 中。

---

## 2. 模块规划（`merak/adapters/scheme`）

在 `merak/adapters/` 下新增独立 Maven 模块：

- **路径**：`merak/adapters/scheme`
- **Maven 坐标**：`io.github.actoragentgraph:merak-adapter-scheme:2.0.0-SNAPSHOT`
- **Java 包名**：`merak.scheme`
- **依赖**：
  - `io.github.actoragentgraph:merak-runtime-core`
  - `parrot.lang.scheme:parrot-scheme-jvm:0.2.8`
  - 可选：`merak-runtime-executor` / `merak-dispatch-virtual`（用于测试与默认图执行）

### 核心类职责划分

| 类名 | 职责 |
|---|---|
| `MerakSchemeLibrary` | 构造 `NativeLibrary("merak", [1], functions)`，把 Merak 图构建、运行、Agent 调用暴露给 Scheme |
| `MerakHandleRegistry` | 类似 `CapabilityRegistry`，用不透明 `Value.HostReference` 封装 `MerakGraph` / `JobHandle` / `AgentSession`，防止 Scheme 伪造或越权访问 |
| `SchemeValueCodec` | `Value`（R6RS Datum / Alist / Bytevector / Number / String / Boolean）与 Merak `Values` / `Map<String, Object>` / JSON 双向无损转换 |
| `SchemeTask` / `SchemeTaskNode` | 实现 Merak `Task` / `AbstractTaskNode`，将节点执行逻辑委托给 Scheme 函数 `(execute-node ctx inputs)` |
| `SchemeToolClient` | 实现 Merak `ToolClient`，允许 `AgentController` 把 Scheme 脚本作为受控 Tool 调用（天然继承 Merak 的 Schema 校验、审批与预算控制） |
| `SchemeExecutionPool` | 管理嵌套 Scheme `Engine` 的执行线程池（JDK 21 虚拟线程 / JDK 17 有界线程池）与 `CompiledProgram` 字节码缓存，确保 Share-Nothing 隔离 |
| `MerakSchemeLauncher` | 轻量零 Java CLI 启动器：自动注入 `(merak)`（及可选 `(merak fsm)`）`NativeLibrary`，直接运行纯 `.ss` 入口脚本 |

---

## 3. 方向一：纯 Scheme 调用 Merak（`(import (merak))`）

### 3.1 暴露为标准 Scheme 库

利用 `parrot-scheme-jvm` 原生 `NativeLibrary` API：

```java
NativeLibrary merakLib = new NativeLibrary(
    "merak",
    List.of(BigInteger.ONE),
    Map.of(
        "merak-graph-builder",  ...,
        "merak-add-scheme-node", ...,
        "merak-add-edge",       ...,
        "merak-graph-run",      NativeLibrary.Function.asynchronous(2, 3, ...),
        "merak-agent-invoke",   NativeLibrary.Function.asynchronous(2, 3, ...)
    )
);
```

### 3.2 `(merak)` 原语清单

| Scheme 原语 | 类型 | 参数与返回值 | 说明 |
|---|---|---|---|
| `(merak-graph-builder name)` | 同步 | `name: string` → `graph-builder-handle` | 创建任务图构建器 |
| `(merak-add-node builder id ref-or-source)` | 同步 | `builder, id: string, node-spec` → `builder` | 添加节点（支持已注册 Java 节点 ID 或 Scheme 节点源码/文件路径） |
| `(merak-add-edge builder from to)` | 同步 | `builder, from: string, to: string` → `builder` | 添加有向边 |
| `(merak-build-graph builder)` | 同步 | `builder` → `graph-handle` | 校验并构建不可变图定义 |
| `(merak-graph-run graph inputs [timeout-ms])` | **异步** | `graph, inputs: alist, [timeout-ms]` → `result: alist` | 挂起当前 Scheme Fiber，异步执行 Merak 图并返回输出 |
| `(merak-agent-lookup name)` | 同步 | `name: string` → `agent-handle` | 按名称查找宿主注册的 Merak Agent |
| `(merak-agent-invoke agent input [timeout-ms])` | **异步** | `agent, input: alist/string, [timeout-ms]` → `result: alist` | 异步调用 Merak Agent，返回结构化结果与 usage |

### 3.3 纯 Scheme 调用示例

```scheme
(import (rnrs)
        (merak))

(let* ((b (merak-graph-builder "order-pipeline"))
       (b (merak-add-node b "validate" '((type . scheme-file) (path . "nodes/validate.ss"))))
       (b (merak-add-node b "enrich"   '((type . java-node)   (ref  . "java-user-enricher"))))
       (b (merak-add-node b "price"    '((type . scheme-file) (path . "nodes/price.ss"))))
       (b (merak-add-edge b "validate" "enrich"))
       (b (merak-add-edge b "enrich"   "price"))
       (g (merak-build-graph b))
       (res (merak-graph-run g '((order-id . "ORD-1001") (amount . 200)) 5000)))
  (display res)
  (newline))
```

---

## 4. 方向二：用 Scheme 实现 Merak 节点与 Agent 逻辑

### 4.1 两种核心嵌入点

1. **Task / TaskNode 级（`SchemeTask` / `SchemeTaskNode`）**：
   - 在 `executeTaskPipeline(MerakTaskContext ctx)` 中，将 `TaskInputs` 与只读 `MerakTaskContext` 摘要通过 `SchemeValueCodec` 转为 Scheme `Value`；
   - 在受控 `Engine` 中调用节点脚本导出的 `(execute-node ctx inputs)`；
   - 将返回的 Scheme Alist / Datum 转为 `TaskOutput` 写回下游边。
2. **Agent Tool 级（`SchemeToolClient`）**：
   - 实现 Merak 的 `ToolClient` 接口，注册进 `ToolRegistry`；
   - `AgentController` 像调用普通 Java Tool 一样调用 Scheme 工具，**自动复用 Merak 现有的 JSON Schema 校验、审批门控（`AgentApproval`）、重试恢复（`ReconcilingToolClient`）与 Token/调用预算限制**。

### 4.2 Scheme 节点脚本契约（`nodes/price.ss`）

```scheme
(import (rnrs))

;; Merak SchemeTask 统一入口约定：
;;   ctx    : alist，包含 node-id / job-id / attempt 等只读上下文
;;   inputs : alist，来自上游节点的合并输入
;; 返回值：alist，写入当前节点的 TaskOutput
(define (execute-node ctx inputs)
  (let* ((amount (cdr (assoc 'amount inputs)))
         (vip?   (cdr (assoc 'vip inputs)))
         (final  (if vip? (* amount 0.9) amount)))
    `((status . "ok")
      (final-amount . ,final))))
```

---

## 5. 关键技术细节与陷阱规避

### 5.1 避开 `NativeLibrary.IN_CALL` 重入限制（核心！）

`parrot-scheme-jvm` 的 `NativeLibrary` 明确禁止在同步 `NativeLibrary.Body` 回调内于同一线程重入 `Engine.evaluate`（会触发 `NativeLibrary.checkEntry()` 抛出重入异常）。

当发生 **Scheme 脚本 → `(merak-graph-run ...)` → Merak 调度 `SchemeTaskNode` → 执行节点 Scheme 代码** 的双向嵌套调用时，必须采用以下设计：

```mermaid
sequenceDiagram
    participant Outer as 外层 Scheme Fiber (Thread A)
    participant NL as MerakSchemeLibrary (AsyncBody)
    participant Merak as Merak 图调度器 (Worker Pool)
    participant Inner as 节点独立 Scheme Engine (Thread B)

    Outer->>NL: (merak-graph-run g inputs 5000)
    NL-->>Outer: HostOutcome.suspend(PendingToken) [退出 IN_CALL 边界]
    NL->>Merak: 提交异步图执行
    Merak->>Inner: 在独立工作线程启动独立 Engine 执行 execute-node
    Inner-->>Merak: 返回 TaskOutput
    Merak-->>NL: CompletableFuture 完成
    NL->>Outer: PendingToken.complete(resultValue) [恢复外层 Fiber]
```

**三项硬约束**：
1. 所有可能触发子节点的原语（`merak-graph-run`、`merak-agent-invoke`）**必须使用 `NativeLibrary.Function.asynchronous`**，绝不在同步 `Body` 中阻塞等待。
2. 每个 `SchemeTaskNode` 使用**独立的 `Engine` 实例**（通过 `Engine.compile` 缓存复用 `CompiledProgram` 字节码，避免重复解析），严格遵循 Share-Nothing 隔离。
3. 嵌套深度受控：在 `MerakTaskContext` 中传递 `schemeDepth`（默认上限 `8`），防止 Scheme → Merak → Scheme 无限递归。

### 5.2 数据编解码规范（`SchemeValueCodec`）

| Scheme 类型 | Merak `Values` / Java 类型 | 说明 |
|---|---|---|
| `string` | `String` | UTF-8 |
| `boolean` | `Boolean` | `#t` / `#f` |
| 精确整数 / 浮点数 | `Long` / `BigInteger` / `Double` | 精确整数优先映射 `Long`，超 64 位转 `BigInteger` |
| `bytevector` | `byte[]` | 二进制零编码损耗 |
| Alist `((k . v) ...)` | `Map<String, Object>` | 键支持 `symbol` 或 `string` |
| Proper List / Vector | `List<Object>` | 递归转换，深度上限 64 |
| `'null` / `#f`（可选） | `null` | 显式约定，避免歧义 |

### 5.3 安全边界与资源预算

- **指令与内存预算**：每个 `SchemeTaskNode` 强制绑定 `ResourceLimits`（默认单次节点执行指令预算 `10_000_000`，堆分配/输出字节有界），并联动 Merak 的节点超时取消信号（`CancellationCapability` → `Engine.cancel()`）。
- **无隐式宿主权限**：`SchemeTaskNode` 默认不授予文件/网络写权限；需要外部能力时必须通过 Merak `ToolClient` 或显式注册的 `NativeLibrary` 授予。

---

## 6. 零 Java 启动体验（`MerakSchemeLauncher`）

因为 `parrot-scheme-jvm` 的默认 CLI 不自动扫描第三方库，本模块提供一个 ~80 行的 `MerakSchemeLauncher`：

```bash
# 直接用纯 Scheme 启动并运行 Merak 任务图（可同时挂载 merak-fsm 库）
merak-scheme --entry my-app/main.ss --config merak.conf
```

它负责：加载 HOCON/Java 节点注册表 → 构造 `MerakSchemeLibrary` → 传入 `new Engine(io, libSources, List.of(merakLib), limits)` → 执行 `main.ss`。

---

## 7. 分阶段实施路线

1. **M1（基础编解码与节点执行）**：创建 `adapters/scheme`，实现 `SchemeValueCodec`、`SchemeExecutionPool`、`SchemeTask` / `SchemeTaskNode` 与单元测试。
2. **M2（Scheme 库与异步图调用）**：实现 `MerakHandleRegistry`、`MerakSchemeLibrary`（`NativeLibrary.Function.asynchronous`），验证 `Scheme → Merak → Scheme` 嵌套闭环与 `IN_CALL` 隔离测试。
3. **M3（Agent Tool 集成与零 Java 启动器）**：实现 `SchemeToolClient`、`MerakSchemeLauncher` 及端到端示例。

# 全生态双向互调实战指南：Scheme（宿主 & 执行逻辑）× Actor × Merak × Merak-FSM × Parrot

> **适用范围**：`merak`、`merak-fsm`、`parrot-scheme-jvm`、`parrot` 四仓协同场景  
> **配套一键可运行代码**：[examples/agent-cluster/SchemeEcosystemInteropDemo.java](../examples/agent-cluster/src/main/java/example/agentcluster/SchemeEcosystemInteropDemo.java)

---

## 1. 全景互调能力矩阵

整个生态中，**Scheme 既是宿主编排语言（控制面），也是组件内部执行逻辑语言（数据/业务面），还是跨进程/跨语言的数据交换与配置格式（同像性）**。各组件之间全部支持双向互调：

| 调用方 ↓ \ 被调用方 → | **Java / JVM 业务** | **Akka Typed Actor（Scheme / Java）** | **Merak（DAG & Agent）** | **Merak-FSM（状态机）** | **Parrot 远端（Python / Erlang / Rust）** |
|---|---|---|---|---|---|
| **Scheme 作为宿主脚本** | 注入 `NativeLibrary` 或注册 `java-node` | `SchemeActorLauncher` 启动纯 Scheme Actor 系统（`(parrot actor)`） | `(import (merak))` 建图、执行 DAG、调用 Agent | `(import (merak fsm))` 定义状态机、创建实例、`fsm-fire` | 通过 `(parrot actor)` / Parrot Gateway 发 JSON 或 `+datum` 请求 |
| **Actor（Scheme / Java）** | `actor-lookup` → Java Actor；Java 调 `schemeSystem.ask` | `actor-spawn` / `actor-tell` / `actor-ask` 双向互调 | Actor 调 `MerakRuntimeHolder` 或 `/user/merak-graph`、`/user/merak-agent` | Actor 调 `FsmEngineRegistry` 或 `/user/merak-fsm` | 经 `SchemeGatewayBridge` 双向路由到 Python / Erlang / Rust |
| **Merak（DAG 节点 / Agent 工具）** | 普通 Java `Task` / `ToolClient` | 节点或工具内调用 Actor `ask` / `tell` | 子图 `FanOut`、`Loop`、`AgentJobs.durableGraph`、动态团队 | 节点/工具内直接调用 `StateMachineEngine.fire` 或经 Parrot 调 `/user/merak-fsm` | `ParrotOutboundTools` / `RemoteTaskClient`（`python.*`/`erlang.*`/`scheme.*`） |
| **Merak-FSM（Guard / Action）** | Java `ActionHandler` / `ConditionEvaluator` | Action 内异步通知 Actor | Action 内触发异步 Merak 工作流 | `SchemeActionHandler` / `SchemeConditionEvaluator` 在独立子 VM 执行 | 通过 `/user/merak-fsm` 暴露双协议（JSON / `+datum`）给任意语言 |
| **Python / Erlang / Rust（Parrot）** | 经 Parrot Wire 1.0 调 JVM 组件 | 经 Parrot Gateway 调 Scheme Actor | 调 `/user/merak-graph`、`/user/merak-agent`、`/user/merak-eval` | 调 `/user/merak-fsm` 触发状态转换与查询 | Parrot Mesh 跨语言对等通信 |

---

## 2. 总体架构与 Share-Nothing 隔离边界

```mermaid
flowchart TB
    subgraph Host["模式 1：Scheme 作为宿主编排语言（零 Java 或轻量引导壳）"]
        SH["host-orchestrator.ss<br/>(import (rnrs) (parrot actor) (merak) (merak fsm))"]
    end

    subgraph Runtime["JVM 内多引擎协同层（各自独立 VM / 线程边界）"]
        ACT["Akka Typed Actor System<br/>Scheme Actor (独立 VM) ⇄ Java Actor"]
        DAG["Merak Engine（任务图 & Agent）<br/>• Java 节点 / Agent<br/>• SchemeTask (独立子 VM)<br/>• SchemeToolClient (独立子 VM)"]
        FSM["Merak-FSM Engine（状态机）<br/>• Java Guard/Action<br/>• SchemeConditionEvaluator (独立子 VM)<br/>• SchemeActionHandler (独立子 VM)"]
    end

    subgraph Security["同像性数据层 & 远程受限求值"]
        CFG["L0 .sexp 纯数据配置 / L1 .ss 可计算 DSL<br/>SchemeGraphConfigLoader / SchemeFsmConfigLoader"]
        EVAL["/user/merak-eval（MerakEvalComponent）<br/>EngineSecurityPolicy 字节码白名单 + 指令预算"]
    end

    subgraph Polyglot["Parrot Wire 1.0 联邦（JSON & +datum 双协议）"]
        PY["Python / Ray 组件"]
        ERL["Erlang / BEAM 组件"]
        RS["Rust 原生组件"]
    end

    SH --> ACT
    SH --> DAG
    SH --> FSM
    ACT <--> DAG
    DAG <--> FSM
    CFG --> DAG
    CFG --> FSM
    Runtime <--> EVAL
    Runtime <--> Polyglot
```

> **核心隔离铁律（切勿混淆）**：
> - **宿主 Scheme VM**（启动并编排系统的顶层脚本）与 **子执行 Scheme VM**（Actor 消息处理器、Merak `SchemeTask`、`SchemeToolClient`、Merak-FSM Guard/Action）**严格运行在不同 `Engine` 实例中，不共享可变内存或闭包**。
> - 组件间通信一律通过**不可变值（`Values` / S-Expr Datum / JSON）**传递，且 `merak-fsm` 的子 Scheme VM 明确禁止注入 `(merak fsm)` 写原语，从构造上杜绝同步重入死锁。
> - 详细原理与代码组织规范见 `parrot-scheme-jvm` 的 [01-architecture-and-principles.md](../../parrot-scheme-jvm/docs/actor-guide/01-architecture-and-principles.md)（如在同一工作区检出）及 [SCHEME-INTEGRATION-DESIGN.md](SCHEME-INTEGRATION-DESIGN.md)。

---

## 3. 模式 1：Scheme 作为宿主语言（编排 Actor / Merak / Merak-FSM）

### 3.1 纯 Scheme 同时编排 Merak DAG 与 Merak-FSM

一个纯 R6RS Scheme 脚本可同时 `(import (rnrs) (merak) (merak fsm))`：先用 Scheme 构建包含 **Scheme 节点 + Java 桥接节点** 的 Merak DAG，运行后直接驱动 Merak-FSM 进入下一状态：

```scheme
(import (rnrs) (merak) (merak fsm))

;; 1) 用 Scheme 构造混合 Merak DAG（既有 Scheme 节点，也有 Java 节点）
(define b (merak-graph-builder "scheme-hosted-order-dag"))
(merak-add-node b "scheme_pricer"
  "(define (execute-node ctx inputs)
     (let ((raw (cdr (assoc 'rawAmount inputs))))
       (list (cons 'finalAmount (- raw 20)))))")
(merak-add-node b "fsm_bridge" '((type . "java-node") (ref . "drive-order-fsm")))
(merak-add-edge b "scheme_pricer" "fsm_bridge")
(define g (merak-build-graph b))

;; 2) 执行 Merak DAG（内部异步挂起 Scheme 纤程，不阻塞线程）
(define dag-res (merak-graph-run g '((orderId . "ORD-900") (rawAmount . 200)) 10000))

;; 3) 同一宿主脚本直接查找 Merak-FSM 并触发 SHIP 状态转换（触发 Scheme Action）
(define m (fsm-lookup "order-fsm"))
(define ship-res (fsm-fire m "ORD-900" "ev-ship-900" "SHIP" '()))
```

- **零 Java CLI 引导壳**：
  - 纯 Scheme 驱动 Merak：`merak.scheme.MerakSchemeLauncher <entry.ss>`
  - 纯 Scheme 驱动 Merak-FSM：`merak.fsm.scheme.MerakFsmSchemeLauncher <entry.ss>`
  - 纯 Scheme 启动 Actor 系统：`parrot.lang.scheme.actor.launcher.SchemeActorLauncher`

---

## 4. 模式 2：Scheme 作为执行逻辑语言（4 类业务扩展点）

| 扩展点 | 所在引擎 | Scheme 入口函数约定 | 底层适配器 |
|---|---|---|---|
| **Actor 消息处理** | `parrot-scheme-jvm` | `(define (handle-message msg) ...)` | `SchemeEngineBehavior` / `SchemeActorLauncher` |
| **Merak DAG 节点逻辑** | `merak-adapter-scheme` | `(define (execute-node ctx inputs) '((k . v) ...))` | `SchemeTask` + `SchemeExecutionPool` |
| **Merak Agent 版本化工具** | `merak-adapter-scheme` | `(define (execute-tool call ctx) '((k . v) ...))` | `SchemeToolClient`（完整复用 5 阶段授权/审批/预算） |
| **Merak-FSM Guard & Action** | `merak-fsm-scheme` | Guard: `(define (evaluate-condition cond-meta ctx) #t/#f)`<br/>Action: `(define (execute-action action-meta ctx) '((k . v) ...))` | `SchemeConditionEvaluator` & `SchemeActionHandler` |

### 4.1 Merak Agent 调用版本化 Scheme 工具（`SchemeToolClient`）

```java
TaskReference taxToolRef = new TaskReference("scheme.tax.calc", "1");
String taxSchemeTool = """
    (define (execute-tool call ctx)
      (let* ((args (cdr (assoc 'arguments call)))
             (price (cdr (assoc 'price args))))
        (list (cons 'tax (/ (* price 15) 100))
              (cons 'currency "USD"))))
    """;
agentTools.register(
    taxDesc,
    new SchemeToolClient("tax-tool.ss", taxSchemeTool, merakHolder.schemePool()));
```

### 4.2 Merak-FSM 用 L0 `.sexp` 内联 Scheme Guard 与 Action（零外部代码求值）

```scheme
((id . "order-fsm")
 (states . ((CREATED . initial) (PAID . normal) (SHIPPED . final)))
 (transitions
  . (((from . CREATED)
      (to . PAID)
      (event . "PAY")
      (condition . ((type . "scheme-ast")
                    (ast . ((import (rnrs base) (rnrs lists))
                            (define (evaluate-condition cond-meta ctx)
                              (let ((amt (assq 'amount ctx)))
                                (and amt (> (cdr amt) 0))))))))
      (action . ((type . "scheme-ast")
                 (ast . ((import (rnrs base) (rnrs lists))
                         (define (execute-action action-meta ctx)
                           (list (cons 'paid-by (cdr (assq 'buyer ctx)))
                                 (cons 'charged (cdr (assq 'amount ctx))))))))))))))
```

---

## 5. 模式 3：多组件闭环互调（Scheme Actor ↔ Java Actor ↔ Merak ↔ Merak-FSM）

在 [SchemeEcosystemInteropDemo.java](../examples/agent-cluster/src/main/java/example/agentcluster/SchemeEcosystemInteropDemo.java) 中，你可以直接运行以下完整闭环：

```mermaid
sequenceDiagram
    participant Caller as 调用方
    participant SA as Scheme Actor<br/>(handle-message)
    participant JA as Java Bridge Actor<br/>(/user/java-merak-bridge)
    participant DAG as Merak DAG<br/>(scheme_pricer → fsm_bridge)
    participant FSM as Merak-FSM<br/>(order-fsm)

    Caller->>SA: ask("ORD-ACTOR-7")
    SA->>JA: (actor-ask bridge ...)
    JA->>DAG: runGraph(orderId="ORD-ACTOR-7", rawAmount=500)
    DAG->>DAG: scheme_pricer (SchemeTask): 500 - 20 = 480
    DAG->>FSM: fire("ORD-ACTOR-7", "PAY", amount=480)
    FSM->>FSM: Scheme Guard (> 480 0) → #t<br/>Scheme Action → 写入 paid-by/charged
    FSM-->>DAG: state = PAID
    DAG-->>JA: finalAmount=480, fsmState=PAID
    JA-->>SA: "MERAK_OK:480:PAID"
    SA-->>Caller: "scheme-actor[MERAK_OK:480:PAID]"
```

---

## 6. 模式 4：同像性数据配置与受限字节码白名单远程求值（L0–L3）

当需要通过网络传输 Scheme 配置或业务计算脚本到远端执行时，通过 `EngineSecurityPolicy` 分级硬保护：

| 级别 | 策略工厂 | 允许能力 | 拦截红线 |
|---|---|---|---|
| **L0** | `EngineSecurityPolicy.dataOnly()` | 仅 `Reader.readDatum` 纯数据解析（零 `eval`） | 禁止一切代码编译/求值 |
| **L1-EXPR / L1-PURE** | `EngineSecurityPolicy.restrictedPure()` | 纯函数计算、配置 DSL、精确有理数运算 | 禁用 IO/文件/网络库，字节码白名单 + 指令步数/超时强限制 |
| **L2** | `EngineSecurityPolicy.sandboxedService(...)` | 白名单业务库（如 `(merak)`、`(merak fsm)`） | 禁止未授权库与危险原语 |
| **L3** | `EngineSecurityPolicy.trustedHost()` | 本地受信宿主全量 R6RS | 仅限本地受控脚本 |

---

## 7. 全生态可运行示例总索引

| 场景类别 | 示例位置 | 运行方式 |
|---|---|---|
| **Merak Phase 1–4 + Scheme 全生态 5 合 1 演示** | [examples/agent-cluster/](../examples/agent-cluster/README.md) | `cd examples/agent-cluster && mvn test` 或 `mvn compile exec:java` |
| **Merak Scheme L0/L1 配置 DSL 与 `/user/merak-eval`** | [examples/scheme-config/](../examples/scheme-config/README.md) | 配合 `SchemeGraphConfigLoader` / `MerakEvalComponent` |
| **Parrot 多语言联邦（Java + Scheme + Python + Erlang）** | [examples/parrot-polyglot/](../examples/parrot-polyglot/README.md) | 跨语言黄金向量与组件脚本 |
| **Merak 核心图 / 动态演进 / 审批 / 真实小说多 Agent** | [examples/consumer/](../examples/consumer) & [examples/novelist/](../examples/novelist/README.md) | `mvn test` / 见各目录 README |
| **Merak-FSM Scheme 宿主 & L0/L1 配置** | `merak-fsm/examples/scheme/` | 见 `merak-fsm/examples/scheme/README.md` |
| **Scheme Actor 启动 & Java/Scheme Actor 双向互调** | `parrot-scheme-jvm/examples/actor/` | 见 `parrot-scheme-jvm/examples/actor/README.md` |
| **Scheme 分级安全策略 & 字节码白名单求值** | `parrot-scheme-jvm/examples/security/` | 见 `parrot-scheme-jvm/examples/security/README.md` |

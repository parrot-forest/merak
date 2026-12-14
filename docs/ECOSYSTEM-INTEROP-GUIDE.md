# 全生态双向互调实战指南：Java / Scheme（双宿主 & 双执行逻辑）× Actor × Merak × Merak-FSM × Parrot

> **适用范围**：`merak`、`merak-fsm`、`parrot-scheme-jvm`、`parrot` 四仓全量协同场景  
> **配套一键可运行代码**：
> - **Java 作宿主主代码全交叉演示（J1–J5）**：[JavaHostEcosystemInteropDemo.java](../examples/agent-cluster/src/main/java/example/agentcluster/JavaHostEcosystemInteropDemo.java)
> - **Scheme 作宿主 & 执行逻辑全闭环演示**：[SchemeEcosystemInteropDemo.java](../examples/agent-cluster/src/main/java/example/agentcluster/SchemeEcosystemInteropDemo.java)
> - **6 合 1 一键运行工程**：[examples/agent-cluster/README.md](../examples/agent-cluster/README.md)

---

## 1. 全景 6×6 双向互调矩阵

整个生态中，**Java** 与 **Scheme** 都可以同时扮演 **宿主编排语言（控制面）** 和 **组件内部执行逻辑语言（数据/业务面）**，并与 **Actor / Merak / Merak-FSM / Parrot（Python / Erlang / Rust）** 任意交叉组合：

| 调用方 ↓ \ 被调用方 → | **Java / JVM 业务** | **Akka Typed Actor（Java / Scheme）** | **Merak（DAG & Agent）** | **Merak-FSM（状态机）** | **Parrot 远端（Python / Erlang / Scheme / Rust）** |
|---|---|---|---|---|---|
| **Java 作为宿主主代码** | 直接调用 / Lambda / Spring Bean | `SchemeActorLauncher` 装配 Java Actor + Scheme Actor 双向互调（Demo J4） | `MerakEngine` 混编 Java 节点 + `SchemeTask` 节点 + 加载 L0/L1 Scheme DSL；Agent 混用 Java/Scheme/FSM 工具（Demo J1, J2） | `StateMachineBuilder` 类型安全 Enum 状态机混编 Java & Scheme Guard/Action，支持 Action 反向触发 Merak DAG（Demo J3） | `RemoteTaskTransport.Composite` + `RemoteTaskClient` 路由 `jvm.*`/`python.*`/`erlang.*`/`scheme.*` + `WRITE` 对账（Demo J5） |
| **Scheme 作为宿主脚本** | 注入 `NativeLibrary` 或注册 `java-node` | `SchemeActorLauncher` 启动纯 Scheme Actor 系统（`(parrot actor)`） | `(import (merak))` 建图、执行 DAG、调用 Agent | `(import (merak fsm))` 定义状态机、创建实例、`fsm-fire` | 通过 `(parrot actor)` / Parrot Gateway 发 JSON 或 `+datum` 请求 |
| **Actor（Java / Scheme）** | `actor-lookup` → Java Actor；Java 调 `schemeSystem.ask` | `actor-spawn` / `actor-tell` / `actor-ask` 双向三跳闭环 | Actor 调 `MerakEngine` / `MerakRuntimeHolder` 或 `/user/merak-graph`、`/user/merak-agent` | Actor 调 `StateMachineEngine` / `FsmEngineRegistry` 或 `/user/merak-fsm` | 经 `SchemeGatewayBridge` 双向路由到 Python / Erlang / Rust |
| **Merak（DAG 节点 / Agent 工具）** | 普通 Java `Task` / `ToolClient` | 节点或工具内调用 Actor `ask` / `tell` | 子图 `FanOut`、`Loop`、`AgentJobs.durableGraph`、动态团队 | 节点/工具内直接调用 `StateMachineEngine.fire` 或经 Parrot 调 `/user/merak-fsm` | `ParrotOutboundTools` / `RemoteTaskClient`（`python.*`/`erlang.*`/`scheme.*`） |
| **Merak-FSM（Java / Scheme Action）** | Java `ActionHandler` / `ConditionEvaluator` | Action 内异步通知 Actor | **反向互调**：FSM Java Action 直接触发 Merak DAG（Demo J3） | `SchemeActionHandler` / `SchemeConditionEvaluator` 在独立子 VM 执行 | 通过 `/user/merak-fsm` 暴露双协议（JSON / `+datum`）给任意语言 |
| **Python / Erlang / Rust（Parrot）** | 经 Parrot Wire 1.0 调 JVM 组件 | 经 Parrot Gateway 调 Java / Scheme Actor | 调 `/user/merak-graph`、`/user/merak-agent`、`/user/merak-eval` | 调 `/user/merak-fsm` 触发状态转换与查询 | Parrot Mesh 跨语言对等通信 |

---

## 2. Java 作宿主 vs Scheme 作宿主：怎么选、怎么混？

| 维度 | **Java 作为宿主主代码（推荐大多数生产系统）** | **Scheme 作为宿主脚本（零 Java / 快速规则编排）** |
|---|---|---|
| **适用场景** | Spring Boot / 微服务主工程、需要强静态类型、复杂 JDBC/集群装配、企业级 SDK 凭证闭包管理 | 规则/策略团队独立交付、交互式编排、动态热加载业务流程、零 Java 编译链 |
| **可混用的执行逻辑** | Java Lambda + `SchemeTask` 节点 + `SchemeToolClient` + Scheme FSM Guard/Action + Scheme Actor + Parrot Python/Erlang | 纯 Scheme 逻辑 + 调用宿主预注册的 `java-node` + 调用 Java Actor + 调用 Java/Scheme FSM |
| **可加载的配置格式** | Java 代码构图 + JSON 构图 + **Scheme L0 `.sexp` / L1 `.ss` 可计算 DSL**（`SchemeGraphConfigLoader` / `SchemeFsmConfigLoader`） | 原生 S-Expression / R6RS 脚本 |
| **隔离与安全** | 凭证留在 Java 宿主闭包；子 Scheme 逻辑运行在隔离 `Engine` 池 + `EngineSecurityPolicy` 字节码白名单 | 宿主 Scheme VM 与各 Actor/任务子 VM 严格 Share-Nothing 隔离，仅传不可变 Datum/JSON |

> **最佳实践**：生产架构往往采用 **“Java 强类型主框架 + Scheme 可热更规则/DSL/Actor 逻辑 + Parrot 异构算力”** 的混合模式——两种宿主模式底层共享同一套 `MerakEngine`、`StateMachineEngine` 与 `AkkaSchemeActorSystem`，**零冲突、可无缝交叉**。

---

## 3. 总体双宿主架构与 Share-Nothing 隔离边界

```mermaid
flowchart TB
    subgraph Hosts["双宿主入口（可独立使用，也可同一进程共存）"]
        JH["Java 主程序宿主（Spring / CLI / Service）<br/>MerakEngine + StateMachineBuilder + SchemeActorLauncher"]
        SH["Scheme 宿主脚本（零 Java 引导壳）<br/>(import (rnrs) (parrot actor) (merak) (merak fsm))"]
    end

    subgraph Runtime["JVM 内多引擎协同层（各自独立 VM / 线程边界）"]
        ACT["Akka Typed Actor System<br/>Java Actor ⇄ Scheme Actor (独立 VM) ⇄ Java Actor"]
        DAG["Merak Engine（任务图 & Agent）<br/>• Java 节点 / Java 工具<br/>• SchemeTask / SchemeToolClient (独立子 VM)<br/>• Merak-FSM 桥接工具"]
        FSM["Merak-FSM Engine（状态机）<br/>• Java Guard / Action（可反向触发 Merak DAG）<br/>• Scheme Guard / Action (独立子 VM)"]
    end

    subgraph Security["同像性数据层 & 远程受限求值"]
        CFG["L0 .sexp 纯数据 / L1 .ss 可计算 DSL<br/>SchemeGraphConfigLoader / SchemeFsmConfigLoader"]
        EVAL["/user/merak-eval（MerakEvalComponent）<br/>EngineSecurityPolicy 字节码白名单 + 指令预算"]
    end

    subgraph Polyglot["Parrot Wire 1.0 & 集群执行面（JSON / +datum）"]
        PY["Python / Ray Worker"]
        ERL["Erlang / BEAM Worker"]
        JVMW["Akka Cluster JVM Worker"]
    end

    JH --> ACT
    JH --> DAG
    JH --> FSM
    JH --> CFG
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

> **核心隔离铁律**：
> 1. 无论外层宿主是 Java 还是 Scheme，所有内嵌 Scheme 逻辑（Actor `handle-message`、Merak `SchemeTask`、`SchemeToolClient`、Merak-FSM `evaluate-condition` / `execute-action`）**均在各自独立的子 `Engine` 实例中执行，不共享可变状态或闭包**。
> 2. Merak-FSM 的子 Scheme VM 明确禁止注入 `(merak fsm)` 写原语，防止同步重入死锁；而 Java `ActionHandler` 触发 Merak DAG 时也应通过 `MerakEngine` 异步/独立运行隔离。

---

## 4. 模式 A：Java 作为宿主主代码的 5 大交叉组合实战（J1–J5）

以下 5 个组合全部可在 [JavaHostEcosystemInteropDemo.java](../examples/agent-cluster/src/main/java/example/agentcluster/JavaHostEcosystemInteropDemo.java) 中一键编译运行：

### 组合 J1：Java 宿主编排混合 DAG（Java 节点 + Scheme 节点）并加载 L1 Scheme 可计算配置

Java 主代码既可以用 `ActorAgentGraph.builder()` 把 Java Lambda 节点与 `SchemeTask` 节点串在同一条流水线，也可以直接通过 `SchemeGraphConfigLoader.evalConfig(...)` 在 **L1 受限纯计算沙箱** 中求值 `.ss` DSL 并生成确定性 SHA-256 审计快照：

```java
// 1) Java 宿主混编 Java 节点 -> SchemeTask 节点 -> Java 汇总节点
ActorAgentGraph mixedDag = ActorAgentGraph.builder()
    .node("java_load", List.of(), () -> ctx ->
        ctx.setOutput("rawAmount", ctx.parameters().require("amount", Long.class)))
    .node("scheme_discount", List.of("java_load"), () ->
        new SchemeTask("discount.ss", schemeDiscountNode, holder.schemePool()))
    .node("java_finalize", List.of("scheme_discount"), () -> ctx -> {
        long discounted = ((Number) ctx.input("scheme_discount")
            .get("discounted").orElseThrow()).longValue();
        ctx.setResult("finalAmount", discounted);
    })
    .build();

// 2) Java 宿主以 L1 RESTRICTED_PURE 安全加载可计算 Scheme DSL + SHA-256 审计快照
var snap = SchemeGraphConfigLoader.snapshot(
    "multi-region.ss", l1MultiRegionDsl, EngineSecurityPolicy.restrictedPure());
ActorAgentGraph l1Dag = SchemeGraphConfigLoader.evalConfig(
    "multi-region.ss", l1MultiRegionDsl, EngineSecurityPolicy.restrictedPure(), holder);
```

### 组合 J2：Java 宿主编排单个 Merak Agent，同时混用 Java 工具 + Scheme 工具 + Merak-FSM 工具

同一个 `AgentDefinition` 可以在一次受控运行中同时持有 3 类不同技术栈的版本化工具，且共享同一套五阶段授权、预算预留与审批合同：

```java
ToolRegistry hybridTools = new ToolRegistry();
// 工具 1：原生 Java 工具（READ_ONLY）
hybridTools.register(javaInvDesc, (call, ctx) ->
    CompletableFuture.completedStage(Values.copyOf(Map.of("inStock", true, "unitPrice", 250L))));
// 工具 2：Scheme 工具（SchemeToolClient，READ_ONLY）
hybridTools.register(schemeDiscDesc,
    new SchemeToolClient("disc-tool.ss", schemeDiscTool, holder.schemePool()));
// 工具 3：驱动 Merak-FSM 的工具（WRITE），其内部 Guard/Action 可由 Scheme 实现
hybridTools.register(fsmToolDesc, (call, ctx) -> {
    String id = call.arguments().require("id", String.class);
    javaFsm.create(id, new LinkedHashMap<>(Map.of("amount", 225L, "risk-score", 15)));
    var r = javaFsm.fire(id, "agent-ev-" + id, "APPROVE", Map.of());
    return CompletableFuture.completedStage(Values.of("fsmState", r.getToState().name()));
});
```

### 组合 J3：Java 宿主编排强类型 Enum Merak-FSM（混用 Scheme Guard/Action + 反向回调 Merak DAG 的 Java Action）

Java `StateMachineBuilder` 可以同时注册 `SchemeConditionEvaluator`、`SchemeActionHandler` 以及自定义 **Java `ActionHandler`**——实现 **“Merak-FSM 状态流转反向驱动 Merak DAG（内含 Scheme 节点）”** 的交叉闭环：

```java
StateMachineEngine<ApprovalState, Map<String, Object>> javaFsm =
    StateMachineBuilder.<ApprovalState, Map<String, Object>>create("java-approval-fsm", ApprovalState.class)
        .conditionEvaluator(new SchemeConditionEvaluator(fsmScripts, fsmRuntime))
        .actionHandler(new SchemeActionHandler(fsmScripts, fsmRuntime))
        .actionHandler(javaMerakTriggerAction) // Java Action 内部提交 Merak DAG！
        .state(ApprovalState.DRAFT).initial().end()
        .state(ApprovalState.APPROVED).end()
        .state(ApprovalState.EXECUTED).finalState().end()
        // DRAFT -> APPROVED：由 Scheme Guard（风控检查）+ Scheme Action（审批落账）执行
        .transition(ApprovalState.DRAFT, ApprovalState.APPROVED)
            .event("APPROVE")
            .when(ConditionDefinition.builder()
                .conditionId("c-risk").type(ConditionType.COMPOSITE).expression("risk-guard").build())
            .action(ActionDefinition.builder()
                .actionId("a-approve").type(ActionType.FIXED).handlerRef("scheme.scheme-approve-action").build())
            .end()
        // APPROVED -> EXECUTED：由 Java Action 反向触发 Merak DAG（含 SchemeTask 节点）
        .transition(ApprovalState.APPROVED, ApprovalState.EXECUTED)
            .event("EXECUTE").always()
            .action(ActionDefinition.builder()
                .actionId("a-exec-merak").type(ActionType.FIXED).handlerRef("java-merak-trigger.run").build())
            .end()
        .build();
```

### 组合 J4：Java 宿主启动 Actor 双向三跳闭环（Java Actor → Scheme Actor → Java Actor → Merak + Merak-FSM）

```mermaid
sequenceDiagram
    participant Main as Java 主程序 (main)
    participant JC as Java Coordinator Actor<br/>(/user/java-coord)
    participant SP as Scheme Pricing Actor<br/>(handle-message)
    participant JF as Java Fulfillment Actor<br/>(/user/java-fulfillment)
    participant FSM as Merak-FSM (Java Enum)<br/>(Scheme Guard/Action + Java Action)
    participant DAG as Merak DAG<br/>(Java → SchemeTask → Java)

    Main->>JC: ask("RING-ORD-88")
    JC->>SP: schemeSystem.ask(schemePricer, "RING-ORD-88")
    SP->>JF: (actor-ask "/user/java-fulfillment" "RING-ORD-88:600")
    JF->>FSM: fire("APPROVE") → Scheme Guard & Action
    JF->>FSM: fire("EXECUTE") → Java Action 反向触发 DAG
    FSM->>DAG: engine.submit(mixedDag, amount=600)
    DAG-->>FSM: finalAmount = 570 (600 - 30)
    FSM-->>JF: state = EXECUTED, merakNetAmount = 570
    JF-->>SP: "FULFILLED:EXECUTED:net=570"
    SP-->>JC: "scheme-pricer(FULFILLED:EXECUTED:net=570)"
    JC-->>Main: "java-coord[scheme-pricer(FULFILLED:EXECUTED:net=570)]"
```

### 组合 J5：Java 宿主经混合执行面跨语言调用 Python / Erlang / Scheme L1 Worker + `WRITE` 对账

```java
RemoteTaskTransport composite = new RemoteTaskTransport.Composite(
    Map.of("python.", polyglotPool, "erlang.", polyglotPool, "scheme.", polyglotPool),
    polyglotPool);

RemoteTaskClient pyClient  = new RemoteTaskClient("python.ai",   Effect.READ_ONLY, composite, null, null, 2);
RemoteTaskClient scmClient = new RemoteTaskClient("scheme.eval", Effect.READ_ONLY, composite, null, null, 1);
RemoteTaskClient erlWrite  = new RemoteTaskClient("erlang.beam", Effect.WRITE,     composite, null, null, 2);
// WRITE 绝不盲目重试，崩溃恢复期通过 erlWrite.reconcile(call, ctx) 核对远端幂等账本
```

---

## 5. 模式 B：Scheme 作为宿主语言（编排 Actor / Merak / Merak-FSM）

一个纯 R6RS Scheme 脚本可同时 `(import (rnrs) (merak) (merak fsm))`：先用 Scheme 构建包含 **Scheme 节点 + Java 桥接节点** 的 Merak DAG，运行后直接驱动 Merak-FSM 进入下一状态（完整代码见 [SchemeEcosystemInteropDemo.java](../examples/agent-cluster/src/main/java/example/agentcluster/SchemeEcosystemInteropDemo.java)）：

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

## 6. 模式 C：Scheme 作为执行逻辑语言（4 类业务扩展点速查）

| 扩展点 | 所在引擎 | Scheme 入口函数约定 | 底层适配器 |
|---|---|---|---|
| **Actor 消息处理** | `parrot-scheme-jvm` | `(define (handle-message msg) ...)` | `SchemeEngineBehavior` / `SchemeActorLauncher` |
| **Merak DAG 节点逻辑** | `merak-adapter-scheme` | `(define (execute-node ctx inputs) '((k . v) ...))` | `SchemeTask` + `SchemeExecutionPool` |
| **Merak Agent 版本化工具** | `merak-adapter-scheme` | `(define (execute-tool call ctx) '((k . v) ...))` | `SchemeToolClient`（完整复用 5 阶段授权/审批/预算） |
| **Merak-FSM Guard & Action** | `merak-fsm-scheme` | Guard: `(define (evaluate-condition cond-meta ctx) #t/#f)`<br/>Action: `(define (execute-action action-meta ctx) '((k . v) ...))` | `SchemeConditionEvaluator` & `SchemeActionHandler` |

### L0 `.sexp` 内联 Merak-FSM Scheme Guard 与 Action（零外部代码求值）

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

## 7. 模式 D：同像性数据配置与受限字节码白名单远程求值（L0–L3）

当需要通过网络传输 Scheme 配置或业务计算脚本到远端执行时，通过 `EngineSecurityPolicy` 分级硬保护：

| 级别 | 策略工厂 | 允许能力 | 拦截红线 |
|---|---|---|---|
| **L0** | `EngineSecurityPolicy.dataOnly()` | 仅 `Reader.readDatum` 纯数据解析（零 `eval`） | 禁止一切代码编译/求值 |
| **L1-EXPR / L1-PURE** | `EngineSecurityPolicy.restrictedPure()` | 纯函数计算、配置 DSL、精确有理数运算 | 禁用 IO/文件/网络库，字节码白名单 + 指令步数/超时强限制 |
| **L2** | `EngineSecurityPolicy.sandboxedService(...)` | 白名单业务库（如 `(merak)`、`(merak fsm)`） | 禁止未授权库与危险原语 |
| **L3** | `EngineSecurityPolicy.trustedHost()` | 本地受信宿主全量 R6RS | 仅限本地受控脚本 |

---

## 8. 全生态可运行示例总索引

| 场景类别 | 示例位置 | 运行方式 |
|---|---|---|
| **Merak Phase 1–4 + Java 宿主 & Scheme 宿主 6 合 1 演示** | [examples/agent-cluster/](../examples/agent-cluster/README.md) | `cd examples/agent-cluster && mvn test` 或 `mvn compile exec:java` |
| **Merak Scheme L0/L1 配置 DSL 与 `/user/merak-eval`** | [examples/scheme-config/](../examples/scheme-config/README.md) | 配合 `SchemeGraphConfigLoader` / `MerakEvalComponent` |
| **Parrot 多语言联邦（Java + Scheme + Python + Erlang）** | [examples/parrot-polyglot/](../examples/parrot-polyglot/README.md) | 跨语言黄金向量与组件脚本 |
| **Merak 核心图 / 动态演进 / 审批 / 真实小说多 Agent** | [examples/consumer/](../examples/consumer) & [examples/novelist/](../examples/novelist/README.md) | `mvn test` / 见各目录 README |
| **Merak-FSM Java 核心 / Spring / Scheme 宿主 & L0/L1 配置** | `merak-fsm/examples/core/`、`examples/spring/`、`examples/scheme/` | 见各目录 README |
| **Scheme Actor 启动 & Java/Scheme Actor 双向互调** | `parrot-scheme-jvm/examples/actor/` | 见 `parrot-scheme-jvm/examples/actor/README.md` |
| **Scheme 分级安全策略 & 字节码白名单求值** | `parrot-scheme-jvm/examples/security/` | 见 `parrot-scheme-jvm/examples/security/README.md` |

# Parrot 多语言联邦 × Merak × Merak-FSM × Scheme 多方互操作架构设计

- **所属仓库**：`parrot-forest/merak`（同时覆盖 `parrot-forest/merak-fsm` 的接入设计）
- **相关仓库**：`parrot`（Rust 核心 + JVM / Erlang / Python 网关）、`parrot-scheme-jvm`（Scheme 解释器与 Scheme Actor 运行时）
- **前置文档**：[Merak × parrot-scheme-jvm 集成设计](SCHEME-INTEGRATION-DESIGN.md)、`merak-fsm/docs/SCHEME-INTEGRATION-DESIGN.md`
- **延伸方案**：[Scheme 同像性配置、数据交换协议与分级 Engine 强保护安全架构设计](SCHEME-DATA-AND-CONFIG-DESIGN.md)（JSON / `+datum` 双协议、L0–L3 分级安全模式与远程受限程序执行）
- **文档性质**：架构与技术方案（尚未实现）。第 2 节列出的事实均已对照源码核实；第 10 节列出必须补齐的差距。

---

## 0. 结论速览

### 0.1 Erlang、Python 能否加入多方互访？

**能。** Parrot 的定位就是多语言 Actor 联邦：所有运行时都说同一套 **Parrot Wire 1.0** 协议，用同一种 `parrot://{node}/{path}` 逻辑地址，交换同一种消息（`TypeKey` 字符串 + `Payload` 字节）。只要 Merak 和 Merak-FSM 以 Parrot 组件的身份出现在联邦里，下面七方都能互相访问：

| 参与方 | 所在进程 | 在联邦中的身份 |
|---|---|---|
| Parrot Rust 核心 / 边缘节点 | Rust 进程 | 原生节点，也承担 hub 中继 |
| Java / Scala Akka Actor | JVM 网关（`parrot-protocol-jvm`） | JVM 组件 |
| Scheme Actor | JVM 网关内的 `parrot-scheme-jvm` | Scheme 组件 |
| **Merak**（DAG / Agent） | JVM 网关内 | **JVM 组件（本文新增）** |
| **Merak-FSM**（状态机） | JVM 网关内 | **JVM 组件（本文新增）** |
| Erlang / BEAM 组件 | Erlang 网关（每个部署一个独立 BEAM VM） | Beam 组件 |
| Python / Ray 组件 | Python 网关（Ray） | PyModule 组件 |

此外 `cpp-lite`、`typescript-lite` 两个轻量客户端也说 Wire 1.0，可以作为调用方接入。

但"能互访"有三个前提，必须先说清楚：

1. **需要 Rust 节点做中转**：JVM、Erlang、Python 网关目前各自持有一条到 Rust hub 的连接，网关与网关之间的流量由 hub 中继（POC p4b 已验证 `akka → parrot → erlang` 链路）。网关之间的 mesh 直连仍是 Parrot 待实现项。
2. **调用方向不完全对称**：任何一方都可以向 Erlang / Python 组件发起 ASK / TELL / DELIVER；但 Erlang / Python 组件**主动对外**发起调用时，目前的现成能力是"带回执的 TELL"（`parrot_delivery` / `parrot_protocol.delivery`）和持久化 outbox，没有现成的对外 ASK 组件接口。需要请求-应答时，用第 6.4 节的异步应答关联模式。
3. **必须约定跨语言的载荷编码**：`TypeKey + bytes` 只解决了"送达"，没有解决"读懂"。本文统一使用 UTF-8 JSON（第 4 节）。

### 0.2 两种整合模式矛盾吗？

**不矛盾，而是分层叠加，可以在同一个 JVM 节点内同时启用，按场景选用：**

- **模式 A：服务组件化**。Merak / Merak-FSM 包装成 Parrot JVM 组件，挂在 `/user/merak-graph`、`/user/fsm-engine` 等路径上，任何语言按地址发消息调用。解耦、跨节点、跨语言。
- **模式 B：Scheme 内嵌直调**。在 Scheme Actor 中 `(import (merak) (merak fsm))`，在同一个 Actor 内直接调用 Merak / FSM 库函数。少一次消息跳转，适合规则密集的编排逻辑。

两者共享同一个 Merak 运行时实例和同一个 FSM 引擎对象（第 7 节），所以不会出现两套状态。

### 0.3 需要改哪些仓库？

| 改动 | 仓库 | 是否必须 |
|---|---|---|
| 新增 `merak/adapters/parrot`（Merak 组件） | merak | 模式 A 必须 |
| 新增 `merak-fsm/merak-fsm-parrot`（FSM 组件） | merak-fsm | 模式 A 必须 |
| 新增 `merak/adapters/scheme`、`merak-fsm-scheme`（Scheme 库） | merak / merak-fsm | 模式 B 必须（见前置文档） |
| `SchemeEngineBehavior` 支持注入额外 `NativeLibrary` | parrot-scheme-jvm | **仅模式 B 在 Scheme Actor 中使用时需要**，约 30 行，向后兼容（第 10 节 G1） |
| `ComponentContext` 暴露出站端口 | parrot（JVM 网关） | 仅当 JVM 组件需要主动调用其它语言时需要（G2） |
| Erlang / Python 组件对外 ASK | parrot | 可选，不做则用异步应答关联模式（G3） |

> **更正**：上一版说明称"只用模式 1 时无需改动 `parrot-scheme-jvm`，模式 2 只需约 10 行"。核对源码后：模式 A 的入站调用确实零改动；模式 B 要在 Scheme Actor 里引入 `(merak)`，需要给 `SchemeEngineBehavior` 增加库注入能力，并同步修改它的编译缓存键，实际约 30 行，详见 G1。

---

## 1. 总体架构

```mermaid
flowchart TB
    subgraph RustNode["Parrot Rust 节点（hub / 核心）"]
        Hub["Wire 1.0 路由 / 中继<br/>hub · mesh · hybrid"]
        RustActors["Rust 原生 Actor"]
    end

    subgraph JvmNode["JVM 网关进程（parrot-protocol-jvm，Akka 2.6.20 / Scala 2.13.16）"]
        Bridge["BridgeActor<br/>Wire 帧 ⇄ BridgeAsk / BridgeTell / BridgeDeliver"]
        JavaComp["Java / Scala 组件<br/>ComponentSpi"]
        SchemeComp["Scheme 组件<br/>SchemeComponentSpi / SchemeEngineBehavior<br/>(parrot actor) [+ (merak) (merak fsm)]"]
        MerakComp["Merak 组件（新增）<br/>/user/merak-graph · /user/merak-agent"]
        FsmComp["Merak-FSM 组件（新增）<br/>/user/fsm-engine"]
        Holder["MerakRuntimeHolder（每 JVM 一份）<br/>Merak 运行时 + StateMachineEngine 注册表"]
    end

    subgraph ErlNode["Erlang 网关（每部署一个独立 BEAM VM）"]
        ErlComp["Beam 组件<br/>parrot_init/1 + parrot_service/3,4"]
    end

    subgraph PyNode["Python 网关（Ray）"]
        PyComp["PyModule 组件<br/>ParrotDispatcher / Ray Actor ask/deliver"]
    end

    Hub <-->|Wire 1.0| Bridge
    Hub <-->|Wire 1.0| ErlComp
    Hub <-->|Wire 1.0| PyComp
    Hub <--> RustActors

    Bridge --> JavaComp
    Bridge --> SchemeComp
    Bridge --> MerakComp
    Bridge --> FsmComp
    MerakComp --> Holder
    FsmComp --> Holder
    SchemeComp -.->|"模式 B：库直调"| Holder
```

分层视角：

| 层 | 职责 | 由谁提供 |
|---|---|---|
| L1 传输 | TCP / mTLS、握手、帧、`cid` 配对、心跳 | Parrot 各语言网关 |
| L2 寻址与拓扑 | `parrot://node/path`、hub 中继、`hop_limit`（默认 8） | Parrot |
| L3 消息契约 | `TypeKey` + `Payload`、错误码、`TraceParent` | Parrot Wire 1.0 |
| L4 业务协议 | `bin:merak.*#v1` 消息族 + JSON 载荷 | **本文定义** |
| L5 业务语义 | DAG 执行、Agent 调用、状态机流转 | Merak / Merak-FSM |
| L6 可编程逻辑 | 节点逻辑、Action、Condition 用 Scheme 编写 | parrot-scheme-jvm |

---

## 2. 已核实的各方接入面

### 2.1 Parrot JVM 网关（`parrot.protocol:parrot-protocol-jvm:0.1.0`）

- **组件契约**：`parrot.protocol.jvm.ComponentSpi`
  - `behavior(ctx: ComponentContext): Behavior[Any]`
  - 可选 `parrotDrain(): CompletableFuture[_]`，完成即可安全停止；超时则实例保留运行但路由被摘除
  - `ComponentContext(path, version, config: Option[Array[Byte]])`，路径形如 `/user/{name}[-{i}]`
- **部署**：admin-v2 `DeployComponent`，制品类型 `Jvm { main_class, coords }`。网关用 child-first classloader 加载组件，但 **akka / scala / parrot / JDK 类一律父优先**，否则 `BridgeAsk` 等类型的身份会断裂。
- **组件需要处理的入站消息**（`BridgeActor` 伴生对象内）：
  - `BridgeAsk(typeKey, payload, replyTo, traceParent)`：回 `BridgeReplyOk(typeKey, payload)` 或 `BridgeReplyErr(code, detail)`
  - `BridgeTell(typeKey, payload, traceParent)`：无回执
  - `BridgeDeliver(typeKey, payload, replyTo, traceParent)`：回 `BridgeCompleted` 或 `BridgeReplyErr`
- **路径映射**：Wire 路径 `/jvm/user/{akkaPath}` 映射到本地 `system.user/{akkaPath}`
- **出站**：`ParrotSchemePort` 实现了 `SchemeParrotPort` 的 `ask / tell / deliver(path, SchemeMessage, ...)`。它虽然以 Scheme 命名，载荷却是通用的 `typeKey + bytes`，Java 组件同样可以使用（但 `ComponentContext` 目前没有暴露它，见 G2）。
- **版本对齐**：网关、`parrot-scheme-jvm`、Merak 均使用 **Akka 2.6.20 / Scala 2.13.16**，可共处同一 JVM。网关用 JDK 21 构建运行，Merak（`--release 17`）和 `parrot-scheme-jvm`（`--release 11`）的字节码都能在上面运行。

### 2.2 parrot-scheme-jvm

- `SchemeEngineBehavior`：每个 Scheme Actor 一个独立 `Engine`，库列表**写死**为 `SHARED_NATIVE_LIBRARIES = List.of(SchemeHostLibrary.SHARED_ACTOR_LIBRARY)`，编译缓存 `COMPILED_CACHE` 以源码文本为键
- `.withParrot(SchemeParrotPort port, String localNodeId)` 开启 `parrot-ask / parrot-tell / parrot-deliver`
- `SchemeHostLibrary.create(String libraryName, InvocationScope scope)` 与 `InvocationScope` 接口都是 public（是 G1 的零改动替代路径的基础）
- `SchemeMessage` 载荷上限 1 MiB，`TypeKey` 上限 256 字节

### 2.3 Erlang 网关

- 每个部署一个独立 BEAM VM（OTP 25+，镜像 OTP 27），不启用 Erlang distribution，不依赖 cookie
- 组件接口：
  ```erlang
  parrot_init(Context) -> {ok, State}.
  parrot_service(TypeKey, Payload, State) -> {reply, {ReplyKey, ReplyBody}, NextState}.
  %% 可选四参数版本，Request 含 reply_bytes（本次回复字节预算）
  parrot_service(TypeKey, Payload, State, Request) -> ...
  ```
- 出站：`parrot_delivery`（一条经认证的出站连接，`deliver_with_ack/5`，有界并发）、`parrot_outbox`（持久化出站）
- 网关声明的最大帧为 1 MiB

### 2.4 Python 网关（Ray）

- 组件入口 `parrot_entry(context)`，返回 Ray Actor 句柄；业务方法 `ask(self, key, payload)` / `deliver(self, key, payload)`
- 链路追踪：继承 `TraceActor` / `AsyncTraceActor`，处理期间 `current_parent()` 取得 `TraceParent`
- 出站：`parrot_protocol.delivery`（"Async outbound Wire sessions for ordinary TELL completion receipts"）
- 网关声明的最大帧为 1 MiB

### 2.5 Merak 与 Merak-FSM

- Merak：Java 17，`merak-runtime-core` 提供任务图、`TaskNode`、Agent（`AgentDefinition` / `ToolRegistry`）；`merak-runtime-akka` 的 `AkkaBackend` **自己创建** `ActorSystem`
- Merak-FSM：Java 17，`StateMachineEngine` 的 `create / fire / handleTimeout / reopen` 是**同步**调用；同一实例的操作通过 `PersistenceProvider` 串行化；内存实现的锁**只保护共享同一个 provider 对象的线程**；禁止在 Action / Listener 中同步嵌套执行其它状态机变更

---

## 3. 新增模块规划

### 3.1 `merak/adapters/parrot`

- **坐标**：`io.github.actoragentgraph:merak-adapter-parrot:2.0.0-SNAPSHOT`，包名 `merak.parrot`
- **依赖**（akka / scala / parrot 必须是 `provided`，因为网关父优先加载，打进制品会造成类身份冲突）：
  - `merak-runtime-core`（compile）
  - `parrot.protocol:parrot-protocol-jvm`（provided）
  - `com.typesafe.akka:akka-actor-typed_2.13`、`org.scala-lang:scala-library`（provided）
  - `com.fasterxml.jackson.core:jackson-databind`（compile，Merak 已管理版本）

| 类 | 职责 |
|---|---|
| `MerakGraphComponent` | `ComponentSpi` 实现，挂 `/user/merak-graph`，处理 `bin:merak.graph.*#v1` |
| `MerakAgentComponent` | `ComponentSpi` 实现，挂 `/user/merak-agent`，处理 `bin:merak.agent.*#v1` |
| `MerakRuntimeHolder` | 每 JVM 单例：Merak 运行时、图注册表、执行器；模式 A 与模式 B 共用 |
| `MerakWireCodec` | JSON ⇄ Merak `Values` / `Map<String,Object>`，以及错误载荷编码 |
| `MerakErrorMapper` | Merak 异常 → `BridgeReplyErr(code, detail)` |
| `ParrotOutboundTools` | （可选，依赖 G2）把 `SchemeParrotPort` 包装成 Merak `ToolClient`，让 Agent 可以调用 Python / Erlang 组件 |

### 3.2 `merak-fsm/merak-fsm-parrot`

- **坐标**：`merak.fsm:merak-fsm-parrot:1.0.0-SNAPSHOT`，包名 `merak.fsm.parrot`
- **依赖**：`merak-fsm-core`（compile），parrot / akka / scala（provided），Jackson（compile）

| 类 | 职责 |
|---|---|
| `FsmEngineComponent` | `ComponentSpi` 实现，挂 `/user/fsm-engine`，处理 `bin:merak.fsm.*#v1` |
| `FsmEngineRegistry` | 按 `machineId` 持有**唯一**的 `StateMachineEngine` 对象，模式 A 与模式 B 共用 |
| `FsmWireCodec` | JSON ⇄ 上下文 Map / `TransitionResult` / 快照 |
| `FsmBlockingExecutor` | 专用有界线程池（JDK 21 下可用虚拟线程），承载同步的 `fire / create`，避免阻塞 Akka 默认 dispatcher |

> 与 Scheme 集成的 `merak/adapters/scheme`、`merak-fsm/merak-fsm-scheme` 见前置文档；四个模块彼此独立，按需引入。

---

## 4. 统一业务消息契约（L4）

### 4.1 编码选择：UTF-8 JSON

| 方案 | Erlang | Python | Java | Scheme | 结论 |
|---|---|---|---|---|---|
| UTF-8 JSON | OTP 27 自带 `json` 模块；OTP 25/26 需引入 JSON 库 | 标准库 `json` | Jackson | R6RS 无内置，需要 `(merak json)` 库 | **采用** |
| `bin:parrot.datum#v1`（Scheme Datum） | 需自写解析器 | 需自写解析器 | 可用 | 原生 | 仅用于 Scheme ⇄ Scheme |
| Protobuf | 需 codegen | 需 codegen | 需 codegen | 无 | 不采用（增加四套 codegen） |

Scheme 侧的 JSON 支持由 `merak/adapters/scheme` 提供 `(merak json)`：`json->scheme` / `scheme->json`。映射规则：对象 ⇄ alist（键为字符串），数组 ⇄ vector，`null` ⇄ 符号 `null`，`true/false` ⇄ `#t/#f`，整数 ⇄ 精确整数，小数 ⇄ 浮点数。

### 4.2 TypeKey 命名

沿用 Parrot 现有 `bin:{域}.{消息}#v{版本}` 风格（如 `bin:parrot.interop.Cpu#v1`）：

| 请求 TypeKey | 响应 TypeKey | 目标路径 | 语义 |
|---|---|---|---|
| `bin:merak.graph.Run#v1` | `bin:merak.graph.RunResult#v1` | `/user/merak-graph` | 运行一张已注册的任务图 |
| `bin:merak.graph.Status#v1` | `bin:merak.graph.RunStatus#v1` | `/user/merak-graph` | 查询异步运行状态 |
| `bin:merak.agent.Invoke#v1` | `bin:merak.agent.Result#v1` | `/user/merak-agent` | 调用一个 Agent |
| `bin:merak.fsm.Create#v1` | `bin:merak.fsm.Snapshot#v1` | `/user/fsm-engine` | 创建状态机实例 |
| `bin:merak.fsm.Fire#v1` | `bin:merak.fsm.Transition#v1` | `/user/fsm-engine` | 触发事件 |
| `bin:merak.fsm.Get#v1` | `bin:merak.fsm.Snapshot#v1` | `/user/fsm-engine` | 查询快照 |
| `bin:merak.fsm.Timeout#v1` | `bin:merak.fsm.Transition#v1` | `/user/fsm-engine` | 受版本保护的超时推进 |
| `bin:merak.Reply#v1` | — | 调用方的应答路径 | 异步应答关联模式（6.4 节） |

### 4.3 载荷示例

`bin:merak.fsm.Fire#v1`：

```json
{
  "machineId": "order-flow",
  "instanceId": "ord-001",
  "eventId": "evt-7f3a",
  "event": "pay",
  "payload": { "channel": "card", "amount": 120 }
}
```

`bin:merak.fsm.Transition#v1`：

```json
{
  "completed": true,
  "duplicate": false,
  "fromState": "INIT",
  "toState": "PAID",
  "status": "RUNNING",
  "version": 3,
  "outputs": [ { "type": "receipt", "amount": 120 } ],
  "context": { "amount": 120, "charged": true }
}
```

`bin:merak.graph.Run#v1`：

```json
{
  "graph": "order-pipeline",
  "graphVersion": "3",
  "runId": "run-20261211-0001",
  "inputs": { "orderId": "ORD-1001", "amount": 200 },
  "timeoutMs": 5000
}
```

### 4.4 错误约定

业务错误通过 `BridgeReplyErr(code, detail)` 返回，Wire 层转成 `REPLY_ERR`。`detail` 统一为 JSON 字符串，便于四种语言解析：

```json
{ "error": "fsm.instance-not-found", "retryable": false, "message": "instance ord-001 not found" }
```

| Merak / FSM 异常 | `error` 字段 | 可重试 |
|---|---|---|
| `InstanceNotFoundException` | `fsm.instance-not-found` | 否 |
| `StateNotFoundException` | `fsm.state-not-found` | 否 |
| `FSMException`（版本冲突） | `fsm.version-conflict` | 是 |
| 实例容量已满 | `fsm.capacity-exceeded` | 是（清理后） |
| `AgentBudgetExceededException` | `merak.agent.budget-exceeded` | 否 |
| `AgentExecutionException` | `merak.agent.failed` | 视原因 |
| 图执行超时 | `merak.graph.timeout` | 是 |
| JSON 解析失败 / 字段缺失 | `merak.bad-request` | 否 |

数值 `code` 使用 Wire 现有错误码区间，具体取值在实现阶段与 `parrot` 的错误码表对齐，不另起一套。

### 4.5 体积、幂等与追踪

- **体积**：Python / Erlang 网关声明 1 MiB 帧上限，`SchemeMessage` 载荷上限也是 1 MiB。所有 `bin:merak.*` 载荷必须小于 1 MiB（扣除 28 字节帧体开销）。大对象（文档、向量、模型输出）只传引用（对象存储 key / URL）。
- **幂等**：`Fire` 必须携带 `eventId`，直接映射到 Merak-FSM 的 `eventId` 去重（默认窗口 256 条）；`Run` 必须携带 `runId`，Merak 组件按 `runId` 去重。Wire 重试或 hub 中继重投时不会重复执行动作。
- **追踪**：网关已把 `traceParent` 放在 `BridgeAsk / BridgeTell / BridgeDeliver` 上。Merak / FSM 组件把它写进 `MerakTaskContext` 与 FSM `ExecutionListener` 事件；出站调用时原样带上，形成跨七方的一条链路。

---

## 5. 模式 A：服务组件化（详细设计）

### 5.1 组件实现骨架（Java，示意）

```java
public final class FsmEngineComponent implements parrot.protocol.jvm.ComponentSpi {

    @Override
    public Behavior<Object> behavior(ComponentContext ctx) {
        FsmEngineRegistry registry = FsmEngineRegistry.shared();
        Executor blocking = FsmBlockingExecutor.shared();

        return Behaviors.setup(context -> Behaviors.receiveMessage(msg -> {
            if (msg instanceof BridgeActor.BridgeAsk ask) {
                CompletableFuture
                    .supplyAsync(() -> FsmWireCodec.handle(registry, ask.typeKey(), ask.payload()), blocking)
                    .whenComplete((reply, error) -> {
                        if (error == null) {
                            ask.replyTo().tell(new BridgeActor.BridgeReplyOk(reply.typeKey(), reply.payload()));
                        } else {
                            MerakError e = MerakErrorMapper.map(error);
                            ask.replyTo().tell(new BridgeActor.BridgeReplyErr(e.code(), e.detailJson()));
                        }
                    });
            } else if (msg instanceof BridgeActor.BridgeDeliver deliver) {
                // 与 Ask 相同处理，成功回 BridgeCompleted
            } else if (msg instanceof BridgeActor.BridgeTell tell) {
                // 无回执，失败只记录日志与指标
            }
            return Behaviors.same();
        }));
    }

    @Override
    public CompletableFuture<?> parrotDrain() {
        return FsmBlockingExecutor.shared().drainInFlight();
    }
}
```

要点：

1. **绝不阻塞 Actor 线程**。`StateMachineEngine.fire` 是同步调用并会持有条带锁，必须放到 `FsmBlockingExecutor`；Merak 图运行本身返回异步结果，直接 `whenComplete` 回写即可。
2. **应答只回一次**。`replyTo` 只能收到一个 `BridgeReplyOk` 或 `BridgeReplyErr`。
3. **排空**。`parrotDrain` 先停止接收新请求，再等待在途的 `fire` / 图运行完成，并受部署方 deadline 约束。
4. **实例池**。部署 `pool = N` 时路径为 `/user/fsm-engine-{i}`。所有实例共享同一个 `FsmEngineRegistry`，所以同一个 `instanceId` 不管落到哪个实例都由同一个 `StateMachineEngine` 串行处理。

### 5.2 部署

通过 admin-v2 `DeployComponent` 下发：

```text
DeployComponent {
  component: {
    name: "fsm-engine",
    version: "1.0.0",
    artifact: Jvm { main_class: "merak.fsm.parrot.FsmEngineComponent",
                    coords: "merak.fsm:merak-fsm-parrot:1.0.0-SNAPSHOT" },
    config: <JSON：machines 定义位置、执行器大小、实例容量>
  }
}
```

`config` 示例：

```json
{
  "machines": ["classpath:fsm/order-flow.json"],
  "blockingThreads": 32,
  "maxInstances": 10000,
  "maxAutoSteps": 128
}
```

### 5.3 各语言调用模式 A 的写法

**Scheme（JVM 内，需 `.withParrot(...)`）：**

```scheme
(import (rnrs) (parrot actor) (merak json))

(define (fire-pay order-id)
  (let* ((req (message "bin:merak.fsm.Fire#v1"
                (string->utf8
                  (scheme->json
                    `(("machineId" . "order-flow")
                      ("instanceId" . ,order-id)
                      ("eventId" . ,(string-append "pay-" order-id))
                      ("event" . "pay")
                      ("payload" . (("channel" . "card"))))))))
         (rep (parrot-ask "parrot://jvm-1/user/fsm-engine" req 5000)))
    (json->scheme (utf8->string (message-payload rep)))))
```

**Python（Ray 组件，被调用方）：**

```python
import json
import ray
from parrot_protocol import AsyncTraceActor, current_parent

@ray.remote
class RiskScorer(AsyncTraceActor):
    async def ask(self, key, payload):
        req = json.loads(payload)
        score = await self.model_score(req["features"])
        return "bin:merak.risk.Score#v1", json.dumps({"score": score}).encode()

def parrot_entry(context):
    return RiskScorer.remote()
```

**Erlang（Beam 组件，被调用方）：**

```erlang
parrot_init(_Context) ->
    {ok, #{sessions => ets:new(sessions, [set, private])}}.

parrot_service(<<"bin:merak.session.Touch#v1">>, Payload, State = #{sessions := T}) ->
    #{<<"sessionId">> := Sid} = json:decode(Payload),   %% OTP 27
    ets:insert(T, {Sid, erlang:system_time(millisecond)}),
    {reply, {<<"bin:merak.session.Touched#v1">>, json:encode(#{<<"ok">> => true})}, State}.
```

**Rust**：使用 Parrot 原生远程 Actor 引用向 `parrot://jvm-1/user/fsm-engine` 发 ASK，载荷为上面的 JSON 字节。具体 API 以 `parrot-remote` 的 `RemoteActorRef` 为准。

---

## 6. 多方互调矩阵与调用方向

### 6.1 矩阵

行 = 调用方，列 = 被调用方。✅ 现有能力即可；🟡 需要第 10 节对应差距补齐或改用异步应答关联；— 不适用。

| 调用方 ＼ 被调用方 | Rust | Java 组件 | Scheme Actor | Merak | Merak-FSM | Erlang | Python |
|---|---|---|---|---|---|---|---|
| **Rust** | ✅ | ✅ | ✅ | ✅（A） | ✅（A） | ✅ | ✅ |
| **Java 组件** | 🟡 G2 | ✅ 本地 | ✅ 本地 | ✅ 本地 | ✅ 本地 | 🟡 G2 | 🟡 G2 |
| **Scheme Actor** | ✅ `parrot-ask` | ✅ `actor-ask` | ✅ | ✅（A：`parrot-ask` / B：库） | ✅（A / B） | ✅ `parrot-ask` | ✅ `parrot-ask` |
| **Merak 节点 / Agent** | 🟡 | ✅ | ✅ | — | ✅ 本地 | 🟡 | 🟡 |
| **Merak-FSM Action** | 🟡 | ✅ | ✅ | ✅ 本地 | 见 7.3 | 🟡 | 🟡 |
| **Erlang 组件** | 🟡 G3 | 🟡 G3 | 🟡 G3 | 🟡 G3 | 🟡 G3 | ✅ | 🟡 G3 |
| **Python 组件** | 🟡 G3 | 🟡 G3 | 🟡 G3 | 🟡 G3 | 🟡 G3 | 🟡 G3 | ✅ |

Merak / FSM 用 Scheme 编写的节点和 Action，如果跑在启用了 `.withParrot(...)` 的 Scheme 环境里，可以直接 `parrot-ask` 出站，对应格子从 🟡 变成 ✅。这也是让 Merak 主动调用 Python / Erlang 的最快路径。

### 6.2 JVM 内部调用（同进程）

Merak、FSM、Scheme Actor、Java 组件在同一个 JVM 网关内时：

- 模式 A 的本地调用通过 Akka `ActorRef` 投递，不经过 Wire 编码，也不经过 hub
- 模式 B 直接调用 `MerakRuntimeHolder` / `FsmEngineRegistry`，零消息跳转

### 6.3 跨网关调用（经 hub）

```mermaid
sequenceDiagram
    participant Py as Python 组件 (py-gw-1)
    participant Hub as Rust hub
    participant Jvm as JVM 网关 (jvm-1)
    participant Fsm as /user/fsm-engine

    Py->>Hub: Wire TELL(+回执) bin:merak.fsm.Fire#v1
    Hub->>Jvm: 中继（hop +1，cid 改写）
    Jvm->>Fsm: BridgeDeliver
    Fsm-->>Jvm: BridgeCompleted
    Jvm-->>Hub: 回执
    Hub-->>Py: 回执（回程映射）
```

### 6.4 异步应答关联模式（Erlang / Python 主动发起请求-应答）

在 G3 补齐之前，Erlang / Python 组件需要"请求-应答"语义时：

1. 调用方在载荷中带上 `replyTo`（自己的组件路径）和 `correlationId`，用带回执的 TELL 发出
2. 被调用方（如 `/user/fsm-engine`）完成后，向 `replyTo` 发送 `bin:merak.Reply#v1`，载荷携带同一个 `correlationId` 与结果
3. 调用方在自己的 `parrot_service` / `ask` 处理函数中按 `correlationId` 匹配结果，并自行处理超时

```json
{
  "correlationId": "c-91ab",
  "replyTo": "parrot://erl-gw-1/user/session-mgr",
  "request": { "machineId": "order-flow", "instanceId": "ord-001", "eventId": "e-1", "event": "pay" }
}
```

Merak / FSM 组件同时支持两种调用方式：收到 `BridgeAsk` 就直接回复；收到 `BridgeDeliver` / `BridgeTell` 且载荷含 `replyTo` 时就按关联模式回投（回投依赖 G2 提供的出站端口）。

---

## 7. 两种模式并存的设计约束

### 7.1 场景选型

| 场景 | 推荐模式 | 原因 |
|---|---|---|
| Rust / Python / Erlang 驱动状态机或任务图 | A | 只能经 Wire 访问 |
| 状态机作为跨团队共享服务 | A | 地址稳定、权限边界清晰、可独立扩缩容 |
| 需要 `parrotDrain` 滚动升级 | A | 组件级排空是 Parrot 原生能力 |
| 一个 Scheme Actor 内"判定 → 流转 → 派发"的紧耦合规则链 | B | 少一跳，单 Actor 内串行 |
| 高频、小载荷、同 JVM 的规则编排 | B | 免去 JSON 编解码与 Wire 往返 |
| Merak 节点 / FSM Action 中调用外部语言 | Scheme 节点 + `parrot-ask` | 6.1 节所述最快出站路径 |

### 7.2 共享运行时：两种模式看到的是同一份状态

- **`MerakRuntimeHolder`**：每个 JVM 一份，持有 Merak 运行时、图注册表、执行器。`MerakGraphComponent` 与 `(merak)` 库都从这里取。
- **`FsmEngineRegistry`**：每个 `machineId` 只对应一个 `StateMachineEngine` 对象。这一点不能省略：Merak-FSM 内存实现的锁只保护共享同一个 provider 对象的线程。如果模式 A 和模式 B 各自 `build()` 一个引擎，同一个实例会被两把互不相干的锁保护，串行保证随之失效。
- **跨进程部署**：多个 JVM 网关需要服务同一批状态机实例时，必须换成满足"原子快照读写 + compare-and-set + 整个操作的独占协调与 fencing"的外部 `PersistenceProvider`。这是 Merak-FSM 自身的产品边界，Parrot 不会替它提供分布式锁。

### 7.3 防止嵌套变更与重入

| 约束来源 | 内容 | 本设计的处理 |
|---|---|---|
| parrot-scheme-jvm | `NativeLibrary` 同步回调内不可在同一线程重入 `Engine` | `(fsm-fire)`、`(merak-graph-run)` 一律做成异步原语，用 `PendingToken` 挂起 |
| Merak-FSM | Action / Listener 中不得同步嵌套执行其它状态机变更 | Scheme Action 的子 `Engine` 不注入 `(merak fsm)` 的写原语；需要后续事件时在 `outputs` 中声明，由组件在本次 `fire` 提交后异步投递 |
| Akka | Actor 线程不可阻塞 | 同步的 FSM 调用放在 `FsmBlockingExecutor` |
| Parrot Wire | `hop_limit` 默认 8 | 跨语言链路的深度超过 8 跳会被 `RouteUnreachable` 拒绝，编排时要控制链路深度 |

### 7.4 资源与隔离

| 资源 | 模式 A | 模式 B |
|---|---|---|
| 并发上限 | 组件池大小 + `FsmBlockingExecutor` 线程数 | Scheme Actor 数（`maxActors`）+ 共享执行器 |
| 单次执行预算 | Merak 节点超时、FSM `maxAutoSteps` | 另加 Scheme 指令预算（默认 1000 万条） |
| 故障隔离 | 组件按部署隔离，可单独排空 / 回滚 | 与所在 Scheme Actor 同生命周期（`STOP` 监督） |
| 进程内 ActorSystem | 网关一个；`AkkaBackend` 另建一个 | 同左 |

> `merak-runtime-akka` 的 `AkkaBackend` 目前自行 `ActorSystem.create(...)`，所以一个 JVM 网关内会有两个 ActorSystem。Akka 允许这样做，代价是多一套调度线程。后续可以让 `AkkaBackend` 支持传入外部 `ActorSystem`，这是 Merak 自身的可选优化，不影响本方案。

---

## 8. 端到端场景：订单风控与履约

参与方：Rust 边缘网关、JVM 网关（FSM + Merak + Scheme 规则）、Python（Ray 风控模型）、Erlang（会话与推送）。

```mermaid
sequenceDiagram
    participant Edge as Rust 边缘节点
    participant Fsm as Merak-FSM 组件 (jvm-1)
    participant Rule as Scheme 规则 Actor (jvm-1)
    participant Py as Python 风控 (py-gw-1)
    participant Merak as Merak 任务图 (jvm-1)
    participant Erl as Erlang 会话 (erl-gw-1)

    Edge->>Fsm: ASK bin:merak.fsm.Fire#v1 (event=submit, eventId=e-1)
    Fsm->>Rule: SchemeConditionEvaluator 调用规则
    Rule->>Py: parrot-ask bin:merak.risk.Assess#v1
    Py-->>Rule: score=23
    Rule-->>Fsm: matched=#t
    Fsm-->>Edge: Transition(INIT→PROCESSING)，outputs 声明后续事件 start-fulfil
    Fsm->>Merak: （提交后异步投递）bin:merak.graph.Run#v1 runId=r-1
    Merak->>Merak: 节点 validate / price（Scheme 节点）/ reserve（Java 节点）
    Merak->>Erl: Scheme 节点 parrot-tell bin:merak.session.Notify#v1
    Merak->>Fsm: bin:merak.fsm.Fire#v1 (event=fulfilled, eventId=r-1-done)
    Fsm-->>Merak: Transition(PROCESSING→DONE)
```

这条链路依赖的设计点：

1. Edge 发出的 `eventId=e-1` 保证 hub 重投时不会重复流转
2. 条件判定中调用 Python 发生在 Condition 求值阶段，属于只读判定，不触发嵌套状态变更
3. 启动履约在 `fire` 提交之后异步投递，满足 7.3 节的约束
4. Merak 完成后回推 FSM 使用确定的 `eventId=r-1-done`，可以安全重试
5. 全链路的 `traceParent` 来自 Edge，七方共享同一个 trace

---

## 9. 安全边界

| 维度 | 设计 |
|---|---|
| 传输 | 复用 Parrot mTLS（`GatewayTls`）；跨网关流量经 hub 时由 Parrot 的前缀 ACL 控制可达范围 |
| 组件身份 | 组件路径由部署方在 `DeployComponent` 中确定，业务载荷不能指定自己的身份 |
| 调用授权 | Merak / FSM 组件按 `machineId`、`graph` 白名单（部署 `config`）拒绝越权请求，返回 `merak.forbidden` |
| Scheme 代码 | 沿用 Scheme Actor 的 `CapabilityRegistry`、指令预算、Share-Nothing 隔离；节点与 Action 的子 `Engine` 不授予文件 / 网络写权限 |
| Erlang 组件 | 独立 BEAM VM，但官方文档明确"子进程不是 OS 安全沙箱，不能运行不可信代码" |
| Python 组件 | Ray 本地集群带私有凭据；同样不应运行不可信代码 |
| 载荷 | 统一 1 MiB 上限；JSON 嵌套深度上限 64；拒绝未知字段（与 Merak 现有 JSON Schema 校验一致） |

---

## 10. 差距清单（实现前必须确认）

| 编号 | 差距 | 所在仓库 | 影响 | 建议 |
|---|---|---|---|---|
| **G1** | `SchemeEngineBehavior` 库列表写死，Scheme Actor 无法 `(import (merak))` | parrot-scheme-jvm | 模式 B 在 Scheme Actor 中不可用 | 增加 `withNativeLibraries(List<NativeLibrary>)`（或放进 `RuntimeSettings`）；`COMPILED_CACHE` 的键改为"源码 + 库集合标识"，否则不同库集合的 Actor 会命中错误的已编译程序；注入的库必须像 `SHARED_ACTOR_LIBRARY` 一样无状态、按线程作用域分派，才能保留 T04 的 7.18 KB/Actor 内存水平。约 30 行，向后兼容 |
| G1 替代 | 不改 parrot-scheme-jvm | merak | 同上 | 在 merak 内自写 `SchemeBehavior`，用 public 的 `SchemeHostLibrary.create("parrot actor", scope)` 和 `InvocationScope` 重建 `(parrot actor)`。可行，但要复制约 360 行逻辑，而且每个 Actor 各建一份库对象，会失去 T04 的共享优化。**不推荐** |
| **G2** | `ComponentContext` 只有 `path / version / config`，JVM 组件拿不到出站端口 | parrot（JVM 网关） | Java 编写的 Merak / FSM 组件无法主动调用其它语言 | 方案一：`ComponentContext` 增加可选出站端口（复用 `ParrotSchemePort`）；方案二：不走 `DeployComponent`，由网关宿主代码手工装配组件并注入端口。过渡期也可以让需要出站的逻辑改用 Scheme 节点 + `parrot-ask` |
| **G3** | Erlang / Python 组件没有现成的对外 ASK 接口 | parrot（Erlang / Python 网关） | 这两种语言只能发起 TELL（带回执） | 过渡期用 6.4 节的异步应答关联模式；长期在 parrot 增加组件级出站 ASK |
| **G4** | 网关之间不能 mesh 直连 | parrot | 跨网关流量必须经 Rust hub | 部署中保留 Rust hub（推荐 hybrid 拓扑）；hub 的容量与可用性纳入容量规划 |
| **G5** | R6RS 没有 JSON | merak | Scheme 无法读写 `bin:merak.*` 载荷 | 在 `merak/adapters/scheme` 中提供 `(merak json)`：纯 Scheme 实现，或 `NativeLibrary` 委托 Jackson |
| **G6** | OTP 25/26 没有内置 `json` 模块 | 使用方 | Erlang 组件解析载荷 | 优先使用 OTP 27；低版本引入 JSON 库并随组件制品打包 |
| **G7** | 业务错误码数值尚未与 Parrot 错误码表对齐 | merak / merak-fsm | 跨语言错误处理不一致 | M2 阶段对照 Parrot 的错误码表确定取值 |

---

## 11. 分阶段实施路线

| 阶段 | 内容 | 验收标准 |
|---|---|---|
| **P1 契约** | 冻结第 4 节 TypeKey、JSON Schema、错误载荷；实现 `MerakWireCodec`、`FsmWireCodec` 与 `(merak json)` | 四种语言的编解码共用一份黄金向量，全部通过 |
| **P2 FSM 组件** | `merak-fsm-parrot`：`FsmEngineComponent`、`FsmEngineRegistry`、`FsmBlockingExecutor`、`parrotDrain` | 在 JVM 网关内部署；Rust 端 ASK 驱动 create / fire / get；`eventId` 去重和排空测试通过 |
| **P3 Merak 组件** | `merak-adapter-parrot`：`MerakGraphComponent`、`MerakAgentComponent`、`MerakRuntimeHolder` | Rust / Scheme 经 Wire 运行任务图；`runId` 去重；超时与取消联动 |
| **P4 跨语言** | Python / Erlang 示例组件；异步应答关联模式；经 hub 的三网关联调 | 第 8 节场景端到端通过，七方共享同一个 trace |
| **P5 模式 B** | G1（parrot-scheme-jvm）+ `(merak)`、`(merak fsm)` 进入 Scheme Actor | 同一 JVM 内模式 A 与模式 B 访问同一实例，串行保证与版本号一致 |
| **P6 出站完善** | G2 / G3 在 parrot 落地后，补齐 Java 组件出站与 Erlang / Python 出站 ASK | 6.1 节矩阵中的 🟡 全部变为 ✅ |

P1–P4 只需要改 merak 与 merak-fsm，不依赖其它仓库的改动。

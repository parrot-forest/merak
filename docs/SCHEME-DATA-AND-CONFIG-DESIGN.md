# Merak / Merak-FSM / Parrot 应用层 Scheme 配置、双协议交换与远程受限执行设计

- **所属仓库**：`parrot-forest/merak`（覆盖 `merak`、`merak-fsm` 与 `parrot` 应用集成层）
- **语言内核前置规范**：分级安全模式（L0–L3）、可配置白名单 `EngineSecurityPolicy`、字节码指令 Verifier 与 Parrot S-Expr 1.0 纯数据规范，归属语言内核仓库并详见 **`parrot-scheme-jvm/docs/ENGINE-SECURITY-AND-DATA-PROTOCOL.md`**。
- **相关应用设计**：
  - [Merak × parrot-scheme-jvm 双向集成设计](SCHEME-INTEGRATION-DESIGN.md)
  - [Parrot 多语言联邦 × Merak × Merak-FSM × Scheme 多方互操作架构设计](PARROT-POLYGLOT-INTEGRATION-DESIGN.md)
  - `merak-fsm/docs/SCHEME-INTEGRATION-DESIGN.md`

---

## 1. 应用层职责定位

本文聚焦 **Merak、Merak-FSM 与 Parrot 应用层**如何消费 `parrot-scheme-jvm` 提供的分级安全 `Engine` 与 Datum 协议，实现三项应用能力（**完全保留现有 JSON，零破坏性变更**）：

1. **Wire 双协议内容协商（JSON + `+datum` 并存）**：业务报文同时支持 JSON 与原生 Scheme Datum；
2. **Scheme 配置加载器与领域 DSL（`.sexp` / `.ss` 与 `.json` 并存）**：支持纯数据静态配置、受限可计算配置（宏生成拓扑）与 `scheme-ast` 无转义内联代码；
3. **远程受限程序执行组件（`/user/merak-eval`）**：在业务侧安全承接「远程传输 Scheme 程序并执行」的真实场景（动态风控、查询过滤、路由谓词等）。

---

## 2. Wire 双协议内容协商（JSON 与 `+datum` 并存）

在 Parrot Wire 1.0 中，通过 `TypeKey` 的 `+datum` 后缀与现有 JSON 契约平滑并存：

| 业务通道 | JSON TypeKey（保留默认） | Scheme Datum TypeKey（新增） | 解析安全等级 |
|---|---|---|---|
| Merak-FSM | `bin:merak.fsm.Fire#v1` | `bin:merak.fsm.Fire#v1+datum` | **L0 `DATA_ONLY`** |
| Merak DAG | `bin:merak.graph.Run#v1` | `bin:merak.graph.Run#v1+datum` | **L0 `DATA_ONLY`** |
| Merak Agent | `bin:merak.agent.Invoke#v1` | `bin:merak.agent.Invoke#v1+datum` | **L0 `DATA_ONLY`** |
| 远程受限求值 | `bin:merak.eval.Run#v1` | `bin:merak.eval.Run#v1+datum` | **L1 `RESTRICTED_PURE`**（可配置上限） |

### 编解码行为（`FsmWireCodec` & `MerakWireCodec`）

1. **自动分发与对称回包**：
   - 无 `+datum` 后缀：保持现有 Jackson JSON 解析与回包；
   - 带 `+datum` 后缀：剥离后缀路由到同一业务处理器，调用 `Reader.readDatum`（L0 零求值）解析请求，回包自动用 `Printer.render` 编码为 `respTypeKey + "+datum"`。
2. **`ComponentContext.config` 多格式探测**：
   - 首非空白字符为 `{` → JSON（现有逻辑）；
   - 首非空白字符为 `(` 或 `;` → L0 S-Expr Datum，例如 `((allowedGraphs . ("order-pipeline")) (blockingThreads . 32))`。
3. **Scheme 侧零 JSON 依赖调用示例**：
   ```scheme
   (parrot-ask "parrot://jvm-1/user/fsm-engine"
     (message "bin:merak.fsm.Fire#v1+datum"
       (string->utf8
         (datum->string '((machineId . "order-flow")
                          (instanceId . "ord-001")
                          (eventId . "evt-1")
                          (event . "pay")
                          (payload . ((amount . 120) (sig . #vu8(1 2 3))))))))
     5000)
   ```

---

## 3. Merak & Merak-FSM 配置加载器与领域 DSL

### 3.1 分级加载 API（显式区分 L0 与 L1）

在 `merak-adapter-scheme`（`SchemeGraphConfigLoader`）与 `merak-fsm-scheme`（`SchemeFsmConfigLoader`）中提供明确区分安全等级的入口：

```java
// L0：纯数据配置（.sexp，零求值，等价于 JSON 但支持注释、精确数、#vu8）
ActorAgentGraph g1 = SchemeGraphConfigLoader.loadDatum(path, holder);

// L1：可计算配置 DSL（.ss，使用可配置白名单 EngineSecurityPolicy 求值产出静态 IR）
ActorAgentGraph g2 = SchemeGraphConfigLoader.evalConfig(
    path, holder, EngineSecurityPolicy.restrictedPure());

// 导出规范静态快照 + SHA-256 指纹（用于集群多节点确定性审计）
CanonicalSnapshot snap = SchemeGraphConfigLoader.snapshot(path, EngineSecurityPolicy.restrictedPure());
```

### 3.2 `scheme-ast` 内联代码（告别 JSON 字符串转义地狱）

在 `.ss` 配置中，通过 `quasiquote` 将编译期常量直接注入节点或 Action 的 AST 列表；加载器调用 `Printer.render` 将 AST 转为标准源码并预编译进 `CompiledProgram` 缓存：

```scheme
;; Merak-FSM 可计算配置（order-flow.ss）
(import (rnrs))

(define max-amount 1000)

(define (make-charge-ast limit)
  `((import (rnrs))
    (define (execute-action meta ctx)
      (let ((amt (cdr (assoc 'amount ctx))))
        (if (<= amt ,limit)
            `((ok . #t) (context-updates . ((charged . #t))))
            '((ok . #f) (error . "limit-exceeded")))))))

`((id . "order-flow")
  (states (INIT . initial) (PAID . normal) (DONE . final))
  (transitions
    ((from . INIT) (to . PAID) (event . "pay")
     (action (type . scheme-ast) (ast . ,(make-charge-ast max-amount))))
    ((from . PAID) (to . DONE) (event . "ship"))))
```

同样在 Merak 中可用 `map` / `quasiquote` 动态生成多区域 Fan-out / Fan-in 菱形 DAG，求值完成后产出 100% 静态校验通过的 `ActorAgentGraph`。

---

## 4. 远程传输程序并安全执行组件（`/user/merak-eval`）

在 `merak/adapters/parrot` 中提供可选的 `MerakEvalComponent`（实现 `ComponentSpi`，**默认不部署，需显式开启**），承接远程受限执行场景：

### 4.1 协议格式（`bin:merak.eval.Run#v1+datum`）

```scheme
;; 请求：传输受限 Scheme 程序 + 输入数据 + 期望策略档位
((profile . "L1-COMPUTE")
 (program .
   ((import (only (rnrs base) define let + * - cdr assoc)
            (rnrs lists))
    (define (run input)
      (let ((items (cdr (assoc 'items input)))
            (rate  (cdr (assoc 'discount input))))
        (let ((total (fold-left + 0 items)))
          `((total . ,total) (payable . ,(* total (- 1 rate)))))))))
 (entry . "run")
 (input . ((items . (100 200 50)) (discount . 1/10)))
 (timeoutMs . 150))

;; 响应（bin:merak.eval.Result#v1+datum）
((ok . #t)
 (result . ((total . 350) (payable . 315)))
 (metrics . ((instructions . 428) (allocBytes . 12400) (elapsedMs . 2))))
```

### 4.2 应用侧强保护策略

1. **服务端策略上限钳制（Ceiling Clamp）**：组件部署配置指定 `maxProfile`（如 `L1-COMPUTE`）及自定义白名单覆盖（`allowedOpcodes` / `allowedLibraries` / `maxInstructionBudget` / `maxWallTimeMs`）；调用方请求高于上限的 `profile` 一律返回 `403 merak.eval.profile-denied`。
2. **可选准入鉴权**：支持在部署配置中开启 `requireSignature = true`（Ed25519）或 `allowedProgramHashes`（SHA-256 白名单）；在开放动态规则/查询场景下关闭哈希白名单，完全依托 `parrot-scheme-jvm` 的 L1 指令/原语双层白名单 Verifier 保护。
3. **结构化安全错误码**：
   - `403 merak.eval.opcode-denied`（字节码含非白名单指令）
   - `403 merak.eval.library-denied`（导入非白名单库或绑定）
   - `403 merak.eval.profile-denied`（请求权限超出服务端上限）
   - `429 merak.eval.budget-exceeded`（超出指令/堆/栈配额）
   - `408 merak.eval.timeout`（超时熔断）
   - `400 merak.eval.non-data-result`（返回值非纯 Datum）

---

## 5. 应用层与跨语言实施路线（E2 – E5）

> 语言内核阶段 **E1**（`EngineSecurityPolicy`、库/绑定白名单、`BytecodeVerifier`、`DatumVerifier`）在 `parrot-scheme-jvm` 中实施，详见 `parrot-scheme-jvm/docs/ENGINE-SECURITY-AND-DATA-PROTOCOL.md`。

| 阶段 | 涉及仓库 | 核心交付 |
|---|---|---|
| **E2：Wire `+datum` 双协议** | `merak`、`merak-fsm` | `MerakWireCodec` & `FsmWireCodec` 支持 `+datum` 对称内容协商；`ComponentContext.config` 自动支持 JSON / S-Expr；新增 `(merak datum)` 库 |
| **E3：`/user/merak-eval` 组件** | `merak/adapters/parrot` | `MerakEvalComponent`（依托 E1 的 `EngineSecurityPolicy`）、档位钳制、可选签名/哈希白名单、执行指标与 `parrotDrain()` |
| **E4：配置加载器与 DSL 宏库** | `merak-adapter-scheme`、`merak-fsm-scheme` | `SchemeGraphConfigLoader`、`SchemeFsmConfigLoader`（`loadDatum` + `evalConfig`）、`scheme-ast` 内联编译、规范快照与 `(merak graph dsl)` / `(merak fsm dsl)` |
| **E5：跨语言 S-Expr 1.0** | `parrot`（Rust / Python / Erlang） | 三语言零依赖 S-Expr 1.0 编解码器 + 共享 `golden-vectors.sexp` 黄金向量校验 |


---

## 7. 统一格式无关图编译底座：`GraphDocumentCompiler` × JSON / Scheme 100% 同构等价

为彻底消除 JSON 构图与 Scheme 构图之间的代码重复与能力鸿沟，Merak 在 `merak-runtime-core` 中将图编译职责进行了严格的**职责分离（前端解码 vs. 格式无关 IR 编译）**：

```
┌─────────────────────────────────────────────────────────────────────────┐
│                           格式前端（薄解码层）                           │
│                                                                         │
│   JsonGraphParser (merak-runtime-core)    SchemeGraphParser / Codec     │
│   - 实现 GraphDocumentCodec ("json")       (merak-adapter-scheme)       │
│   - Jackson 严格限额/重键/有限浮点校验    - 实现 GraphDocumentCodec     │
│   - 仅负责 JSON 文本 -> 规范 Values       - L0 DATA_ONLY / L1 PURE DSL  │
│                                           - kebab-case 规范化 + 重键拦截 │
│                                           - (scheme-ast ...) ->         │
│                                             scheme.eval v1 版本化去糖   │
└───────────────────┬────────────────────────────────────┬────────────────┘
                    │ canonical Values                   │ canonical Values
                    ▼                                    ▼
┌─────────────────────────────────────────────────────────────────────────┐
│          共享格式无关图编译核心（merak-runtime-core / merak.graph）      │
│                                                                         │
│   • GraphCompilerLimits   ：统一文档字节、节点/边/任务/深度/绑定限额     │
│   • GraphDocumentCodec    ：格式无关前端解码 SPI                         │
│   • GraphDocumentCompiler ：唯一图 IR 编译真相源（零代码复制）           │
│       - schemaVersion / graphRef / evolutionRegions / inputSchema       │
│       - outputMapping / nodes / dependsOn / 多任务 tasks (TaskRegistry) │
│       - inputBindings / outputSchema / executionPolicy (retry/timeout)  │
│       - controls (ports/join/handledFailureInputs) / fanOuts / loops    │
│       - inheritEvolution / GraphPatch overlay & adjustBindings          │
│   • GraphDocument / GraphPatch：仅依赖 GraphDocumentCompiler & Codec    │
└─────────────────────────────────────────────────────────────────────────┘
```

### 关键架构收益
1. **零重复代码、单一真相源**：`JsonGraphParser` 剥离全部 900+ 行图编译逻辑后仅保留 ~200 行纯 JSON 解码并委托给 `GraphDocumentCompiler`；`SchemeGraphParser` 同样 100% 委托给 `GraphDocumentCompiler`。任何新图原语只需在 `GraphDocumentCompiler` 维护一份，JSON 与 Scheme 立即同步生效。
2. **100% 功能与内容哈希逐字节等价**：同一逻辑图分别用 JSON、Scheme L0 `.sexp`（kebab-case）、Scheme L1 `.ss` 可计算 DSL 编写时，产出的 `GraphDocument.contentHash()`、`GraphPatch.contentHash()` 与 `GraphPlan.definitionHash()` **完全逐字节一致**。
3. **用户键名零污染**：仅对 Merak 规范结构键（如 `schema-version`、`depends-on`、`execution-policy`、`fan-outs`）执行 kebab-case → camelCase 归一化；`config`、`inputBindings`、`outputMapping`、`ports`、`fanOuts`、`loops`、`inputSchema.properties`、`reconnect` 下的用户自定义键名保持 100% 原样。
4. **内联 Scheme AST 可持久化恢复**：通过 `SchemeTaskRegistry.registerSchemeEval(registry, pool)` 注册版本化 `scheme.eval` v`1`，Scheme 图中的 `(scheme-ast ...)` / `(scheme ...)` 语法糖自动去糖为标准版本化 `TaskBinding`，从而无缝支持 `GraphDocument`、`GraphPatch`、`EvolveGraph` 动态演进与 `JdbcRunStore` 跨引擎暂停/恢复。
5. **实测覆盖**：见 [SchemeGraphParserParityAndDurabilityTest.java](../adapters/scheme/src/test/java/merak/scheme/SchemeGraphParserParityAndDurabilityTest.java) 与 [ExampleConfigFilesVerificationTest.java](../adapters/scheme/src/test/java/merak/scheme/ExampleConfigFilesVerificationTest.java)。

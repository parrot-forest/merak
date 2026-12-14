# Merak Scheme 配置 DSL、完整等价构图与远程受限求值示例

本目录展示了 Merak 如何通过**共享格式无关底座 `GraphDocumentCompiler` + `GraphDocumentCodec` SPI** 让 Scheme 构图与 JSON 构图达到 **100% 功能等价、SHA-256 内容哈希逐字节一致**，同时发挥 Lisp **同像性（数据即代码、代码即数据）**与**分层安全策略（L0–L3）**的独特优势：

| 文件 | 安全级别 | 能力层次 | 说明 |
|---|---|---|---|
| [full-graph-document.sexp](full-graph-document.sexp) | `L0 DATA_ONLY` | **完整 `schemaVersion=1` 图文档** | 与 `JsonGraphParser` 100% 等价：含 `input-schema`、`output-mapping`、`input-bindings`、版本化 `TaskRegistry` 任务、内联 `scheme-ast`（自动去糖为 `scheme.eval` v`1`）、`execution-policy`/`retry`、`controls`/`join` |
| [programmable-pipeline-dsl.ss](programmable-pipeline-dsl.ss) | `L1 RESTRICTED_PURE` | **可计算完整 `schemaVersion=1` 图 DSL** | 使用 `let*` / `map` / `quasiquote` 程序化生成多区域版本化节点、重试策略、数据绑定与内联 `scheme-ast` 聚合节点，可直接产出 `GraphDocument` 与可持久化 `PublishedGraph` |
| [runtime-patch.sexp](runtime-patch.sexp) | `L0 DATA_ONLY` | **完整 `patchVersion=1` 结构补丁** | 与 JSON `GraphPatch` 100% 等价：支持 `add-node`、`replace-node`、`remove-node`、`add-edge`、`remove-edge`、`update-bindings`、`replace-region`，可直接用于运行中 `EvolveGraph` 动态演进 |
| [static-dag.sexp](static-dag.sexp) | `L0 DATA_ONLY` | 轻量 DAG 配置 | 简洁 `{name, nodes, edges}` 纯静态 S-Expr DAG 配置，零 `eval` |
| [multi-region-dsl.ss](multi-region-dsl.ss) | `L1 RESTRICTED_PURE` | 轻量可计算 DAG DSL | 自动展开多区域节点与边，并可生成 SHA-256 规范快照 |
| [remote-eval-request.sexp](remote-eval-request.sexp) | `L1-COMPUTE`（远程） | 远程受限求值载荷 | 发往 `/user/merak-eval` 的 `bin:merak.eval.Run#v1+datum` 载荷，无损传输 AST 与精确有理数 `1/10` |

---

## 1. 完整等价 Scheme 构图（与 JSON 共享 `GraphDocumentCompiler`）

```java
try (SchemeExecutionPool pool = new SchemeExecutionPool(4)) {
  TaskRegistry registry = new TaskRegistry();
  // 1) 注册版本化 scheme.eval v1，使内联 (scheme-ast ...) 也能通过版本合同并支持 JdbcRunStore 持久化恢复
  SchemeTaskRegistry.registerSchemeEval(registry, pool);
  // 2) 注册业务 Java 版本化任务（order.validate v1 / order.audit v1 / region.quote v1 ...）

  SchemeGraphParser parser = new SchemeGraphParser(registry);

  // L0 纯数据 .sexp -> GraphDocument（与等价 JSON 的 contentHash 完全一致！）
  GraphDocument fullDoc = parser.parseDocumentDatum(Path.of("examples/scheme-config/full-graph-document.sexp"));
  ActorAgentGraph fullGraph = fullDoc.compile(registry);

  // L1 受限纯计算 .ss DSL -> GraphDocument + 可审计 SHA-256 快照
  GraphDocument dslDoc = parser.parseDocumentDsl(Path.of("examples/scheme-config/programmable-pipeline-dsl.ss"));
  ActorAgentGraph dslGraph = dslDoc.compile(registry);

  // L0 结构补丁 .sexp -> GraphPatch（可直接提交给 GraphEvolutionPolicy / EvolveGraph）
  GraphPatch patch = parser.parsePatchDatum(Path.of("examples/scheme-config/runtime-patch.sexp"));

  // 或直接通过格式无关 SPI 使用共享核心编译器（JSON 与 Scheme 完全对称）：
  GraphDocumentCompiler sharedCompiler = new GraphDocumentCompiler(registry);
  ActorAgentGraph fromJson   = sharedCompiler.compile(jsonText, JsonGraphParser.codec());
  ActorAgentGraph fromScheme = sharedCompiler.compile(sexpText, SchemeGraphCodec.dataOnly());
}
```

## 2. 轻量 `{name, nodes, edges}` DAG 配置（向后兼容）

```java
try (MerakRuntimeHolder holder = new MerakRuntimeHolder()) {
  holder.registerJavaNode("order-loader", () -> ctx -> ctx.setOutput("amount", 1500L));

  ActorAgentGraph staticDag =
      SchemeGraphConfigLoader.loadDatum(Path.of("examples/scheme-config/static-dag.sexp"), holder);

  String dsl = Files.readString(Path.of("examples/scheme-config/multi-region-dsl.ss"));
  SchemeGraphConfigLoader.CanonicalSnapshot snap =
      SchemeGraphConfigLoader.snapshot("multi-region-dsl.ss", dsl, EngineSecurityPolicy.restrictedPure());
  ActorAgentGraph multiRegion =
      SchemeGraphConfigLoader.evalConfig("multi-region-dsl.ss", dsl, EngineSecurityPolicy.restrictedPure(), holder);
}
```

## 3. 通过 `/user/merak-eval` 执行远程传输的 Scheme 程序

服务端启动 `MerakEvalComponent` 时可设置最高安全天花板（如 `EngineSecurityPolicy.restrictedPure()`）以及可选的 `allowedProgramHashes`（SHA-256 白名单）：

```java
MerakEvalComponent evalComponent =
    new MerakEvalComponent(EngineSecurityPolicy.restrictedPure(), Set.of(), 8);
```

详见 [Merak Scheme 数据交换与配置层设计文档](../../docs/SCHEME-DATA-AND-CONFIG-DESIGN.md)。

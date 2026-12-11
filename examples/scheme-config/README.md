# Merak Scheme 配置 DSL 与远程受限求值示例

本目录展示了 Merak 如何利用 `parrot-scheme-jvm` 的**同像性（数据即代码、代码即数据）**与**分层安全策略（L0–L3）**：

| 文件 | 安全级别 | 说明 |
|---|---|---|
| [static-dag.sexp](static-dag.sexp) | `L0 DATA_ONLY` | 纯静态 S-Expr DAG 配置，零 `eval`，通过 `scheme-ast` 直接内联节点 AST |
| [multi-region-dsl.ss](multi-region-dsl.ss) | `L1 RESTRICTED_PURE` | 可计算多区域 Fan-out / Fan-in DAG DSL，自动展开区域节点与边，并可生成 SHA-256 规范快照 |
| [remote-eval-request.sexp](remote-eval-request.sexp) | `L1-COMPUTE`（远程） | 发往 `/user/merak-eval` 的 `bin:merak.eval.Run#v1+datum` 载荷，无损传输 AST 与精确有理数 `1/10` |

## 1. 加载静态 / 可计算 DAG 配置

```java
try (MerakRuntimeHolder holder = new MerakRuntimeHolder()) {
  holder.registerJavaNode("order-loader", () -> ctx -> ctx.setOutput("amount", 1500L));

  // L0 纯数据加载（零求值）
  ActorAgentGraph staticDag =
      SchemeGraphConfigLoader.loadDatum(Path.of("examples/scheme-config/static-dag.sexp"), holder);

  // L1 受限纯计算 DSL + 审计快照
  String dsl = Files.readString(Path.of("examples/scheme-config/multi-region-dsl.ss"));
  SchemeGraphConfigLoader.CanonicalSnapshot snap =
      SchemeGraphConfigLoader.snapshot("multi-region-dsl.ss", dsl, EngineSecurityPolicy.restrictedPure());
  System.out.println("DAG Snapshot SHA-256 = " + snap.sha256());

  ActorAgentGraph multiRegion =
      SchemeGraphConfigLoader.evalConfig("multi-region-dsl.ss", dsl, EngineSecurityPolicy.restrictedPure(), holder);
}
```

## 2. 通过 `/user/merak-eval` 执行远程传输的 Scheme 程序

服务端启动 `MerakEvalComponent` 时可设置最高安全天花板（如 `EngineSecurityPolicy.restrictedPure()`）以及可选的 `allowedProgramHashes`（SHA-256 白名单）：

```java
// 服务端配置（支持 JSON 或 S-Expr）
// ((allowedProgramHashes . ("<sha256-of-approved-program>")))
MerakEvalComponent evalComponent =
    new MerakEvalComponent(EngineSecurityPolicy.restrictedPure(), Set.of(), 8);
```

若客户端越权请求 `L2`/`L3`、导入 `(rnrs files)`、在 `L1-EXPR` 下通过宏走私 `lambda`（`CLOSURE` 指令）、或进入死循环，服务端将在编译/校验/运行各阶段拦截并返回结构化错误码（`merak.eval.profile-denied` / `library-denied` / `opcode-denied` / `budget-exceeded` / `timeout` / `non-data-result`）。

详见 [Merak Scheme 数据交换与配置层设计文档](../../docs/SCHEME-DATA-AND-CONFIG-DESIGN.md)。

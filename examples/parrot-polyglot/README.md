# Parrot 多语言联邦 × Merak × Merak-FSM × Scheme 示例集

本目录提供与 [PARROT-POLYGLOT-INTEGRATION-DESIGN.md](../../docs/PARROT-POLYGLOT-INTEGRATION-DESIGN.md) 配套的跨语言契约黄金向量与组件参考实现：

| 文件 | 语言 / 运行时 | 作用 |
|---|---|---|
| [golden-vectors.json](golden-vectors.json) | 跨语言契约 | Rust / JVM / Scheme / Python / Erlang 共享的 `bin:merak.*#v1` JSON 黄金向量 |
| [golden-vectors.sexp](golden-vectors.sexp) | 跨语言契约 | Rust / JVM / Scheme / Python / Erlang 共享的 Parrot S-Expr 1.0（`+datum`）L0 纯数据黄金向量 |
| [order_orchestrator.ss](order_orchestrator.ss) | Scheme Actor (`parrot-scheme-jvm`) | 模式 B 编排 Actor：同时 `(import (parrot actor) (merak) (merak fsm) (merak json))` |
| [merak_risk_comp.py](merak_risk_comp.py) | Python / Ray 组件 | 响应 `bin:merak.risk.Assess#v1`，带 `AsyncTraceActor` 因果追踪 |
| [merak_session_comp.erl](merak_session_comp.erl) | Erlang / BEAM 组件 | 响应 `bin:merak.session.Notify#v1`，演示 OTP 27 `json` 解码与 ETS 状态 |

更多 Scheme 配置 DSL 与 `/user/merak-eval` 远程受限求值示例，见 [../scheme-config/README.md](../scheme-config/README.md) 及 [SCHEME-DATA-AND-CONFIG-DESIGN.md](../../docs/SCHEME-DATA-AND-CONFIG-DESIGN.md)。

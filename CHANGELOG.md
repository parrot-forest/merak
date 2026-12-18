# Changelog

All notable changes to **Merak** are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [2.0.1]

- Preserve FIFO progress across worker handoff without changing overload rejection for new jobs.
- Keep completed Parrot results visible while finalizing leases and verify approval checkpoints before crash tests.
- Use Parrot Protocol JVM 0.1.1 for Java 17 compatibility.

## [2.0.0] - 2026-12-16

### Highlights
- **First Maven Central Release under `io.github.parrot-forest`**: Published `merak-bom` and all core, cluster, and adapter modules (`2.0.0`) with GPG signatures, sources, and Javadocs.
- **Unified Graph Runtime & Pluggable Coordination**:
  - Single entry point `merak.MerakEngine` unifying programmatic graphs (`ActorAgentGraph`), JSON/Scheme declarative graphs, and legacy `MerakStrategyTask` pipelines.
  - Pluggable coordination backends (`merak-runtime-akka`, `merak-runtime-executor`) and execution profiles (platform threads, native async `AsyncTask`, and JDK 21 bounded virtual dispatch).
- **Runtime Graph Evolution & Durable Execution**:
  - Dynamic topology evolution (`GraphDocument`, `GraphPatch`, `evolvingNode`, `fanOutNode`, `loopNode`) with atomic queuing withdrawal, stop-proof fencing, authorization callbacks, and approval gates.
  - Durable JDBC execution (`JdbcRunStore` schema v2) with revision CAS, owner-epoch fencing, event deduplication, bounded outbox, `suspend`/`resume`, transactional task state, and terminal reconciliation.
- **Agent Runtime, Agent Kit & Dynamic Multi-Agent Teams**:
  - First-class Agent control graph (`AgentJobs`), per-call approval binding, bounded token/cost/concurrency ledgers, and optional model-driven graph evolution (`AgentGraphPolicy`).
  - Named multi-agent sessions with JDBC durability (`AgentJobs.durableGraph` / `resumableGraph`), `DynamicTeamCoordinator`, `BudgetSlice` atomic budget partitioning, and durable `PeerMailbox`.
  - Optional `merak-adapter-agent-kit` (versioned Workspace tools, container sandbox, lossless branching JSONL `SessionTreeStore`, `ContextCompactor`, `SKILL.md` registry, hooks, workflow blueprints) and `merak-adapter-mcp` (MCP protocol `initialize` handshake, Streamable HTTP SSE, schema pinning).
  - External model framework adapters (`merak-spring-ai`, `merak-langchain4j`, `merak-agentscope`) enforcing single-turn completion without bypassing Merak approval or budget controls.
- **Pluggable Remote & Cluster Execution**:
  - Neutral cluster SPI (`merak-cluster-api`) with `ExecutionPlacement` declarative remote node routing and JDBC owner-epoch lease fencing.
  - `merak-cluster-parrot` (Parrot Wire 1.0 & HTTP worker pool) and `merak-cluster-akka` (Akka Typed Cluster Sharding + Receptionist).
- **Scheme & Parrot Polyglot Ecosystem**:
  - Shared data-driven `GraphDocumentCompiler` + `GraphDocumentCodec` architecture powering both JSON (`JsonGraphParser`) and Scheme (`SchemeGraphParser` / L0 `.sexp` / L1 `.ss` in `merak-adapter-scheme`).
  - Bidirectional Scheme host library `(merak)` and Parrot Wire 1.0 multi-language federation adapter (`merak-adapter-parrot`, exposing `/user/merak-graph`, `/user/merak-agent`, and sandboxed `/user/merak-eval`).

### Breaking Changes (from 1.x)
- Coordinates changed to `io.github.parrot-forest:merak-*:2.0.0`.
- Legacy 1.x APIs, configuration formats, and `JdbcRunStore` schema v1 are not forward-compatible; see [MIGRATION.md](MIGRATION.md) and [docs/LOW-LEVEL-MIGRATION.md](docs/LOW-LEVEL-MIGRATION.md).
- JSON graph documents require explicit `schemaVersion: 1`; `GraphPlan` exports format 17; Agent actions use format 3.

### Verification Summary
- Core runtime, pluggable backends, dynamic graph evolution, durable crash-recovery (`SIGKILL`), Agent Kit, MCP, dynamic teams, cluster failover, and polyglot interop verified across JDK 17 and JDK 21. See [TESTING.md](TESTING.md) and [docs/TASKS.md](docs/TASKS.md) for detailed test reports.

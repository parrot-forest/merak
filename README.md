# Merak（ActorAgentGraph）

Merak 是独立的 Java 任务图执行库。**唯一入口是 `merak.MerakEngine`**，代码构图、JSON 构图和策略节点全部在同一运行时执行，共用参数、结果、超时、取消、线程池和资源回收机制。

源码仓库：[parrot-forest/merak](https://github.com/parrot-forest/merak)。

2026-12-07新增[全面压力与优化计划](docs/LOAD-PERFORMANCE-EXECUTION-PLAN.md)，
实测与Actor/线程数量优势的边界见[性能和容量结果](docs/LOAD-PERFORMANCE-RESULTS.md)。
任务状态与原始证据分开核对，不以Actor模型名称推断吞吐或容量优势。

可替换运行时的当前接入方式见[中文接入指南](docs/PLUGGABLE-RUNTIME-GUIDE.md)，设计与逐项验收见[技术方案](docs/PLUGGABLE-RUNTIME-DESIGN.md)和[执行计划](docs/PLUGGABLE-RUNTIME-EXECUTION-PLAN.md)。
共享核心、AKKA/EXECUTOR协调后端、平台/原生异步/受限虚拟执行、宿主路由与跨后端接管已通过当前v13完整19阶段功能资格及实际API、模块路径和六配置同业务浏览器核验。
当前为`2.0.0-SNAPSHOT`本地交付候选，功能、性能、长稳和双JDK独立交付分别核验；运行时资格按同候选分别验收；全24项当前状态、最终计划及源码/制品和成功/失败摘要由任务清单与本地交付封套固定。旧API、配置与持久格式不保留兼容读取。

原核心交付候选已通过双JDK完整库各4494项、默认/宿主全部真实JAR消费者各330项、
同build覆盖率及1509个JUnit方法对账，C03至C22需求审计核1299原件通过。
原核心制品的完整成本、真实一小时长稳及独立交付均已验收，原149项任务全部已验证。
历史1.x制品、交付清单和验证原件单独本地归档，不随当前源码包分发。
实际状态和逐项验收来源以[总任务清单](docs/TASKS.md)及当前证据批次为准。
完整原始日志、历史失败和检查点单独本地归档，不进入源码仓库。

新增可选的[外部调用与模型框架适配模块](adapters/README.md)：公共调用接口、受限平台/
虚拟线程卸载，以及 Spring AI、LangChain4j、AgentScope Java 单轮模型接入。
适配模块面向共享核心，框架不接管 Merak 的 Agent、工具审批或图执行。
该历史批次新增9项独立跟踪；结果见[适配验收](docs/EXTERNAL-ADAPTERS-VERIFICATION.md)，
原核心历史测试数不作为新模块完成证据。

另提供可选的 **Scheme 双向集成与 Parrot 多语言联邦适配模块**（`adapters/scheme`、`adapters/parrot`）：
- **Scheme 双向集成与配置 DSL**：支持用 R6RS Scheme 编排 Merak DAG/Agent、用 Scheme 实现节点/工具逻辑，以及基于同像性的 L0 `.sexp` / L1 `.ss` 可计算配置（`SchemeGraphConfigLoader` + `(merak datum)`），详见 [Scheme 集成设计](docs/SCHEME-INTEGRATION-DESIGN.md)、[Scheme 数据与配置层设计](docs/SCHEME-DATA-AND-CONFIG-DESIGN.md) 与 [examples/scheme-config/](examples/scheme-config/README.md)。
- **Parrot 多语言联邦与远程安全求值**：暴露 `/user/merak-graph`、`/user/merak-agent` 与 `/user/merak-eval`（受限字节码白名单远程求值），全面支持 JSON 与 `+datum` 双协议，详见 [Parrot 多语言联邦集成设计](docs/PARROT-POLYGLOT-INTEGRATION-DESIGN.md) 与 [examples/parrot-polyglot/](examples/parrot-polyglot/README.md)。
- **全能 Agent 套件、动态多 Agent 与可插拔远程/集群模式**：
  - **多 Agent 持久恢复与动态团队**（`merak.agent` / `merak.agent.team`）：支持 `AgentJobs.durableGraph` / `resumableGraph`（JDBC 崩溃接管与 `RESUME` 跨轮记忆续聊）、`AgentTeamPolicy` 动态扩编与拓扑编排、`BudgetSlice` 父子预算原子切分与 `PeerMailbox` 结构化协作；
  - **第一层 Agent 能力套件**（`adapters/agent-kit`、`adapters/mcp`）：版本化 Workspace 工具（`fs.read`/`write`/`edit`/`glob`/`grep`/`shell.bash` + 路径越狱/容器沙箱）、无损可分支 JSONL 会话树与上下文压缩、`SKILL.md` 技能目录、图内 Hooks、模型动态拓扑蓝图及 MCP Schema 冻结防漂移适配；
  - **可插拔远程与集群模式**（`modules/cluster-api`、`modules/cluster-parrot`、`modules/cluster-akka`）：中立集群 SPI + JDBC 代际 Fencing 租约，同时支持 **Parrot 原生控制面集群**、**Akka Typed Cluster Sharding + Receptionist（禁 Java 序列化）** 以及 **Akka/Parrot 混合叠加模式**。完整架构见 [全能 Agent、动态团队与集群架构设计](docs/AGENT-TEAM-AND-CLUSTER-DESIGN.md)，从零到生产实战教程见 [Agent、动态团队与集群使用指南](docs/agent-cluster-guide/README.md)，全生态 Scheme/Actor/Merak/Merak-FSM 双向互调指南见 [全生态双向互调实战指南](docs/ECOSYSTEM-INTEROP-GUIDE.md)，一键可运行 5 合 1 演示工程见 [examples/agent-cluster/](examples/agent-cluster/README.md)。

运行中的节点和Agent可返回本次才定义的图结构。`GraphDocument`/`evolvingNode`支持新子图、自身重写和同run的新图段；`GraphPatch`原子修改未来节点、依赖、区域与输入绑定，包含worker领取前的排队撤回及已启动节点的显式停止确认。完整接入和迁移见[运行时动态图指南](docs/RUNTIME-GRAPH-EVOLUTION-USAGE.md)，代码见[RuntimeGraphExample](examples/consumer/src/main/java/example/RuntimeGraphExample.java)、[RuntimePatchExample](examples/consumer/src/main/java/example/RuntimePatchExample.java)及[AgentRuntimeGraphExample](examples/consumer/src/main/java/example/AgentRuntimeGraphExample.java)。

句柄的 `plan()` 保留初始计划，`effectivePlan(scope)` 和 `topologySnapshot(scope, afterRevision)` 查询当前结构；`graphEvolutions(cursor, limit, maxBytes)` 提供有界纯元数据分页，见[运行时结构查询](docs/GRAPH-EVOLUTION-OBSERVABILITY.md)。四模式共用原权限、审批、预算、持久事务与取消；实际工具仍逐参数授权及结算。生成结构、模型/工具效果、停止证明、接管、归档退休与墓碑已通过分层及真实强杀验收。完整功能、成本、长稳和独立交付分别留证，不能据功能通过宣称全部完成。

现有能力分析与优化、统一运行时、异步/动态图、Agent及可选持久恢复已按阶段验收。最终性能、长稳与交付进展以[总任务清单](docs/TASKS.md)的实际证据为准，完整方案见[修改执行计划](docs/EXECUTION-PLAN.md)。

任务状态和验收证据统一维护在 [项目跟踪](docs/TODO-MASTER.md)，[总任务清单](docs/TASKS.md) 是唯一状态来源。在保留进度来源与原件的本机工作区启动页面：`python3 tools/progress_tracker.py --root . serve`。独立构建源码ZIP不复制实时进度状态，交付封套另附完成状态保存点及离线页。

## 依赖与环境

要求 JDK 17 及以上、Maven 3.8 及以上。所有依赖均为 Maven Central 公开包，不依赖业务框架、配置中心、数据库或私有父工程。日志实现由宿主应用提供。

编译前先检查`mvn -version`中的Java版本；终端的`JAVA_HOME`或IDE的Maven Runner
若仍指向JDK8，`sealed`、`record`等语法会被误报为大量语法错误。项目在`validate`
阶段检查实际运行Maven的JDK，低于17会直接给出明确提示。

macOS通过Homebrew安装JDK17时，可在当前终端执行：

```sh
export JAVA_HOME="$(brew --prefix openjdk@17)/libexec/openjdk.jdk/Contents/Home"
export PATH="$JAVA_HOME/bin:$PATH"
mvn -version
mvn -s .mvn/settings.xml compile
```

确认输出显示Java17或更高版本后再构建。在IDE中同时将Project SDK、Maven Importer
和Maven Runner的JDK设为17或更高版本。编译目标仍为Java17。

```xml
<dependency>
  <groupId>io.github.actoragentgraph</groupId>
  <artifactId>merak-runtime-core</artifactId>
  <version>2.0.0-SNAPSHOT</version>
</dependency>
<dependency>
  <groupId>io.github.actoragentgraph</groupId>
  <artifactId>merak-runtime-akka</artifactId>
  <version>2.0.0-SNAPSHOT</version>
</dependency>
```

当前版本已在本地构建验证，未发布到远程仓库。使用自己的 Maven 发布配置即可发布二进制、源码、Javadoc JAR 和 POM；项目不包含凭证。

## 真实小说协作示例

[共著小说工作台](examples/novelist/README.md)是独立Java17应用，使用真实模型进行
主题、章节、角色和性格的多轮引导，再由策划、人物、作者和审校协作写作与修订。
支持逐次审批的资料检索、真实Python断言、手稿编辑、历史版本和Markdown导出。
默认模型为`deepseek-v4-flash-v2`，凭证只由宿主私有配置提供。
启动及验证见示例README，执行范围见[小说示例计划](docs/NOVELIST-EXECUTION-PLAN.md)。

同一run需要多个Agent时，使用`AgentJobs.graph(definition, sessionName)`隔离会话，
通过原FanOut嵌入并使用`AgentEvent.latestUsage(handle, sessionName)`查询独立用量。
每个实际调用的sessionName唯一；原无名字入口行为保持不变，命名图首期不声明持久恢复。

## 一个完整例子

```java
import merak.MerakEngine;
import merak.api.MerakJob;
import merak.api.Values;
import merak.graph.ActorAgentGraph;
import java.util.List;

var graph = ActorAgentGraph.builder()
    .node("left", List.of(), () -> ctx -> ctx.setOutput("value", 12))
    .node("right", List.of(), () -> ctx -> ctx.setOutput("value", 30))
    .node("sum", List.of("left", "right"), () -> ctx -> {
        int answer = ctx.input("left").require("value", Integer.class)
                   + ctx.input("right").require("value", Integer.class);
        ctx.setResult("answer", answer);
    })
    .build();

try (var engine = MerakEngine.createAndStart()) {
    var job = MerakJob.of("sum_job", graph)
        .withParameters(Values.of("requestId", "r1"));
    var result = engine.submit(job).await();
    if (result.isFailed()) throw new IllegalStateException("任务失败", result.cause());
    System.out.println(result.result().require("answer", Integer.class)); // 42
}
```

图支持多根、多终点、分支并行和依赖汇合。每个节点可添加多个 Task 工厂，节点内部按顺序执行；默认ALL_SUCCESS等待所有前驱成功。受控节点另支持条件出口、显式SKIPPED及三类join，详见[分支与汇合](docs/BRANCHES-AND-JOINS.md)。节点名支持字母、数字、下划线、点和连字符，不要求连续编号。空图、静态依赖环、重复节点、重复依赖和缺失依赖会被拒绝；有限重复通过显式Loop执行。

## 只需认识这些类型

| 类型 | 用途 |
|---|---|
| `merak.MerakEngine` | 创建引擎、提交任务、查询负载、取消和关闭 |
| `merak.MerakConfigurator` | 工作线程、队列、并发 Job 上限和默认配置 |
| `merak.api.MerakJob` | 一次提交的图、参数和超时 |
| `merak.api.MerakJobResult` | 同一套终态、节点输出、结果和异常 |
| `merak.api.Task` | 可用 lambda 实现的任务接口 |
| `merak.api.MerakTaskContext` | 普通 Task 和策略子类共用的执行上下文 |
| `merak.graph.ActorAgentGraph` | 图定义与 Builder；这里没有另一个引擎 |
| `merak.graph.TaskRegistry` / `JsonGraphParser` | 注册任务工厂并从 JSON 构图 |
| `merak.ExtensionRegistry` | 固定引擎实例的策略Task、parser和scheduler快照及每次编译工厂 |
| `merak.graph.GraphRegistry` / `PublishedGraph` | 校验后发布图版本、切换alias和固定确切图引用 |
| `merak.graph.StrategyGraphs` | 显式编译策略Dag，保留完整逻辑流水线、节点钩子和版本声明 |

Task 的生命周期为 `preExecute → execute → postExecute`。pre 返回 false 时跳过 execute，但仍调用 post；pre 抛错时不调用 post；execute 抛错时会调用 post，post 的异常保留为 suppressed。任何任务未处理的失败都会终止 Job，并请求取消其他分支，不会吞掉异常继续运行。

策略 Task 额外在验证通过后调用 `onReceiveTaskInputs`，post 正常结束后调用 `onSendExecuteTaskOutput`；这两个钩子现在实际生效，输入钩子失败不进入 pre/post，输出钩子失败使该节点失败。钩子 payload 为 `Values` 快照，输入整数表仅包含显式整数别名，全部命名输入仍通过上下文读取。策略 Dag 的节点级 `onInput` 按依赖声明顺序逐条调用，再调用完整输入集钩子；输出钩子通过上下文写入的值会发布。监控使用隔离的事件观察API。

工厂应该为每次执行创建新的有状态 Task。多个请求可以重用不可变图定义；同一个可变 MerakJob 不能并发提交。参数容器在提交时快照，任意业务对象仍是浅引用，共享对象的线程安全由应用负责。

## 上下文与结果

- `ctx.parameters()`：本次运行参数。
- `ctx.boundInputs()`：显式绑定得到的本节点命名输入，与原参数和前驱输入分开保存。
- `ctx.input("节点名")`：指定直接前驱的输出。
- `ctx.setOutput("key", value)`：写出当前节点输出，后继节点可读取。
- `ctx.output()`：当前流水线已经产生的输出快照，后面的 Task 可以继续处理。
- `ctx.setResult("key", value)`：贡献 Job 结果。
- `ctx.inheritedResult()`：当前节点的祖先节点已经贡献的结果。
- `ctx.checkCancelled()` / `isCancelled()`：协作取消。
- `setOutputInteger()`、`setResultObject()`、`getJobParameter()` 等类型化方法同样可用。

`Values` 的 Map 容器不可修改，业务对象不会深拷贝，命名键和值不能为 null。不同节点的结果键冲突时，按图声明顺序由后声明节点覆盖，避免完成顺序影响结果。失败、取消和超时时保留已成功节点的输出及结果；失败节点的局部写入不作为成功贡献发布。

`ctx.result()` 只包含当前节点流水线的局部贡献；`getResult*()` 类型化读取方法可读取祖先结果，并优先读取当前节点已写的同名值。读取祖先不会把它重新发布为本节点贡献。

`result.result()` 和 `result.getInteger("key")` 等类型化方法读取同一个结果数据。终态只有 `SUCCEEDED`、`FAILED`、`TIMED_OUT`、`CANCELLED`。

引擎发布的终态容器不可修改，调用其 `set*`、`from` 或 `replace` 会抛出 `UnsupportedOperationException`；需要可变数据时使用 `result.result().toValueMap()` 创建浅复制。异常通过 `cause()`、`exception()` 或失败子类型的 `getException()` 读取，不写入默认业务槽。`elapsed()` 为实际耗时，`configuredTimeout()` 为配置的超时阈值。

常用操作对应关系：

| 需要 | 命名API | 类型化API |
|---|---|---|
| 读参数 | `ctx.parameters().require("count", Integer.class)` | `ctx.getJobParameter().getInteger("count").get()` |
| 读直接前驱 | `ctx.input("source").require("count", Integer.class)` | 显式`node.7`对应`ctx.inputIsInteger(7,"count").get()` |
| 发布输出 | `ctx.setOutput("count", 1)` | `ctx.setOutputInteger("count", 1)` |
| 贡献结果 | `ctx.setResult("count", 1)` | `ctx.setResultInteger("count", 1)` |
| 读祖先/局部 | `ctx.inheritedResult()`与`ctx.result()`分别读取 | `ctx.getResultInteger("count")`优先本地，再读祖先 |

默认槽由不带key的类型化setter写入，与命名键独立。`Values.mergeAll`按传入顺序合并不可变快照；空默认槽不覆盖已有默认槽。`Values.copyTo`合并到调用方可变容器并复制默认槽，包括null。容器的`toString()`只显示数量和标志，不输出业务值。

## 策略子类直接混入任务图

已有 `MerakStrategyTask`、`MerakStrategyStartTask`、`MerakStrategyEndTask` 子类也实现统一的 Task 接口，可直接放入同一个 Builder 或注册表：

```java
class DoubleValue extends merak.api.MerakStrategyTask {
    public boolean preExecute(merak.api.MerakTaskContext ctx) { return true; }
    public void postExecute(merak.api.MerakTaskContext ctx) { }
    public void execute(merak.api.MerakTaskContext ctx) {
        ctx.setOutput("value", ctx.input("source").require("value", Integer.class) * 2);
    }
}

var graph = ActorAgentGraph.builder()
    .node("source", List.of(), () -> ctx -> ctx.setOutput("value", 21))
    .node("double", List.of("source"), DoubleValue::new)
    .build();
```

策略子类和 lambda 可以在同一个节点流水线中交替执行，使用相同的 `MerakTaskContext`。已有 `TaskNode` / `Dag` 构造代码也可以通过 `job.setJobDSL(new MerakJobDSL(dag))` 提交；自定义 `DSLParser` 和 `DAGScheduler` 在提交时把节点编译成统一图，不会启动其他执行器。

策略pre/execute/post复用本节点API视图，验证仍在每次执行前调用一次。低层策略Task使用`taskId()`前必须初始化策略名；遗漏时抛`IllegalStateException`，不依赖JVM是否开启assert。策略类型通过实例`ExtensionRegistry`登记，支持类的public static TASK_TYPE及显式别名；配置构建时固定扩展快照，parser通过`parse(dsl, extensions)`显式接收该快照。后续源表修改仅供新配置使用，不改变已构建的配置或引擎。`TaskRegistry`是JSON的实例注册表。详见[低层迁移说明](docs/LOW-LEVEL-MIGRATION.md)。

`MerakEngine.createAndStart(config.toBuilder().extensions(extensionRegistry).build())`显式选择实例扩展，`engine.extensions()`读取只读快照并可在宿主线程构造策略Task。用registerParserFactory/registerSchedulerFactory每次编译创建独立扩展，启动不试构造；单例parser和scheduler均串行调用且锁等待可取消。需要注解发现时，宿主显式调用`new ExtensionRegistry().discoverTasks("example.tasks")`并放入配置；空包、重复包和通配符会在扫描前拒绝；默认启动不扫描任务，配置构建时即固定只读快照。完整合同见[实例扩展](docs/EXTENSION-REGISTRY.md)和独立JAR例子[InstanceExtensionsExample.java](examples/consumer/src/main/java/example/InstanceExtensionsExample.java)。

策略 Dag 中保留起点 0、终点 -1 和整数前驱输入方法；新图使用命名输入更直观。策略 Dag 的输入输出边必须双向一致，每个请求应创建新的可变节点。静态图不支持执行期间改路由或自定义就绪检测器，提交时会明确拒绝。详细迁移规则在 [MIGRATION.md](MIGRATION.md)。

整数输入只接受显式数字节点名或 `node.N`，其他名称仅通过 `input("名称")` 读取，不自动编号。一个输入集中出现映射到同一整数的两个名称会在构图时失败，业务任务尚未执行。命名节点没有整数 `getTaskIndex()`，请使用 `nodeId()`。运行参数为只读快照；策略代码图和策略 Dag 均可读取参数、ExtData、管理元信息及起止钩子。

`graph.plan()`提供只读计划，`handle.plan()`在本次运行编译成功后返回实际计划；`plan.toJson()`导出结构与可取得的任务绑定元数据，不序列化工厂或业务数据。`MerakJob.generated(name, generator)`可在编译池根据本次参数快照生成完整图，共用原预算、准入和运行时。真实示例见[GeneratedGraphExample.java](examples/consumer/src/main/java/example/GeneratedGraphExample.java)，结构比较与版本身份的边界见[统一图计划](docs/GRAPH-PLAN.md)。

提交时会复制策略 Dag 的边数组和流水线列表，执行不会读取之后修改的原节点，也不把运行输入计数写回原定义。标准节点保留显式提供的 Task 对象引用，任意业务对象不会被反射深复制；并发使用时应提供新 Task，重叠执行同一个可变策略 Task 会失败。自定义 TaskNode 使用 `dag.addTaskNode(definition, runFactory)` 提供每次运行的新节点和 Task；工厂返回的类型、边、编号和流水线类型必须匹配编译定义，节点实例不得复用。工厂在工作线程运行，其失败只会在实际调用时发现。

## JSON 构图

```java
var registry = new merak.graph.TaskRegistry()
    .registerVersion(
        merak.graph.TaskDescriptor.inMemory("constant", "1"),
        configuration -> context -> context.setOutput(
            "value", configuration.require("value", Integer.class)))
    .registerVersion(
        merak.graph.TaskDescriptor.inMemory("double", "1"),
        configuration -> context -> context.setOutput(
            "value", context.input("source").require("value", Integer.class) * 2));
var graph = new merak.graph.JsonGraphParser(registry).parse(json);
var job = MerakJob.of("json_job", graph);
```

```json
{"schemaVersion":1,"nodes":[
  {"id":"source","tasks":[{"type":"constant","version":"1","config":{"value":21}}]},
  {"id":"double","dependsOn":["source"],"tasks":[{"type":"double","version":"1"}]}
]}
```

JSON 只引用显式注册的任务名，不执行脚本或按任意类名加载代码。解析器拒绝未知字段、重复 JSON 属性、尾随文档和不合法的图；配置中的集合递归冻结。注册表按实例隔离。

版本化任务用`registerVersion(TaskDescriptor, factory)`登记，以TaskReference或JSON任务version字段选择确切版本。配置在工厂创建前按JSON Schema 2020-12校验并深冻结，不选择隐式latest；任务登记只有确切版本；匿名内存任务直接使用代码图的Supplier，不通过JSON注册表。描述包含效果与恢复声明，计划保留类型、版本和schema摘要，但声明不等于已经支持持久恢复。详见[任务注册合同](docs/TASK-REGISTRY.md)和实际JAR示例[VersionedTaskExample.java](examples/consumer/src/main/java/example/VersionedTaskExample.java)。

默认解析限制为 UTF-8 文档 1 MiB、10,000 节点、100,000 条边及任务总数、每节点 128 个任务、JSON 深度 64、字符串及属性名 65,536 字符、数值 token 128 字符、节点名及任务类型 256 字符。可通过 `JsonGraphParser.Limits.defaults().toBuilder()` 调整，再传给 `new JsonGraphParser(registry, limits)`。深度包含整个JSON文档，错误含JSON Pointer或语法行列号，长路径截断为512字符，不携带原始token异常链。

JSON整数按范围提供Integer、Long或BigInteger，浮点保持Double（包含负零）；溢出为无穷或非零数下溢为零时明确拒绝。解析与结构校验不调用任务工厂，配置校验通过后才在实际执行中创建Task。

显式整数`schemaVersion=1`支持图参数schema、节点inputBindings/inputSchema/outputMapping/outputSchema及图outputMapping。节点值引用自动加入依赖；必需输入缺失在目标工厂前失败，输出验证通过后才发布。图输出投影不裁剪独立组件，失败、取消和超时只投影已有成功贡献并保留原原因。绑定总数默认上限100000，可调整maxBindings。完整语义见[图绑定合同](docs/GRAPH-BINDINGS.md)和独立JAR示例[GraphBindingsExample.java](examples/consumer/src/main/java/example/GraphBindingsExample.java)。

已有图（包括已编译策略图）可调用`graph.withOutputMapping(mapping)`得到新的投影定义；保留输入schema、原GraphLimits和节点工厂，空映射表示显式空结果。原图不变，新图清除旧发布引用，须重新准备版本身份。

版本化任务图可经GraphRegistry纯校验发布，GraphReference固定图版本、声明hash及handlerVersion。`MerakJob.referenced(name, registry.selectAlias(id, alias))`在每次提交时解析并固定版本，alias切换和回退只影响新提交；`handle.graphReference()`读取本次确切引用。JSON graphRef显式核对完整身份，当前计划格式为15，含配置/策略元数据、控制声明、动态模板和限额。匿名/无版本工厂不自动取得发布身份。详见[图发布合同](docs/GRAPH-PUBLICATION.md)和[独立JAR示例](examples/consumer/src/main/java/example/GraphPublicationExample.java)。

策略Dag的逻辑Task流水线已完整进入计划，并与外层executionFactoryCount分开计数；任务限额也覆盖内部槽位。用StrategyTaskDeclaration/StrategyNodeDeclaration及addDeclaredTaskNode让运行工厂接收冻结配置，再由StrategyGraphs.compile编译和发布。原钩子与任务顺序保留，声明式工厂不得复用节点或Task；未声明匿名工厂仅具备明确的内存合同，计划绑定标为OPAQUE，不能据此发布或恢复。详见[策略元数据合同](docs/STRATEGY-METADATA.md)和[策略发布JAR示例](examples/consumer/src/main/java/example/StrategyPublicationExample.java)。

## 异步、取消与关闭

```java
var handle = engine.submit(job.withTimeout(java.time.Duration.ofSeconds(2)));
handle.completion().thenAccept(result -> System.out.println(result.status()));
handle.cancel();
```

`submit()` 返回统一的 JobHandle；`handle.await()`同步等待，`handle.completion()`提供异步完成视图。取消返回 true 表示已接受请求，任务完成仍可能赢得竞态。返回的 Future 是完成视图，对它调用 cancel 不会取消引擎中的 Job，应使用 handle.cancel 或 engine.cancel(jobId)。

默认 Job 运行超时统一为 30 秒，`Duration.ZERO` 表示无限等待。从接收提交开始，输入快照、编译排队、parser/scheduler、工作排队和任务执行消耗同一单调总预算；编译完成和任务完成在提交结果前复核预算。同步调用线程被中断时，引擎请求取消并保留中断标志，向调用方抛出 InterruptedException。

`submit()`在有界接收并复制输入容器后返回句柄，编译在专用池执行，不等待自定义parser完成。`handle.snapshot()`提供不可变的ACCEPTED、COMPILING、RUNNING、WAITING和四种终态快照；异步请求在途时仍为RUNNING，仅剩外部事件及其祖先子运行等待时为WAITING。`handle.identitySnapshot()`提供节点attempt与协议拒绝诊断，`ctx.attemptIdentity()`供任务关联本次尝试。终态不可逆；句柄不会恢复成活动运行。

`handle.nodeSnapshots()`按图声明序提供只读节点状态，区分PENDING、READY、QUEUED、RUNNING、ASYNC_WAIT、CHILD_WAIT、WAITING_EVENT、RETRY_WAIT和终态，并保存最近attempt与累计次数。普通内存查询按需复制索引，跨节点不是事务快照；此前读到的快照不会改变。编译未成功时索引为空。持久提交的查询读取最后确认的不可变视图，等待消费和ACCEPTED经过存储事务确认。

`ActorAgentGraph.Builder.policyNode`及`configuredNode`接收`NodeExecutionPolicy`，支持流水线的尝试超时、每次尝试初始及异步续跑的排队预算和有界`RetryPolicy`。默认不重试；重试要求版本化安全效果合同及每尝试新实例，失败局部数据不提交。退避使用所选后端定时服务，不占工作线程。节点总预算与原作业deadline共同约束后续尝试，取消和旧尝试迟到不能改写终态。实际JAR示例见[NodeExecutionPolicyExample.java](examples/consumer/src/main/java/example/NodeExecutionPolicyExample.java)，完整合同见[节点执行策略](docs/NODE-EXECUTION-POLICY.md)；当前计划格式17显式包含执行配置、停止合同、扇出/循环模板与限额及节点控制，发布引用按当前摘要准备。

`AsyncTask extends Task`的`executeAsync(AsyncTaskContext)`返回`CompletionStage<TaskOutcome>`。异步输入只读，完成回调仅提交信号，合并结果、post及后续流水线仍在原有界worker池运行。等待不占worker；取消后即使外部stage未完成也请求一次post。异步完成后排队会独立执行`queueTimeout`，超时阶段为`CONTINUATION_QUEUE`，按`QUEUE_TIMEOUT`分类；终态交付后清理登记仍保留到post结束。关闭先在总预算内排空收尾，无法排空明确失败。容量见`engine.asyncStatistics()`，不证明底层请求停止。示例见[AsyncTaskExample.java](examples/consumer/src/main/java/example/AsyncTaskExample.java)和[续跑排队超时示例](examples/consumer/src/main/java/example/AsyncContinuationQueueExample.java)，完整生命周期、策略节点和资源边界见[异步任务合同](docs/ASYNC-TASKS.md)。

同一运行的ASYNC_WAIT也释放逻辑worker调度窗口，允许更多已就绪请求发起；仍受Actor、异步登记、外部请求、累计尝试和worker队列额度约束。单worker同时保留32个未完成请求并执行其它作业的真实JAR示例见[AsyncWindowExample.java](examples/consumer/src/main/java/example/AsyncWindowExample.java)。

动态子图通过同一MerakJob执行：fanOutNode声明有限孩子模板，任务返回FanOutRequest；loopNode声明轮次模板，任务返回LoopRequest，轮次子图以LoopStep明确继续或结束。父节点等待释放worker和Actor许可，所有子scope共用原预算、取消、身份与事件流；不会启动第二个引擎。有限扇出支持稳定输入序聚合和双失败政策，循环限制累计轮数/节点和carry/历史大小，父重试不返还已花费额度。合同与真实JAR示例见[有限动态子图](docs/FAN-OUT.md)、[显式有界循环](docs/LOOPS.md)。

生成图可通过`AgentGraphPolicy.of(evolution, adapters)`显式使用原Agent工具：实际前驱输出绑定为工具参数，每次写工具独立审批，原调用/费用/并发账本继续累计。接入方式及恢复边界见[生成图工具合同](docs/AGENT-GRAPH-TOOLS.md)，四模式真实JAR示例见[AgentGraphToolExample.java](examples/consumer/src/main/java/example/AgentGraphToolExample.java)。

`handle.graphEvolutionUsage()`提供该运行的累计结构及实例计量，私有模板、图段、重写、代际、提案字节和临时PATCH预留分别核算，终态后保留累计值。字段及持久恢复边界见[图演进预算合同](docs/GRAPH-EVOLUTION-BUDGET.md)。

`merak.agent.AgentJobs.job(name, definition, input)`生成普通MerakJob，五类结构化动作复用原Loop、分支、FanOut及事件等待。ModelClient/ToolClient由宿主实现，模型/工具凭证留在宿主SDK闭包；工具确切版本、schema、效果、动态宿主授权、取消声明、有限timeout及预算在发起前校验。成功结果通过`AgentResult.from(run.result())`读取。requiresApproval工具自动等待原冻结参数hash的确认；跨轮预算、未知用量和外部额度分别计量，过程事件沿用RunEvent。三类真实JAR模拟流程见[AgentExamples.java](examples/consumer/src/main/java/example/AgentExamples.java)，公开JDK HTTP接入见[JsonHttpModelClient.java](examples/consumer/src/main/java/example/JsonHttpModelClient.java)。持久Agent先发布`AgentJobs.graph(definition)`，再以`AgentJobs.job(name, publishedGraph, input)`显式`submitDurable`；图不捕获各次goal。完整会话、审批、预算、模型/工具效果恢复合同及强杀证据见[Agent运行合同](docs/AGENT-RUNTIME-DESIGN.md)。

运行时图计划默认禁用。宿主配置冻结的`GraphEvolutionPolicy`，然后通过
`definition.withGraphPolicy(AgentGraphPolicy.of(policy))`显式开启。该工厂采用65536字节反馈上限、
2次会话计划修正上限、无额外授权器及空工具映射；需要其它限制时显式构造完整AgentGraphPolicy。ModelRequest
提供只读`graphCapabilities()`和`actionSchema()`，HTTP示例在启用时发送它们。
模型返回`AgentAction.EvolveGraph`后，原owner执行真实GraphDocument/Patch；四种mode
都在同一runId及资源/取消/期限内执行，不能修改外层Agent循环。

after.plan将操作ID/hash、COMPLETED状态及有界真实输出送回下一模型轮；输出过大时
明确标记`outputOmitted`。结构错误可在修正次数内返回REJECTED及固定reason，权限、
额度和已接纳图的执行失败直接终止。修正不重置模型轮数或费用。动态图Agent的
四模式计划、操作审批、反馈、工具组合及暂停恢复均经过公开持久路径和真实强杀
验收；完整搜索→验证子图→未来区域替换→Agent新尾段示例见接入指南。宿主只应
在计划白名单中列入已明确授权的任务能力，性能/真实长稳和最终交付状态另行跟踪。

本轮模型计划可额外配置宿主授权和审批：

```java
var authorization = new AgentGraphAuthorizationPolicy(
    new TaskReference("host.graph.authorization", "1"),
    Set.of("plan.execute"), true,
    request -> request.grantedScopes().contains("plan.execute"));
var enabled = definition.withGraphPolicy(
    AgentGraphPolicy.of(policy).withAuthorization(authorization));
```

宿主通过原`handle.waitSnapshots()`取得计划审批的metadata，使用确切等待身份和
`approved/contentHash`载荷调用`handle.signal()`。审批绑定参数/修订/mode/目标身份/
策略版本及期限；事件接纳后仍重新授权，原owner在编译或停止确认后还会复核期限。
完整公开示例见[AgentGraphApprovalExample.java](examples/consumer/src/main/java/example/AgentGraphApprovalExample.java)。
Agent授权配置会绑定到原owner的操作级授权合同；根提案与`inheritEvolution:true`生成
节点之后返回的每份新计划，都重新授权并独立审批。审批直接使用该操作的实际
attempt/scope，不能复用父计划或上一轮的批准。工具实际参数审批、原工具费用账本
和生成拓扑持久恢复已验收，详见[生成图工具合同](docs/AGENT-GRAPH-TOOLS.md)与
[逐项验收](docs/RUNTIME-GRAPH-EVOLUTION-ACCEPTANCE.md)。

普通图可在`GraphEvolutionPolicy.Builder.authorization(...)`配置
`GraphEvolutionAuthorization`：指定确切授权器版本、回调timeout和可选审批timeout/
事件字节上限。静态编译不调用授权器；原worker在BEFORE_COMPILE、AFTER_APPROVAL、
BEFORE_APPLY阶段执行回调，排队派发撤回收齐停止证明后增加BEFORE_COMMIT复查。
回调异常以固定拒绝码处理，取消和期限由原owner推进；审批沿用WaitSnapshot/signal，
metadata的`kind`为`graphEvolutionApproval`，不含图正文或业务参数。

`merak.store.JdbcRunStore`提供基于JDK JDBC/DataSource的事务快照、revision CAS/owner fencing、外部事件ID去重及有界outbox。`MerakEngine.createAndStart(config.toBuilder().extensions(extensions).durability(DurabilityOptions.using(store, graphs)).build())`借入存储后，显式`submitDurable`在首次提交确认后返回handle，`suspend`提交检查点并停止本机owner，`resume`沿用原runId接管原运行树；普通submit仍执行内存任务。新任务派发、查询快照、事件与终态均经过提交确认。H2仅为测试依赖，宿主连接池和store由宿主管理；当前验证驱动为H2 2.4.240，不外推任意JDBC驱动。真实SDK调用前后强杀、恢复等待、Agent会话/审批与查询对账均有专项证据，详见[公开持久入口](docs/DURABLE-RUNTIME.md)、[RunStore合同](docs/RUN-STORE.md)和[强杀矩阵](docs/DURABLE-CRASH-TESTS.md)。未知写效果不自动重放，需宿主提供幂等或查询能力。

任务可用`context.state()`异步读写原owner拥有的显式状态，CAS冲突返回当前修订，不执行宿主业务函数。持久写回执及`handle.taskStateSnapshots()`只在原checkpoint事务确认后公开；状态跨Loop/FanOut共享且跨run隔离，取消/暂停和旧owner写入受原协议约束。数据、容量、线程和恢复边界见[任务事务状态](docs/TASK-STATE.md)。Agent的会话、预算、请求/响应及稳定操作键复用此状态，凭证和宿主SDK私有状态不进入checkpoint或outbox。

已持久终态的业务记账可通过`engine.terminalTaskState(runId, ownerEpoch)`显式CAS更新已有键，供取消后实际费用等迟到事实落盘。原执行结果与旧handle不变，不重跑任务；状态与脱敏审计outbox同事务提交，仍受修订/owner及容量限制。详见[终态对账合同](docs/TERMINAL-TASK-STATE.md)。Agent恢复由已发布图和原会话状态处理，这个入口只做已有键记账，不启动业务。

`JdbcRunStore`只接受schema2，新空库直接创建完整结构；schema1和未知版本在DDL/DML前拒绝，原库保留。存储支持有界扫描、终态快照归档和按保留期限分批清理。清理后保留永久运行ID墓碑，避免旧事件重建运行；artifact由宿主按引用账本管理。旧图可在维护窗口用`GraphRegistry.copyRetaining`保留运行引用与alias目标后替换注册表。备份、可靠保存和回收条件见[迁移与历史回收](docs/RUN-RETENTION.md)。

任务可预先取得`context.state().settlement()`用于迟到计量：原attempt结束后仍由原owner修改既有状态，确认终态后自动转交同epoch的终态对账，关闭后不再持有owner发送入口。它不能新增状态键或授权新SDK操作；暂停/持久失败不会接管新owner。详见[受限结算通道](docs/TASK-STATE.md#跨-attempt-的受限结算通道)。

节点最后一步可调用`ctx.requestEventWait(WaitRequest)`，异步Task可返回`TaskOutcome.waiting`，由原owner登记有限事件等待并释放worker和节点Actor许可。通过`handle.waitSnapshots()`取得确切等待身份，`handle.signal(snapshot.event(eventId, payload))`提交事件；内存运行的`ACCEPTED`表示本机接纳，显式持久运行则等去重/状态事务确认后才回执。schema、字节、期限和run/attempt/子路径/轮次身份不匹配时拒绝，后继通过`WaitResult.from(ctx.input("wait"))`读取事件。宿主负责调用者认证与授权，内存等待不具备跨重启保证，持久等待按DurabilityOptions的恢复合同执行。真实JAR示例见[EventWaitExample.java](examples/consumer/src/main/java/example/EventWaitExample.java)及[持久入口](docs/DURABLE-RUNTIME.md)。

`maxInFlightAsyncOperations`和`asyncCategoryLimits`限制外部操作总量及类别；`AsyncTask.operationCategory()`默认`default`，在SDK发起前取得额度，满时明确拒绝。取消/超时及Future.cancel保留未确认额度，直到SDK终止或宿主确认远端已停止后调用`AsyncTaskContext.acknowledgeCancellation()`；旧确认不影响新请求。`engine.asyncOperationStatistics()`单独报告外部在途/待确认及关闭时未确认abandoned。真实JAR JSON发布示例见[AsyncOperationAdmissionExample.java](examples/consumer/src/main/java/example/AsyncOperationAdmissionExample.java)。

SDK无法确认发起/完成结果时，可显式使用`UncertainAsyncOperationException`保留原额度并禁止自动重放；普通发起失败的旧合同保留。长期SDK取消回调可持有`context.control()`轻量视图，避免捕获输入历史。详见[异步外部操作合同](docs/ASYNC-TASKS.md#外部操作类别与取消确认)。

`handle.cleanupDiagnostics()`保存独立有界的POST/ABANDONED摘要，支持在取消、重试成功或关闭之后查询迟到收尾错误。容量复用eventHistoryCapacity，超额覆盖最旧并计数；消息截断且不保留Throwable/业务负载，不改写运行终态或owner事件序号。示例见[CleanupDiagnosticsExample.java](examples/consumer/src/main/java/example/CleanupDiagnosticsExample.java)。

`AsyncStrategyTask`把策略Task的body接入同一AsyncTask协议。标准SerialPipelineTaskNode内部可混合同步与异步策略任务，原验证、输入、pre/post、发送及节点钩子保留；等待期间释放worker，预算、取消、重试和迟到收尾诊断共用原机制。覆写整段executeTaskPipeline的自定义节点继续支持同步，包含异步Task时编译期明确拒绝，需要迁移到标准流水线及节点钩子。代码/JSON和声明式策略图示例见[AsyncStrategyExample.java](examples/consumer/src/main/java/example/AsyncStrategyExample.java)，详细合同见[异步任务](docs/ASYNC-TASKS.md)。

`controlledNode`声明`NodeControls`，Task用`selectBranches`、异步Task用`TaskOutcome.routed`选择已声明出口；未选路径得到SKIPPED且不创建尝试。join支持ALL_SUCCESS、ALL_TERMINAL和首个owner接纳成功获胜的ANY_SUCCESS，后者保留其它分支运行并等其结束。`inputOutcomes()`读取只读边状态，失败边必须显式列入handledFailureInputs才能处理，默认仍fail-fast。JSON、发布迁移和真值表见[分支与汇合](docs/BRANCHES-AND-JOINS.md)，独立JAR示例见[BranchJoinExample.java](examples/consumer/src/main/java/example/BranchJoinExample.java)。

策略Dag通过`StrategyNodeDeclaration(handlerVersion, tasks, controls)`直接声明`NodeControls`，与代码图共用分支和Join合同。任务及节点输出钩子使用`context.selectBranches`，异步任务返回`TaskOutcome.routed`；就绪由owner的Join裁定，外部等待使用正式事件节点。旧边过滤、ReadyDetector/onReady、monitor及控制替换模式已删除。完整示例见[StrategyControlsExample.java](examples/consumer/src/main/java/example/StrategyControlsExample.java)。GraphPlan统一导出格式17，发布引用需按新摘要重新准备。 图JSON统一要求schemaVersion=1，缺失或其它版本在任务解析前拒绝。Agent全部动作统一formatVersion=3，动态图回执也统一为格式3并显式保存status和failureReason列表。

`handle.events()`返回有界、只读的元数据事件快照；`handle.observe(consumer)`先重放保留历史，再按序交付新事件，终态后自动排空并释放订阅。每个观察者串行执行，使用独立有界邮箱；缓冲满丢弃最旧事件并计数。观察者抛错、慢观察者或订阅容量满均不改变运行结果。事件不包含业务参数、结果正文或异常消息，详情见[回调与事件观察](docs/OBSERVATION.md)。

内部结果与公共Future视图分开保存，`await()`不等待用户回调。默认`thenApply/thenAccept/whenComplete`等延续及不显式指定Executor的Async变体，都进入有界回调池并在登记时预留容量；显式提供Executor的变体保留宿主选择。默认回调从同步内联改为异步调度，队列满时明确拒绝新登记，已经接受的结果不会被覆盖。提交时通过`RunOptions.builder().observer((result, failure) -> { ... }).build()`注册观察者，在业务获准运行前预留回调容量，容量满时同步拒绝。观察者可覆写`RunObserver.onFailure`处理自身异常，其返回不参与业务结果。

默认编译池为2线程、4096排队项，可用配置builder的`compilerThreads`、`compilerQueueCapacity`调整。编译中的运行计入`maxActiveJobs`。活动Job满时提交同步抛`RejectedExecutionException`；已接收运行遇到编译队列满、parser/scheduler异常（包括Error）时返回FAILED结果，不在调用线程执行业务扩展。编译超时或取消先封闭登记并移除排队项，随后发布终态；忽略中断的编译代码仍占用原线程直到自行退出，但迟到结果不能创建节点或重新登记Job。

超时必须可准确表示为非负long纳秒，超出范围会抛出 `IllegalArgumentException`，不会静默饱和。很大的合法预算使用分段定时器，实际终止仍复核同一总deadline。默认parser/scheduler必须在启动前登记且名称非空，空callback也会在提交业务前拒绝。

任务在有限工作线程池执行，Actor 负责依赖调度。终态发布前关闭工作登记，防止取消后的迟到提交；排队工作会被移除，运行中工作会收到中断请求。Java 无法强行停止忽略中断的用户代码，取消不会回滚已发生的外部副作用。

任务可在发起外部操作前通过`ctx.onCancellation(action)`登记取消动作，返回的`CancellationRegistration.close()`幂等撤销尚未触发的动作。取消、超时或任务失败会异步请求仍有效的动作，每个动作最多执行一次；正常完成会撤销登记。动作在专用`merak-cancel-`线程执行，慢动作或动作异常不会阻塞Actor或改写运行主结果。完成后的上下文拒绝新增登记；该入口不会自动停止尚未绑定的外部调用，也不证明远端副作用已回滚。

取消执行面默认2线程，`cancellationThreads`可调整；`cancellationQueueCapacity`默认4096，同时限制尚未撤销/执行完的登记总数和实际队列容量。登记时预留容量，满时在业务工作线程明确抛`RejectedExecutionException`，因此应先成功登记再发起外部操作。被阻塞的取消动作继续占用容量，不临时增加线程或转到调用线程执行；`engine.cancellationStatistics()`提供累计登记、拒绝、分发、成功、失败与瞬时负载。close保持总等待预算，已经请求的取消动作继续排空，忽略中断的动作可能晚于close返回。

```java
var config = merak.MerakConfigurator.builder().workerThreads(8).queueCapacity(4096).maxActiveJobs(1024).build();
try (var engine = MerakEngine.createAndStart(config)) {
    // 8 个工作线程，最多 4096 个排队节点，最多 1024 个活动 Job
}
```

每Job在途节点窗口为worker数加受限的队列份额：`workerThreads + min(workerThreads, queueCapacity / maxActiveJobs)`。其余就绪节点保留在协调状态中，不占worker队列；节点就绪才创建Actor，成功后释放。这是每Job窗口，不是全局队列容量预留，活动Job竞争时仍可能拒绝。Job 上限溢出抛出 RejectedExecutionException；共享节点队列溢出产生 FAILED 结果，被拒绝的业务不会转到调用线程执行。始终在应用退出时关闭引擎；close 可重复调用，关闭后拒绝提交。引擎是本地嵌入执行，不加入集群或监听网络端口。

代码图和策略编译图共用资源准入。`maxNodesPerRun`默认10000，`maxAdmittedNodes`默认1000000，限制单运行及本引擎活动运行保留的节点总数；已知输入在复制前准入，编译产物扩大后再准入。`maxMaterializedNodes`默认4096，限制本引擎节点控制单元的创建预留量；额度不足时就绪节点等待，不创建尝试或占用worker。等待运行按FIFO唤醒，`maxResourceWaiters`默认1024，等待登记满才使新登记的运行FAILED。资源等待仍消耗总deadline。

`engine.resourceStatistics()`分别提供准入节点量、节点Actor预留量、实际物化量、父Actor预留量、等待运行数与拒绝/授予/释放累计计数。父Actor额度从创建前保留到实际停止；节点额度也等对应Actor停止后回收。结果在父Actor停止后交付，因此收到结果后可立即复用活动额度。取消/超时先封闭登记，迟到编译不能重新占用节点额度。异步外部操作另受类别/总量额度约束，动态后代共享累计节点/attempt限额。事件等待由`maxEventWaitsPerRun`（1024）/`maxEventWaits`（4096）/`maxEventBytes`（65536）限制；统计提供activeEventWaits和拒绝数，终态等待历史保留最近eventHistoryCapacity项。持久暂停在提交及owner停止后释放本机额度，恢复重新校验累计额度。

`maxAttemptsPerRun`默认100000，限制每运行累计尝试；`maxRetainedAttemptRecords`默认1000000，限制本引擎活动运行保留的尝试记录总量。新attempt签发前预留，满时失败且不调用下个工厂，已成功部分结果保留；记录持续到父控制单元停止后回收。事件UUID完整去重表受同一配额约束，不淘汰旧事件来绕过上限。`resourceStatistics()`另提供retainedAttemptRecords和attemptAdmissionRejections，合同见[运行协调](docs/RUNTIME-COORDINATION.md)，真实JAR示例见[AttemptAdmissionExample.java](examples/consumer/src/main/java/example/AttemptAdmissionExample.java)。

可通过配置builder的`workerExecutor`和`compilerExecutor`借入宿主`ThreadPoolExecutor`。借入池必须未关闭、core/max线程数及有界队列容量与对应配置相符，并使用标准AbortPolicy；两个职责不能借用同一个池。引擎只移除/中断自己登记的工作，不关闭借入池，也不等待宿主其它任务退出。宿主须在借用期间保持池的配置稳定，并负责最终关闭。未借入的池由引擎创建和回收。

`closeTimeoutMillis`默认10000且必须为可表示纳秒的正数，是协调取消、所有后端终止与共享自有线程池等待共用的总预算。close保留调用线程中断标志；忽略中断的代码在预算耗尽后可能仍占原线程，负载计数保留到其实际退出。普通close请求取消运行并保留此前成功贡献；持久运行默认取消并提交终态，需保留可恢复状态时先等待显式suspend成功。存储不可用时关闭可失败，不虚报取消已落盘。

即时负载使用`activeJobCount()`、`runningTaskCount()`、`queuedTaskCount()`、`materializedNodeCount()`及`runningCompilationCount()/queuedCompilationCount()`，只统计本引擎工作，不混入借入池宿主任务。`metrics()`提供累计快照，`control()`补充重试/跳过/三类等待/完成拒绝及持久暂停/owner故障，`storage()`记录存储排队/I/O延迟和失败分类；`storageStatistics()`提供存储在途及队列。暂停不冒称持久FAILED，恢复历史不重计控制指标。快照分别读取，不是事务或分位数。完整口径、低基数维度、MDC恢复及outbox按sequence续读见[可观测性合同](docs/OBSERVABILITY.md)。

`engine.observationStatistics()`提供回调、结果视图发布与观察者的独立容量、拒绝、丢弃和失败计数。默认回调池、结果发布池和观察者池彼此隔离；配置分别为`callbackThreads/callbackQueueCapacity`（2/4096）、`completionThreads/completionQueueCapacity`（2/4096）、`observerThreads/observerQueueCapacity`（2/1024），事件历史和每观察者缓冲分别由`eventHistoryCapacity/observerBufferCapacity`控制（128/128）。

`merak.execution`日志默认关闭debug，每次运行最多记录32条阶段事件，超额计入诊断丢弃；只含runId、有界节点名、阶段及耗时，不记录参数、结果正文或异常消息。宿主自行配置日志后端；任务和完成回调结束后恢复进入前的MDC。调用方通过Java异步API安排到自有线程的回调，其线程上下文由调用方管理。

## 构建与验证

```sh
mvn -s .mvn/settings.xml clean verify
bash tools/verify.sh
bash tools/verify.sh --host-versions
```

脚本构建库并安装到隔离缓存，再用独立 Maven 消费者从 JAR 执行任务。设置 `MERAK_MAVEN_REPOSITORY` 可复用缓存，加 `--offline` 可离线回归。构建生成二进制、源码与 Javadoc JAR，覆盖率门槛为行 85%、分支 75%。

完整示例见 [Main.java](examples/consumer/src/main/java/example/Main.java)，它在同一个 JSON 图中混合普通任务和策略子类。README五个Java示例由`DocumentationExamplesTest`直接提取、动态编译并运行；策略Dag示例由独立消费者实际加载JAR执行。详细报告见 [TESTING.md](TESTING.md)、[现有能力优化报告](docs/CURRENT-OPTIMIZATION-REPORT.md)，依赖说明见 [DEPENDENCIES.md](DEPENDENCIES.md)。历史[VERIFICATION.md](VERIFICATION.md)不代表最新候选的验收，最新原始批次见任务清单。

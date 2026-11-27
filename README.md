# Merak（ActorAgentGraph）

Merak 是独立的 Java 任务图执行库。**唯一入口是 `merak.MerakEngine`**，代码构图、JSON 构图和策略节点全部在同一运行时执行，共用参数、结果、超时、取消、线程池和资源回收机制。

源码仓库：[parrot-forest/merak](https://github.com/parrot-forest/merak)。

现有能力的完整分析与全面优化，以及后续完整性修复、动态图与 Agent runtime 的阶段安排、改动位置和验收标准见 [修改执行计划](EXECUTION-PLAN.md)。计划中的待办能力尚未实现，当前能力以本文说明为准。

任务状态和验收证据统一维护在 [项目跟踪](docs/TODO-MASTER.md)，[总任务清单](docs/TASKS.md) 是唯一状态来源。启动本机页面：`python3 tools/progress_tracker.py --root . serve`。

## 依赖与环境

要求 JDK 17 及以上、Maven 3.8 及以上。所有依赖均为 Maven Central 公开包，不依赖业务框架、配置中心、数据库或私有父工程。日志实现由宿主应用提供。

```xml
<dependency>
  <groupId>io.github.actoragentgraph</groupId>
  <artifactId>merak</artifactId>
  <version>1.0.0-SNAPSHOT</version>
</dependency>
```

当前版本已在本地构建验证，未发布到远程仓库。使用自己的 Maven 发布配置即可发布二进制、源码、Javadoc JAR 和 POM；项目不包含凭证。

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
    var result = engine.runJob(job);
    if (result.isFailed()) throw new IllegalStateException("任务失败", result.cause());
    System.out.println(result.result().require("answer", Integer.class)); // 42
}
```

图支持多根、多终点、分支并行和依赖汇合。每个节点可添加多个 Task 工厂，节点内部按顺序执行；所有前驱完成后，后继节点才会启动。节点名支持字母、数字、下划线、点和连字符，不要求连续编号。空图、循环、重复节点、重复依赖和缺失依赖会被拒绝。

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

Task 的生命周期为 `preExecute → execute → postExecute`。pre 返回 false 时跳过 execute，但仍调用 post；pre 抛错时不调用 post；execute 抛错时会调用 post，post 的异常保留为 suppressed。任何任务未处理的失败都会终止 Job，并请求取消其他分支，不会吞掉异常继续运行。

工厂应该为每次执行创建新的有状态 Task。多个请求可以重用不可变图定义；同一个可变 MerakJob 不能并发提交。参数容器在提交时快照，任意业务对象仍是浅引用，共享对象的线程安全由应用负责。

## 上下文与结果

- `ctx.parameters()`：本次运行参数。
- `ctx.input("节点名")`：指定直接前驱的输出。
- `ctx.setOutput("key", value)`：写出当前节点输出，后继节点可读取。
- `ctx.output()`：当前流水线已经产生的输出快照，后面的 Task 可以继续处理。
- `ctx.setResult("key", value)`：贡献 Job 结果。
- `ctx.inheritedResult()`：当前节点的祖先节点已经贡献的结果。
- `ctx.checkCancelled()` / `isCancelled()`：协作取消。
- `setOutputInteger()`、`setResultObject()`、`getJobParameter()` 等类型化方法同样可用。

`Values` 的 Map 容器不可修改，业务对象不会深拷贝，命名键和值不能为 null。不同节点的结果键冲突时，按图声明顺序由后声明节点覆盖，避免完成顺序影响结果。失败、取消和超时时保留已成功节点的输出及结果；失败节点的局部写入不作为成功贡献发布。

`result.result()` 和 `result.getInteger("key")` 等类型化方法读取同一个结果数据。终态只有 `SUCCEEDED`、`FAILED`、`TIMED_OUT`、`CANCELLED`。

## 策略子类直接混入任务图

已有 `MerakStrategyTask`、`MerakStrategyStartTask`、`MerakStrategyEndTask` 子类也实现统一的 Task 接口，可直接放入同一个 Builder 或注册表：

```java
class DoubleValue extends merak.api.MerakStrategyTask {
    public boolean preMerakStrategyExecute(merak.api.MerakTaskContext ctx) { return true; }
    public void postMerakStrategyExecute(merak.api.MerakTaskContext ctx) { }
    public void merakStrategyExecute(merak.api.MerakTaskContext ctx) {
        ctx.setOutput("value", ctx.input("source").require("value", Integer.class) * 2);
    }
}

var graph = ActorAgentGraph.builder()
    .node("source", List.of(), () -> ctx -> ctx.setOutput("value", 21))
    .node("double", List.of("source"), DoubleValue::new)
    .build();
```

策略子类和 lambda 可以在同一个节点流水线中交替执行，使用相同的 `MerakTaskContext`。已有 `TaskNode` / `Dag` 构造代码也可以通过 `job.setJobDSL(new MerakJobDSL(dag))` 提交；自定义 `DSLParser` 和 `DAGScheduler` 在提交时把节点编译成统一图，不会启动其他执行器。

策略 Dag 中保留起点 0、终点 -1 和整数前驱输入方法；新图使用命名输入更直观。策略 Dag 的输入输出边必须双向一致，每个请求应创建新的可变节点。静态图不支持执行期间改路由或自定义就绪检测器，提交时会明确拒绝。详细迁移规则在 [MIGRATION.md](MIGRATION.md)。

## JSON 构图

```java
var registry = new merak.graph.TaskRegistry()
    .register("constant", config -> ctx -> ctx.setOutput("value", config.require("value", Integer.class)))
    .register("double", config -> new DoubleValue());
var graph = new merak.graph.JsonGraphParser(registry).parse(json);
var job = MerakJob.of("json_job", graph);
```

```json
{"nodes":[
  {"id":"source","tasks":[{"type":"constant","config":{"value":21}}]},
  {"id":"double","dependsOn":["source"],"tasks":[{"type":"double"}]}
]}
```

JSON 只引用显式注册的任务名，不执行脚本或按任意类名加载代码。解析器拒绝未知字段、重复 JSON 属性、尾随文档和不合法的图；配置中的集合递归冻结。注册表按实例隔离。

## 异步、取消与关闭

```java
var handle = engine.submit(job.withTimeout(java.time.Duration.ofSeconds(2)));
handle.completion().thenAccept(result -> System.out.println(result.status()));
handle.cancel();
```

`runJob()` 同步等待，`runJobAsync()` 返回 Future，`submit()` 返回支持取消的 JobHandle。取消返回 true 表示已接受请求，任务完成仍可能赢得竞态。返回的 Future 是完成视图，对它调用 cancel 不会取消引擎中的 Job，应使用 handle.cancel 或 engine.cancel(jobId)。

默认 Job 运行超时统一为 30 秒，`Duration.ZERO` 表示无限等待。运行截止时间包含工作队列等待，不包含调用方自定义 DSL 编译代码的耗时。同步调用线程被中断时，引擎请求取消并保留中断标志，向调用方抛出 InterruptedException。

任务在有限工作线程池执行，Actor 负责依赖调度。终态发布前关闭工作登记，防止取消后的迟到提交；排队工作会被移除，运行中工作会收到中断请求。Java 无法强行停止忽略中断的用户代码，取消不会回滚已发生的外部副作用。

```java
var config = new merak.MerakConfigurator(8, 4096, 1024);
try (var engine = MerakEngine.createAndStart(config)) {
    // 8 个工作线程，最多 4096 个排队节点，最多 1024 个活动 Job
}
```

Job 上限溢出抛出 RejectedExecutionException；节点队列溢出产生 FAILED 结果。始终在应用退出时关闭引擎；close 可重复调用，关闭后拒绝提交。指标为 activeJobCount、runningTaskCount、queuedTaskCount。引擎是本地嵌入执行，不加入集群或监听网络端口。

## 构建与验证

```sh
mvn -s .mvn/settings.xml clean verify
bash tools/verify.sh
```

脚本构建库并安装到隔离缓存，再用独立 Maven 消费者从 JAR 执行任务。设置 `MERAK_MAVEN_REPOSITORY` 可复用缓存，加 `--offline` 可离线回归。构建生成二进制、源码与 Javadoc JAR，覆盖率门槛为行 85%、分支 75%。

完整示例见 [Main.java](examples/consumer/src/main/java/example/Main.java)，它在同一个 JSON 图中混合普通任务和策略子类。详细报告见 [TESTING.md](TESTING.md)、[VERIFICATION.md](VERIFICATION.md)，依赖说明见 [DEPENDENCIES.md](DEPENDENCIES.md)。

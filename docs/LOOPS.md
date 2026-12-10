# 显式有界循环

循环通过同一MerakJob、共享RunController、WorkScope及资源账本执行。每轮创建有限子图，
不向静态DAG添加回边，不创建第二个引擎或线程池。循环可组合Agent、事件等待和持久恢复；
实际验收范围与跨后端组合状态以总执行计划及原始报告为准。

## 定义、请求与轮次

宿主使用LoopDefinition(name, graph, limits)固定轮次模板，节点通过loopNode或
dynamicNode登记白名单。同步任务调用context.requestLoop(new LoopRequest(name,
initialState, Optional.empty()))；异步任务返回TaskOutcome.looping(output, result, request)。请求只含
声明名称和初态，不含工厂、执行器、任意类名或用户终止谓词。

初始终止条件已满足时，使用LoopRequest.finished(name, state, output)明确零轮完成。
它仍检查声明、状态/输出字节、父资源封闭及最终父输出合同，但不创建任何轮次
scope、节点或Task工厂，也不花费轮数。已有累计消耗仍保留，不因零轮结束而重置。

每次节点尝试只允许一个动态控制动作，fan-out和loop互斥。请求必须是节点流水线
的最后一个执行任务产生的控制动作；随后仍完成该任务及策略流水线的post钩子。
如果后面还有任务、声明不存在、再次请求或post失败，不启动任何轮次。父output
的loop键保留给最终聚合，提前写入此键会被拒绝。

初态及每轮carry均为深冻结的非null JSON值，独立默认槽单独保留。首轮参数就是
initialState，后续参数就是上轮LoopStep.state；不把iteration插进业务参数。
iteration通过context.attemptIdentity().node().iteration()读取，首轮为1。
初态和每次继续之前都验证轮次模板的输入schema及必需绑定；拒绝后不创建下一轮
的Task工厂。每个控制值还受原JSON深度、项数及字节上限约束。

主节点保留其父轮次身份，每轮子图获得新的路径、轮次、token和节点身份。路径
包含父attempt UUID和轮次，不含业务key。子图内扇出的孩子继承该轮次；嵌套循环
拥有自身轮次，其完整路径仍包含外层身份，因而不会与外层或兄弟实例冲突。

## 继续与结束

每轮成功子图必须在最终result中提供LoopStep.toValues产生的loopStep数据：

```java
var body = ActorAgentGraph.builder()
    .node("step", List.of(), () -> (AsyncTask) context -> {
        int n = context.parameters().require("n", Integer.class) + 1;
        var state = Values.of("n", n);
        var step = n == 9
            ? LoopStep.finish(state, Values.of("answer", 42))
            : LoopStep.next(state);
        return CompletableFuture.completedFuture(TaskOutcome.result(step.toValues()));
    }).build();

var limits = new LoopLimits(9, 100, 4, 1_048_576, 2, 1_048_576, 1_048_576);
var graph = ActorAgentGraph.builder()
    .loopNode("loop", List.of(), new LoopDefinition("rounds", body, limits),
        () -> context -> context.requestLoop(new LoopRequest("rounds", Values.of("n", 0), Optional.empty())))
    .node("answer", List.of("loop"), () -> context -> {
        var result = LoopResult.from(context.input("loop"));
        context.setResult("answer", result.output().require("answer", Integer.class));
    }).build();
```

CONTINUE明确要求下一轮，FINISH明确结束。缺失动作、版本不支持、字段错误或非JSON
数据使父节点失败，不将缺失结果解释为继续。普通LoopRequest至少执行一轮，显式
finished请求执行零轮；最大允许轮数仍必须为正数。没有隐式while谓词或无限继续模式。

子图result可先按原图声明顺序汇总或显式投影，再解析loopStep；同一结果键的覆盖
仍遵守原图合同。LoopStep.output是这次动作的输出，只有最后FINISH的output进入
LoopResult.output；CONTINUE的临时output不追加为无界历史。子图任意局部贡献不会
自动合并到父Job结果，后继通过LoopResult读取状态/输出并显式贡献所需字段。

## 硬预算与历史

| 限额 | 行为 |
|---|---|
| maxIterations | 父节点实例与声明名对应的累计轮数，包含被超时/取消尝试花费的轮数 |
| maxNodes | 同一循环累计直接轮次模板节点数；所有后代同时消耗原全局节点额度 |
| maxDepth | 与扇出共享的动态嵌套深度，还受所有祖先深度上限约束 |
| maxStateBytes | 每次carry状态值文档的UTF-8 JSON字节 |
| maxHistoryEntries | 保留的最近轮次条目；0表示不保留状态历史 |
| maxHistoryBytes | 历史数组及条目的JSON字节；超限先移除最旧条目，单条放不下则失败 |
| maxOutputBytes | 末轮输出、完整LoopResult包装及父投影后output/result的硬字节限制 |

所有限额都是有限正整数，只有历史条数允许0。轮数和直接节点数在原RunResources
锁下与全局节点准入一次登记，父取消后不再准入，父重试不恢复已消耗额度。达到
上限时仍请求CONTINUE，得到LoopLimitExceededException；上限这一轮返回FINISH
可以成功。全局节点或尝试额度耗尽沿用RejectedExecutionException。

LoopResult.history保留最近条目，每项包括轮次、动作和carry state；droppedHistory
记录已丢弃条数，条目按轮次递增。需要保留大量数据时，carry可携带宿主提供的
明确artifact引用数据；库不隐式上传业务内容。历史条数、字节和每状态字节分别
校验，不能用多轮小值绕过总历史限制。

Node快照仍保留已创建轮次的节点元数据，受原累计节点/尝试额度约束，不保留第二份
业务输出历史。LoopResult.iterations为本次成功尝试完成的轮数；loopSnapshots中的
consumedIterations/admittedNodes显示同一节点实例跨重试的累计消耗。

## 调度、失败与快照

父节点进入CHILD_WAIT，停止父节点控制单元并等待真实停止/清理回执归还许可。各轮子图通过原
有界worker窗口及全局Actor许可执行；单worker、maxMaterializedNodes=1也可完成
循环、循环内扇出和扇出内循环。轮次之间不阻塞线程等待子Job，也不重置主运行
deadline、父attempt预算或重试总预算。

任一轮未处理失败终止循环，保留原始异常；子图内部可按既有声明处理失败或安全
重试。父节点自动重试要求整个潜在轮次模板递归满足效果安全合同。父取消、超时
或重试关闭当前轮次及其全部后代，旧轮次的迟到回调不能恢复下一轮或改写终态。
外部异步额度仍须实际完成或显式取消确认后归还，快照CANCELLED不表示远端已停止。

JobHandle.loopSnapshots按父AttemptIdentity提供阶段、本次启动/完成轮数、历史保留/
丢弃条数和累计消耗。批次COMPLETED表示轮次以FINISH结束；之后父输出投影或schema
仍可能失败，父节点最终状态应同时查看nodeSnapshots。所有轮次共用主运行的事件
序号和修订号，plan始终是静态定义，执行实例不会改写其结构。

## 代码与JSON发布

GraphPlan格式10包含loops的模板摘要、可选GraphReference和全部限额。改变模板配置
或任一限额会改变父图发布摘要；父图发布和父重试都递归校验子模板合同。历史格式
5/6/7/8/9摘要有固定夹具校验，升级后须重新准备发布引用。

schemaVersion=1的节点允许loops对象。每个名称对应的对象只允许graphRef和limits，
graphRef必须在GraphRegistry精确匹配；limits只允许上表的字段，不接受类名、脚本、
回调或无限轮数。完整可执行代码及JSON消费者见
[LoopExample](../examples/consumer/src/main/java/example/LoopExample.java)。

## 验证边界

loop-cumulative-targeted共80项通过，包含循环、图合同、扇出组合与共享资源回归。
覆盖1/2/7/8/9轮、单worker单Actor、carry/显式身份、历史条数与精确字节、默认槽、
非法控制/输入/schema/预算、旧父/token、嵌套深度、分支和异步扇出、父取消/总deadline、
父attempt重试与旧轮次迟到，以及重试不能重新获取已花费轮数。

首轮loop-wiring-compatibility-targeted因GraphPlanTest仍期待格式9而有1项失败，原件
保留；随后格式10及历史摘要夹具验证通过。loop-runtime-full首轮双JDK各712库+
26默认+26宿主消费者零失败/错误/跳过，JDK21行5121/5453、分支3385/4020，门禁
通过，370文件摘要与当时候选一致。该候选尚未包含真正零轮入口。

按T20补充LoopRequest.finished后，loop-zero-round-targeted共39项通过，确认零轮不
创建孩子、结果往返及父封闭后仍拒绝；独立JAR代码/JSON消费者扩充到0/1/9轮。
另加入兄弟Loop的独立carry/累计额度及成功嵌套Loop实际流程，loop-runtime-full-v2
双JDK各716库+26默认+26宿主消费者零失败/错误/跳过，JDK21行5133/5466、分支
3397/4028门禁通过，370文件摘要一致。真实JAR代码/JSON各执行0/1/9轮。
报告SHA-256：a615e667478eea41dc1eb7e936479948ad66199a52d64031f254320a7861b365。
JDK21 JAR SHA-256：61aaae493d902d3529694c6c74da041c1e1d5618b0a4e4c869c7dbc493112ad2。
本批不代替P6全部依赖、Agent、持久恢复及最终性能/长稳交付验收。

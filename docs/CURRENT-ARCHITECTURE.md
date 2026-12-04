# 当前调用链、线程与数据所有权

候选：`f7dd96b`。以下是源码阅读与基线测试结论，后续修改以任务证据更新。

这是P0时点的调用链记录。P1/P1A后的注册、上下文/结果隔离、延迟物化、调度窗口、清理与诊断变化见[优化报告](CURRENT-OPTIMIZATION-REPORT.md)；当前公开合同见[README](../README.md)与[API合同](API-CONTRACT.md)。P2继续在同一运行时提炼状态，不引入另一执行后端。

## 启动与编译

`createAndStart -> startMerakEngine -> 配置浅复制/validate -> AnnotationProcesser.process -> ActorRuntime.createAndStart`。启动和配置对象冻结在引擎锁内；扫描在启动线程调用用户构造器。创建 worker 后若 ActorSystem 初始化抛出异常会 shutdownNow worker。

提交先 `running -> tryBeginRun -> TaskGraphCompiler.compile`。代码图只复制参数/超时；策略 Dag 在提交线程执行 parser，创建 JobContext/JobInfo，锁住共享 scheduler 执行 optimize/scheduler，然后检查结构并创建统一 ActorAgentGraph。执行期间闭包仍读取可变 TaskNode，是当前冻结缺口。

JSON 在应用显式调用 parse 时生成统一图，resolve 只取得已注册工厂；实际任务构造留给 worker。JSON 解析时配置集合递归冻结，不反射加载任意类。

## 执行消息链

```text
提交线程：MerakEngine -> compile -> ActorRuntime.submit
Actor控制线程：Guardian.Submit -> spawn JobActor -> spawn 全部 NodeActor
JobActor：统计剩余依赖 -> Execute(inputs, inherited)
NodeActor：WorkScope.submit -> 有界 worker
worker：factory -> pre -> execute -> finally post -> NodeCompleted
JobActor：成功去重 -> 释放依赖 -> 下一批 Execute / finish
Guardian：Finished -> 移除运行 -> 关闭work -> stop JobActor
公共完成线程池：complete Future -> endRun -> 调用方完成视图/callback
```

JobActor owns `remaining/successors/ready/completed/finished`；只有该 Actor 提交节点成功与 Job 终态。NodeActor owns worker Future 和取消标记。worker owns 当前节点上下文及其输出/局部结果；worker不修改JobActor的Map。Guardian owns活动Job的Actor/work对应关系；ActorRuntime owns活动Future表和worker/ActorSystem生命周期。

多个节点结果按声明顺序合并，直接输入按依赖声明顺序组装；每个 ready 节点重新遍历祖先并扫描全图合并祖先结果，链形图会产生重复工作。所有节点Actor一次物化，不受worker队列容量限制，需独立节点配额。

## 终态路径

| 触发 | 提交位置与资源处理 |
|---|---|
| 所有节点成功 | JobActor.finish(SUCCEEDED)，取消计时器、关闭work、冻结outputs外壳、生成结果 |
| task/factory/pre/post异常 | worker消息携带失败；JobActor失败并取消其他工作，只保留已提交成功贡献 |
| worker排队拒绝 | NodeActor发送失败，按同一终态收敛 |
| deadline | JobActor定时器触发TIMED_OUT；已耗时间从runtime提交时计算 |
| cancel | runtime检查活动表，Guardian转CancelJob，JobActor提交CANCELLED |
| node意外停止 | watch消息导致Job FAILED |
| job意外停止 | Guardian watch关闭work并FAILED |
| close | Guardian关闭全部work/stop任务/完成CANCELLED；runtime停worker和ActorSystem |
| ActorSystem终止 | runtime回收未完成Future为FAILED并停worker |
| 编译异常 | 提交线程返回已完成FAILED句柄；释放原Job运行标记 |

`finish` 用布尔标记幂等；重复完成不重复减度。当前没有attempt身份、重试、外部事件或恢复；这些不应从本地消息可靠性推断。完成结果可观察前原Job标记释放有300次回归，但提交/关闭跨编译边界仍有错误分类竞态。

## 数据边界

| 数据 | 容器与引用合同 |
|---|---|
| 图节点Map/依赖Set/pipeline List | 外层不可变；工厂闭包捕获对象由应用负责 |
| Dag与TaskNode | 可变，当前编译闭包共享；必须补结构冻结/每运行工厂 |
| 参数 | submit复制外层Map和默认槽；嵌套业务对象浅引用 |
| Values | 外层不可变；toValueMap每次生成兼容可变容器 |
| typed上下文 | TaskContext拥有输入/输出/result；包装API通常委托但继承入口有重复状态风险 |
| 祖先结果 | 现代入口独立inheritedResult；Bridge把它写本地JobResult导致重复贡献 |
| 最终结果 | outputs外壳冻结，MerakJobResult本身可变；cause又写默认槽，均需修复 |
| 注册 | TaskRegistry按实例；TaskFactory/parser/scheduler全局，跨引擎共享 |

取消关闭了登记，不证明忽略中断的外部调用已停止。Future取消视图不等于取消运行。close等待协调最多10秒、Actor终止最多10秒、worker最多5秒；这些是多个阶段的上限，不是单一关闭预算。回调运行在公共池，可继续阻塞其它宿主回调。

## 测试与文档审计

基线在17/21各执行158项库、3项实际JAR消费者；Surefire不跳过测试。迁移清单测试仅检查文件/类型；不得用它证明方法等价。旧测试还存在原始类型、语言assert、onFailure分支断言和非确定性等待，T02-13逐项改进。

POM无私有父工程；运行依赖树已保存。Guava/commons调用很少，应先替换再删除；Reflections承担隐式扫描，需先定义兼容替代。不得凭依赖名称声称已完成漏洞或许可审计。

README和MIGRATION中的完整起止/输入钩子表述超出现有代码路径，应在修复中逐条校准。历史VERIFICATION是历史候选报告，新的基线覆盖行数为1380/1575、分支473/583，不覆写旧记录。

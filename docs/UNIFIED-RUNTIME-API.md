# 统一运行时正式合同

日期：2026-12-08。本文描述当前2.0开发候选的唯一合同；完整验收状态以[TASKS](TASKS.md)及原始报告为准。
接入代码见[可替换运行时指南](PLUGGABLE-RUNTIME-GUIDE.md)，详细退出条件见[总执行计划](PLUGGABLE-RUNTIME-EXECUTION-PLAN.md)。

## 唯一入口与完整数据

引擎通过`MerakEngine.createAndStart(configuration)`创建就绪实例；同名无参工厂使用默认配置。
配置只有不可变`MerakConfigurator`及builder，扩展、执行目录和可选持久服务在创建前冻结。
没有setter、历史字符串运行时选择、手动未启动实例、旧启动方法或配置别名。

运行使用`submit(job, RunOptions)`及统一`JobHandle`。等待使用`await()`，异步消费者使用
`completion()`，提交观察者在受限回调执行域工作；观察者失败不改变正式结果。
句柄是公开接口，只有内部完整实现；不提供旧构造器、同步执行或回调执行的转发方法。

公共图计划、身份、请求、结果、检查点视图和异步上下文采用完整数据构造合同。
直接构造时显式提供每个字段，不保留随历史字段追加形成的构造器链。
普通使用通过现行构图builder、请求/结果工厂及`with...`方法表达；这些方法产生同一正式数据对象。
模型请求必须显式提供输出schema、用量、剩余预算和图能力；空图能力表示未授权动态图动作。
指标快照要求完整控制、存储及观察数据，不把缺少的计数静默补成零。
服务装配的默认工厂与业务请求工厂具有明确含义，不承担旧格式读取或旧签名转发职责。

## 后端、执行域与共享资源

`RuntimeConfiguration`规定默认和允许的协调后端、协调线程、邮箱、控制单元及每轮消息上限。
`RunOptions.backend`可以显式选择AKKA或EXECUTOR；单次运行的协调后端在准入时固定。
当前AUTO只执行`conservative-auto-1`，确定性选择引擎默认；没有依据性能推广的自动路由规则。

AKKA用Actor承载控制单元；EXECUTOR使用共享有界协调池，不为每个运行创建线程池。
两后端复用同一个Run/Attempt/Guardian业务内核、控制消息预留、停止、定时和提交屏障合同。
后端只负责承载、消息、定时与生命周期；Worker不直接修改owner状态。
完成、取消与真实停止通知先预留信用，排队、处理中及未来唤醒义务都占容量。

任务执行资源通过宿主有版本`ExecutionProfile`注册：PLATFORM、NATIVE_ASYNC和Java21 VIRTUAL。
运行默认和节点引用选择执行域；节点不携带实现类或控制后端。Actor也可组合三种执行域。
工厂、pre/body/post、编译、授权、SDK发起和续接在相应工作域执行，不占用协调owner。
原生异步等待归还工作容量；同步SDK使用受限卸载，取消视图不冒充真实栈或远端操作退出。
Java17不加载Java21实现，不能选择虚拟执行，也不静默降级。

RuntimeManager管理准入与路由；RuntimeServices唯一持有派发、异步、观察、取消、存储及预算服务。
多后端共享全局运行、节点、尝试、等待、SDK和控制额度；关闭或故障不能让另一后端重复领取限额。
`BackendStatistics`报告真实后端线程、应用Actor及控制流量；中立节点计数不是Actor或线程计数。
所有统计都是观测快照，跨邮箱和跨计数器不承诺事务一致。

## 图、Agent与正式持久合同

静态图、策略流水线、分支/join、扇出、循环、事件等待、审批和四模式动态图使用同一套生命周期。
动态图支持任意允许任务组合的新子图、新图段、当前未来拓扑修改及自身重写。
未来拓扑修改采用原修订校验、授权、预算及整批派发撤回；已领取任务必须满足真实停止合同。
模型返回纯数据计划，不能登记任意代码、执行器、任务实现或越过宿主白名单。
Spring AI、LangChain4j、AgentScope Java通过正式独立适配器复用模型能力，Merak负责运行语义与治理。

持久数据只使用当前正式版本：

| 数据 | 正式版本 |
| --- | --- |
| 图JSON / GraphDocument / GraphPatch | 各自1 |
| GraphPlan / GraphBindingManifest | 17 / 4 |
| AgentAction / GraphEvolutionResult | 各自3 |
| Agent会话 / 上下文窗口 | 7 / 2 |
| owner / Coordinator / RunResources | 各自5 |
| attempt效果历史 / ScopeHistory | 5 / 2 |
| 演进控制 / 操作账本 / 外层 / 预算 / hold | 7 / 4 / 3 / 4 / 10 |
| 停止目标 / 恢复确认 / 停止视图 / 未领取撤回确认 | 3 / 4 / 3 / 2 |
| ExecutionDescriptor / runtime语义 | 2 / 1 |
| JDBC schema | 2 |

旧版本、缺字段和不满足精确身份的数据在claim、写入和派发前拒绝；不升级、不回填、不自动清库。
操作身份统一包含generation（包括0）的`merak.operation.v2`，未知外部效果保留原账本及预留。
所有持久可见状态经提交屏障发布；未确认提交不能继续派发或假定成功。

同后端和双向跨后端恢复均通过已提交暂停后接管，保留图引用、原执行域版本/模式、预算、
操作身份、停止事实和墓碑。目标先核能力与资源合同，再领取新ownerEpoch；旧owner迟到被围栏。
该能力不是运行中热切换，也不承诺旧二进制或历史持久数据兼容。

## 模块与验收边界

正式父构建及BOM聚合runtime-core、runtime-akka、runtime-executor、可选dispatch-virtual、
独立外部适配器和示例；runtime-conformance承载共同合同测试。性能驱动位于tools及独立线程对照模块。
核心不依赖后端，最小EXECUTOR消费者可以完全移除Akka/Scala；没有旧单JAR坐标壳或重复业务内核。

[删除清单](RUNTIME-CLEANUP-CONTRACT.json)同时要求源码、真实JAR API、调用方、恢复与职责证据。
扫描通过不等于完整验收。当前继续同候选双JDK19阶段、六配置性能、两后端各60分钟及独立重建；
功能、架构收益、性能收益和AUTO推广分别裁定，保持Actor默认，不宣称普遍吞吐或容量优势。

## 唯一终态结果

`MerakJobResult` 是 final 不可变终态，不再继承可变值容器或分成功/失败/超时子类。
通过 `status()` 判断终态，`cause()` 获取独立原因，`result()` 读取 Values，`outputs()`
读取只读节点输出。默认槽使用 `result().defaultValue()`，命名槽使用 `result().get(...)`
或 `require(...)`。需要编辑副本时显式调用 `result().toValueMap()`。

旧结果 getter、手工可变工厂及类型壳直接删除，没有抛异常的旧方法壳。
`completed` 仅保留完整八字段工厂；任务局部 ValueMap 数据与运行终态快照分工见
[终态结果决定](adr/002-terminal-result.md)。

# 融合迁移说明

## 当前结构

现在只有一个 `MerakEngine`、一个配置类、一个 `MerakJob`、一个 `MerakJobResult` 和一个公开执行上下文 `MerakTaskContext`。代码图、JSON 图、策略子类及策略 Dag 共用统一的 Actor 调度、工作线程池和取消登记。

```text
代码图 / JSON 图 / 自定义 DSL + 策略 Dag
                   ↓
             TaskGraphCompiler
                   ↓
           同一种 ActorAgentGraph
                   ↓
          MerakEngine → ActorRuntime
                   ↓
      同一种 JobHandle 与 MerakJobResult
```

`merak.internal` 是实现细节，不是另一套供应用选择的 API。`merak.graph` 只负责图定义、任务工厂注册与解析，不包含引擎。

## 已合并内容

| 原内容 | 融合后处理 |
|---|---|
| 独立的第二引擎及配置 | 删除，能力并入 `merak.MerakEngine` / `MerakConfigurator` |
| 重复的 Job、Result、Context 包 | 删除，公开数据模型集中在 `merak.api` |
| 旧 ActorSystem、Executor、JobManagerActor、监督消息链 | 删除，调度与生命周期交由唯一运行时 |
| 原 Task / StrategyTask 子类 | 实现统一 Task 接口，直接用于代码图和 JSON 注册表 |
| 类型化参数、默认槽、前驱输入、输出和结果 | 保留于统一上下文及数据适配层 |
| 自定义 DSLParser / DAGScheduler | 保留，提交前编译成统一图，不启动执行器 |
| TaskNode / SerialPipelineTaskNode | 保留，作为已有策略 Dag 的构图方式，编译到同一运行时 |
| 图校验、并行汇合、冻结容器、队列和并发上限 | 接入唯一入口，所有任务类型共用 |
| 超时、取消、资源释放和回调 | 统一终态与协作中断，不再有两种运行语义 |

## 调用方需要调整

1. 引擎统一导入 `merak.MerakEngine`，配置导入 `merak.MerakConfigurator`。
2. Job、Result、Task、Values、JobHandle 和 MerakTaskContext 从 `merak.api` 导入。
3. 普通 Task 与策略子类可混合放入同一个图，不需要调用适配器或选执行器。
4. `runJob()` 被中断时抛出 `InterruptedException`，由调用方处理；中断不再转换成普通失败并吞掉。
5. 默认运行超时统一为 30 秒，所有未处理的任务失败均使 Job 失败。旧的吞异常继续开关与空壳执行器选项已移除。
6. 低层 ActorJobExecutor 不再提供直接提交、reset 或查询入口；统一使用 submit、JobHandle、状态结果和负载指标。

原始 TaskNode 的整数输入方法继续按其整数依赖工作；直接使用命名图时建议用 `ctx.input("source")`，不依赖隐式整数别名。可变策略节点每次请求新建；任务工厂为每次执行提供新 Task。

## 扩展边界

已有的节点流水线、任务验证、接收输入、起止生命周期及输出钩子在编译适配后执行。动态改路由、自定义 ReadyDetector 不属于静态图能力，提交时明确拒绝，避免悄悄忽略。

原有存储、策略插件等占位接口不表示已经实现持久化、恢复、动态拓扑或外部副作用回滚。运行时不提供强行停止 Java 方法的保证。

`migration-inventory.json` 保留原始 103 个主源码、19 个测试的来源 SHA-256。每项标注 retained（保留）或 merged（已合并），merged 列出实际接管功能的源码或测试位置。**它是迁移追踪表，不再要求把已经被替代的调度类继续打包。**

构建中的迁移测试会检查每个保留文件、合并目标，并验证重复引擎、旧执行链和重复数据包没有出现在产物中。

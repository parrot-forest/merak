# 低层接口清理与功能迁移

当前采用唯一正式 API，不保留历史源码或二进制签名。引擎只有 `MerakEngine.createAndStart` 装配入口，配置通过不可变 builder 创建，提交使用 `submit / submitDurable / resume` 和 `JobHandle`。完整接入见[可替换运行时指南](PLUGGABLE-RUNTIME-GUIDE.md)。

`core` 中实际使用的策略构图与数据类型编译到共享业务内核。`internal` 的跨包可见类是实现细节，不是宿主扩展协议；选择 Actor 不会进入另一套旧 API 或旧状态机。

## 已删除的入口

| 原类型或方法 | 当前处置 | 正式用法 |
| --- | --- | --- |
| `EngineApi / StoreApi / StrategyLoader / StrategyManager / Extension` | 无行为空壳已删除 | 正式引擎、`RunStore`、任务与图合同 |
| `ApplicationInfo` 与 `JobContext.appInfo` | 空标记、未使用字段及构造参数直接删除 | 参数或 `ExtData`，以及完整运行元数据 |
| 配置 setter、位置构造器、conf 别名及 executorType | 已删除 | `MerakConfigurator.builder()`、`RuntimeConfiguration` 与 `RunOptions` |
| 引擎公开构造器、二次启动、旧同步/异步/回调执行入口 | 已删除 | `createAndStart`，返回统一 `JobHandle` |
| `TaskContext` 及其 updateInOut | 原上下文类型和转发层已删除 | 唯一 `MerakTaskContext`，异步 body 使用 `AsyncTaskContext` |
| `TaskNode.onToOutNode / onReady / monitor` 及对应开关 | 替换式路由、未实现监控与就绪钩子已删除 | 正式分支/Join、有界事件及资源观测 |
| `ReadyDetector / SimpleReadyDetector` | 类型已删除 | 图依赖及 `NodeControls` |
| `StrategyTask / StrategyStartTask / StrategyEndTask` 同义基类 | 能力并入正式策略类型，转发层删除 | `MerakStrategyTask / MerakStrategyStartTask / MerakStrategyEndTask` |
| `TaskFactory / DSLParserCreate / DAGSchedulerCreate / ExtensionScope` | 静态登记及线程作用域删除 | 实例 `ExtensionRegistry` 和显式冻结编译上下文 |
| TaskRegistry 无版本 register/resolve | 已删除 | `registerVersion` 和确切 `TaskReference` 的 `bind` |
| 同义停止能力方法与旧默认字段省略器 | 已删除 | 唯一停止合同及完整显式计划字段 |

上述删除保留原来源身份、原始 SHA 和显式替代映射，不能通过移除原来源登记来使对账通过。调用方必须重新编译；持久数据仅接受当前正式格式，不使用兼容 reader、字段别名或隐式降级。

## 保留的实际能力

- `ExtData` 是宿主附加数据，随作业浅引用传递；可变对象的并发安全由宿主保证。
- `JobContext / JobInfo / JobManager` 保存实际任务元数据，不持有独立执行引擎或 Actor。不能通过这些元数据启动第二条运行链。
- `Metrics` 提供常数空间累计观测；独立创建的收集器不会自动与某个引擎绑定。
- 策略输入/输出通知、系统 Start/End 行为及默认空钩子仍有明确运行语义，统一由生命周期调用；空默认方法不代表待补的另一条执行路径。
- `DAGScheduler.optimize` 是真实编译扩展，只优化定义，不运行任务。每次编译工厂提供新实例，宿主共享单例按完整调用串行并支持取消等待。
- `TaskId` 和颜色标记用于展示及构图检查；运行身份使用 runId、节点代际和 attempt，不能依赖重置展示计数定位运行。

正式上下文中的生命周期只执行一次；body/post 双失败保留 body 并记录次级失败。可变上下文不能跨线程并发写入，异步续接不重复执行 pre。匿名内存任务仍可通过代码图 Supplier 使用，但不取得版本化发布或持久身份。

策略流水线的每个逻辑任务单独描述并计数。声明式节点工厂接收冻结的任务/配置/控制声明；未声明实现或复用可变任务实例不能冒充可恢复图。详见[策略元数据](STRATEGY-METADATA.md)、[实例扩展](EXTENSION-REGISTRY.md)及[API 合同](API-CONTRACT.md)。

删除清单与源码、实际制品、原用例和故障恢复分别验收。文档记载删除，不等于完整 T18 或独立交付已经通过。

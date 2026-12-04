# 低层接口与兼容迁移

Merak只有`MerakEngine`这一执行入口。`core`中的策略建图类型会编译到同一Actor运行时；`internal`虽有公开可见类供包内跨目录调用，不是宿主扩展协议。

本轮对`src/main/java`中的空类型、空方法、`return null`、`UnsupportedOperationException`及公开低层扩展逐项分类。保留公开签名；弃用不代表删除，也不宣称空壳已经实现对应能力。

| 类型或方法 | 处置与合同 | 使用者迁移 |
|---|---|---|
| `core.engine.EngineApi` | 弃用；create只返回无行为兼容对象 | 使用`MerakEngine`提交、取消及关闭 |
| `core.store.StoreApi` | 弃用；不存储数据或恢复运行 | 当前不能以此实现恢复；真实RunStore按T09交付，届时使用它的显式合同 |
| `core.strategy.StrategyLoader` | 弃用；没有方法或自动加载行为 | 用Builder或JSON显式生成`ActorAgentGraph`；版本发布按T04实现 |
| `core.strategy.StrategyManager` | 弃用；不管理执行状态 | 用`TaskRegistry`绑定JSON任务，用`MerakEngine`执行 |
| `extension.Extension` | 弃用；不发现插件、不拦截执行 | 覆写`Task`的pre/execute/post；不要依靠继承空类自动生效 |
| `ApplicationInfo` | 保留兼容标记，无服务发现含义 | 业务元数据显式放参数或`ExtData` |
| `ExtData` | 保留有效合同：宿主继承标记，Job到任务浅传递 | 使用`job.setExtData`与上下文getExtData；并发安全由宿主保证 |
| `metrics.Metrics` | 工厂兼容保留，现已提供常数空间累计采集和只读快照 | 使用`engine.metrics()`读取真实引擎指标；单独create的collector不自动与引擎绑定 |
| `JobContext`的app/store/engine字段 | 保留注入容器，默认未注入时为null；不是运行服务发现器 | 显式持有`MerakEngine`，不通过占位字段提交或恢复 |
| `TaskContext.updateInOut` | 弃用；无运行时调用 | 输入通过`inputs/input`或typed input；输出通过setter发布 |
| `TaskNode.onToOutNode` | 弃用；不执行动态路由，非标准覆写在编译期明确拒绝 | 静态依赖用图Builder；动态分支按T06统一节点协议提供 |
| `TaskNode.onExecuteTaskMonitor` | 弃用；monitor=true在业务前拒绝 | 不依赖隐式Actor消息；有界观察协议按T03-09提供 |
| 自定义`ReadyDetector` | 低层独立使用可保留；统一运行时编译拒绝 | 在图依赖中表达就绪条件；不能把接受对象误认为已支持调度 |
| `TaskId/reset`与颜色标记 | 保留展示/测试兼容；运行UUID及拓扑校验不依赖这些可变字段 | 持有`JobHandle.id`定位运行；不在生产重置展示计数 |
| `DAGScheduler.optimize` | 保留真实扩展钩子；编译期实际调用 | 只优化定义，不执行任务；ExtensionRegistry每次编译工厂提供新实例，旧单例整段串行 |
| 系统Start/End空execute和onStart/onEnd | 保留有效无操作哨兵及可覆写生命周期 | 需要业务起止行为时覆写相应钩子，运行路径已有回归验证 |
| 普通/策略pre、post、输入输出空默认钩子 | 保留有效默认行为；已接入全部支持入口 | 通过覆写获得行为；execute失败仍执行post，保留suppressed |
| StrategyTask/StrategyStartTask/StrategyEndTask基础execute | 保留明确失败的基础实现，错误指出必须覆写的方法 | 选择对应MerakStrategy适配类实现业务，不能直接把基础类当业务任务 |
| `EnumUtil.parseIgnoreCase`的null | null输入返回null；未知非null字符串抛IllegalArgumentException，不是未完成实现 | 使用调用处显式空值处理，不把异常吞掉 |
| 空构造器、record、内部消息接口及私有工具构造器 | 保留语言结构，无占位功能含义 | 不据此推导第二条运行后端或额外扩展协议 |

API兼容夹具覆盖原公开签名；节点monitor、路由和自定义ready在副作用前拒绝，由扩展钩子回归验证。弃用类型的构造器和create仍保留，宿主可以逐步迁移。所有新运行能力在计划中的专项任务验收后才进入可用能力说明。

TaskFactory、DSLParserCreate与DAGSchedulerCreate的全局登记保留作为兼容默认来源；
引擎在启动时固定快照，不再在异步编译期间读取新的全局覆盖。
显式ExtensionRegistry入口和自动注解发现的本地行为、每次编译工厂、单例串行及取消等待
见[实例扩展合同](EXTENSION-REGISTRY.md)。底层手工create取得原始对象的并发仍由宿主负责。

旧Dag的完整流水线和显式版本声明见[策略元数据](STRATEGY-METADATA.md)：原型仅供定义校验，
addDeclaredTaskNode工厂接收冻结声明并创建新节点/Task，可纯编译后发布；仅附加描述的
原无参工厂或共享Task实例不能取得这种发布身份。逻辑任务限额覆盖旧流水线，空流水线拒绝。

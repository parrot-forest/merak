# 任务版本与配置合同

`TaskRegistry` 是实例注册表。唯一任务登记入口为 `registerVersion(descriptor, factory)`，按 `bind(TaskReference, configuration)` 选择确切版本；宿主组合任务使用 `registerComposedVersion`。类型和版本必须非空且不超过256字符。同类型不同版本可共存，同类型/版本重复登记失败，没有隐式 latest、自动降级、无版本登记或 resolve 入口。

匿名内存任务通过代码图的 `Supplier<Task>` 使用，不通过 JSON 注册表。策略流水线尚未声明版本的任务可以保留名称元数据，但不会获得发布或持久恢复身份。

## 描述与绑定

`TaskDescriptor` 包含任务引用、配置 Schema、效果、恢复及停止合同。描述必需，`TaskBinding` 不再允许空描述。

| 字段 | 值与约束 |
| --- | --- |
| `Effect` | `UNKNOWN`、`PURE`、`READ_ONLY`、`WRITE` |
| `Recovery` | `NONE`、`REPLAY_SAFE`、`IDEMPOTENT`、`RECONCILE` |
| `StopContract` | `NONE` 或写任务明确承诺的 `CANCEL_ACK_NO_EFFECT` |

`UNKNOWN` 只能声明 `NONE`；写任务不能使用通用 `REPLAY_SAFE`，必须明确幂等或查账合同。`CANCEL_ACK_NO_EFFECT` 要求工厂、钩子及同步代码不提交效果，且每个写操作只在实际取消、确认没有提交效果后提供证明。这些是宿主保证，框架不会从声明推导供应商行为。

`TaskDescriptor.inMemory(type, version)` 使用任意对象配置 Schema、`UNKNOWN/NONE`，可用于内存图，不能发布为可恢复任务。

绑定固定工厂、描述和配置，只有运行时调用 `get()` 才创建任务；注册、解析、构图及导出不会试构造业务对象。初始化异常或返回空任务属于实际运行失败。工厂闭包仍可能可变，并发安全由宿主保证。

登记使用不可变状态原子发布；重复版本竞争只有一个成功。`snapshot()` 返回只读快照，`descriptors()` 返回只读描述列表。每次 JSON 解析使用一个完整注册快照，不读取随后发生的注册修改。

## 配置 Schema

配置使用公开的 networknt JSON Schema validator 1.5.3，方言为2020-12。标准 meta-schema 从 JAR 资源读取；用户 Schema 不加载外部网络、文件或任意 classpath 资源，允许本地文档引用。

启用 format 断言，不宽松转换类型，不把 default 写入配置。引用守卫保留 `$ref/$dynamicRef` 语义：每次校验独立维护引用栈，同一 Schema 和输入位置重复进入明确拒绝，活跃引用上限64；正常消耗输入的递归仍可用，finally 清理不影响并发校验。

Schema 的 UTF-8 上限为65536字节，嵌套64，数值 token 128字符；拒绝重复属性、尾随文档和其它方言。不暴露可变 JsonNode，规范文档摘要按对象键排序计算，数组顺序保持；toString 不输出正文。

版本化配置只接收不含 null 的 JSON 值，包括标准 JDK 数值、字符串键 Map 和 List；不接收 Values 默认槽、任意 POJO 或自定义 Number。容器递归冻结，共享引用保留，循环、超过64层或1024个新容器均在 Schema 求值前拒绝；字符串及键按 UTF-8 字节记账并受1 MiB预算约束，JSON 入口另校验原始文档大小。

配置不匹配抛 `IllegalArgumentException`，不返回原值或断言正文。JSON 错误包含受限 Pointer：缺版本属于无效文档，已提供但未登记的类型/版本属于未知任务；动态图还会按宿主白名单拒绝未获授权的任务。

## JSON 与计划

图 JSON 显式包含 `schemaVersion=1`，每个任务显式包含版本：

```json
{"schemaVersion":1,"nodes":[{"id":"double","tasks":[{"type":"double","version":"2","config":{"value":21}}]}]}
```

`GraphPlan` 只导出格式17。`NodePlan.taskBindings` 使用三种正式元数据类别：

- `OPAQUE`：匿名代码任务，没有宿主可校验的版本合同。
- `UNVERSIONED`：具备名称但未声明版本的策略流水线任务；不是无版本 JSON 注册入口。
- `VERSIONED`：确切类型/版本、配置 Schema 及配置摘要、效果、恢复和显式停止合同。

计划不包含配置正文、工厂、任务对象、参数或结果。策略原流水线可以由一个执行工厂承载，但每个逻辑任务按序描述及计数。`equals` 比较结构和绑定元数据，`sameStructure` 只比较结构；两者都不能独自证明业务工厂行为或替代宿主实现版本。

完整版本声明可以生成 `definitionHash(handlerVersion)` 并发布。宿主代码或闭包变化时须更新实现版本，不能保留旧版本号冒充相同行为。匿名或未版本化的任务不会因此获得发布及持久恢复能力。

详见[图发布](GRAPH-PUBLICATION.md)、[策略元数据](STRATEGY-METADATA.md)、[节点执行策略](NODE-EXECUTION-POLICY.md)、[图绑定](GRAPH-BINDINGS.md)，实际 JAR 示例为 `VersionedTaskExample`。

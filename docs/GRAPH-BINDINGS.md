# 图输入与输出绑定

所有绑定仍编译到同一个 ActorAgentGraph 和 GraphPlan，在原协调器和工作线程执行。
代码入口为 `NodeBindings`、`ValueBinding`、`ValueReference` 以及 Builder 的
`boundNode`、`inputSchema`、`output`。普通 `node` 和旧 JSON 保持原合同。

已有图（包括StrategyGraphs.compile的策略图）可用withOutputMapping(mapping)生成
新的输出投影定义。原节点/工厂、输入schema及自定义GraphLimits保留，未知引用和
绑定总数仍在纯校验中拒绝，不调用业务工厂。空映射表示显式空投影，旧图不变；
原GraphReference不复制到新定义，需重新prepare/publish。实际JAR策略投影已回归。

## 值来源

| JSON from | 代码引用 | 读取内容 |
|---|---|---|
| parameter | ValueReference.parameter(key) | 本次运行参数 |
| output | ValueReference.output(node, key) | 指定节点成功发布的输出 |
| result | ValueReference.result(node, key) | 指定节点自己的成功结果贡献，不含其祖先 |
| localOutput | ValueReference.localOutput(key) | 当前节点流水线的局部输出 |
| localResult | ValueReference.localResult(key) | 当前节点流水线的局部结果贡献 |

`localOutput/localResult` 仅用于节点 outputMapping。其它节点引用自动加入直接依赖，
按原依赖、输入绑定、输出绑定声明顺序去重；未知节点、自引用和循环在构图时拒绝。
最终图 outputMapping 可读取任一成功节点，不增加或删除节点，不裁剪独立组件。
key 省略或 null 时读取 Values 默认槽；字符串键是字面值，不是路径或表达式。

`ValueBinding.required(reference)` 和 JSON 的 required=true 要求值存在；
optional 或 required=false 在缺失时省略目标键。required 默认为 true。null 不作为业务值。
目标键非空且最多256字符，同一映射中不得重复。默认所有映射总计上限100000，
由 GraphLimits.maxBindings 和 JsonGraphParser.Limits.maxBindings 调整，允许0。

## 执行与提交

节点输入在工作线程、创建任何本节点任务之前解析，任务通过 `ctx.boundInputs()` 读取。
它与 parameters、原直接前驱 inputs、inheritedResult 和本节点 result 分开保存，
普通任务与策略视图读取同一份绑定值。缺失的必需参数在编译线程提前拒绝；
依赖输出缺失在目标节点执行前失败，不调用目标工厂。

节点 outputMapping 在全部任务与 post 钩子完成后投影；outputSchema 校验投影结果。
缺少必需值或 schema 不匹配时节点 FAILED，不发布其局部输出或结果。
投影只改变对后继和 Job.outputs 发布的输出，不改写本节点 result 贡献。
未配置投影时保留原输出；显式空 outputMapping 或 projectOutput() 发布空输出。

最终图 outputMapping 替换 Job.result 的默认全节点贡献合并，Job.outputs 仍保留成功节点输出。
运行成功但缺必需最终值时，Job 转为 FAILED，已成功节点保持 SUCCEEDED。
原本失败、取消或超时的运行只投影已有成功贡献，缺失项省略，保留原终态和原因。
显式空图投影返回空结果。全部节点仍必须完成；选择一个输出不提前结束其它组件。

## Schema 与参数边界

图 inputSchema 在固定图或参数生成图编译后校验参数；节点 inputSchema 校验绑定输入，
outputSchema 校验最终发布输出。统一使用 ConfigurationSchema 的2020-12合同、资源限制
和本地引用守卫，不加载外部schema。详见 [任务注册合同](TASK-REGISTRY.md)。
配置schema不自动替代输入输出schema，后者需显式声明。

启用schema的值限于无null、无默认槽的JSON对象及受支持的JSON值；递归冻结集合。
任意POJO、自定义Number、循环容器等明确拒绝，不调用业务getter序列化。
没有schema时沿用 Values 外层只读、业务对象浅引用合同。图参数在提交时只冻结外层；
schema 深冻结发生在编译线程，宿主不得在其间修改嵌套对象。

## JSON 与计划

新字段要求显式整数 `"schemaVersion":1`，省略时仅接受原字段和任务 version。
当前不接受其它schemaVersion或自动迁移。节点执行/分支/扇出/循环控制已接入同一模型，
事件等待与Agent仍在实施；完整图引用见[发布合同](GRAPH-PUBLICATION.md)。

```json
{"schemaVersion":1,"nodes":[
 {"id":"source","tasks":[{"type":"source"}],
  "inputBindings":{"seed":{"from":"parameter","key":"seed"}}},
 {"id":"double","tasks":[{"type":"double"}],
  "inputBindings":{"value":{"from":"output","node":"source","key":"raw"}},
  "outputMapping":{"answer":{"from":"localOutput","key":"computed"}}}
],"outputMapping":{"answer":{"from":"output","node":"double","key":"answer"}}}
```

解析拒绝未知字段、来源和无效类型，错误用受限JSON Pointer定位。
GraphPlan自formatVersion=5保存 schemaVersion、引用、required、投影开关、顺序、schema/配置/策略摘要及可选发布引用；当前格式10另含节点执行/分支/扇出/循环控制。
不包含参数、输出、配置正文或工厂。sameStructure 只比较结构；equals 还比较绑定元数据及
映射声明顺序。两者都不能证明完整业务行为或持久恢复兼容性；声明内容的definitionHash需显式提供handlerVersion。

真实独立JAR示例：[GraphBindingsExample.java](../examples/consumer/src/main/java/example/GraphBindingsExample.java)。
测试覆盖代码/JSON计划等价、默认槽、各节点局部结果冲突、空投影、纯校验、限额、失败、
取消/超时、独立组件和策略视图。StrategyProjectionPolicyTest覆盖已编译策略的原起止
约束、工厂次数、保留schema/限额、新投影引用清除、显式空投影和必需输出缺失。
phase-exit-gap-full双JDK各724库+26默认+26宿主消费者通过，实际JAR策略投影得到
selected=42。版本化图内存发布和现有控制已实施，事件等待/Agent/恢复仍按对应任务推进。

# 图引用、版本发布与回退

GraphRegistry 是有界内存发布表，PublishedGraph 保存不可变 ActorAgentGraph 及其 GraphReference。
发布、引用解析、代码图、JSON 和策略子类均进入同一图模型和运行时，不增加执行器或数据库。

## 身份与准备

GraphReference 的五个字段是 graphId、graphVersion、schemaVersion、definitionHash 和 handlerVersion。
名称/版本非空且最多256字符，schemaVersion为正整数，hash为64个小写十六进制字符。
当前图定义schemaVersion为1。完整引用解析会比较全部字段，任一不符均拒绝，不静默回退。

`PublishedGraph.prepare(id, version, handlerVersion, graph)` 纯校验后生成身份，不调用任务工厂。
当前发布要求每个任务使用TaskRegistry确切版本绑定，或旧Dag的显式任务/节点声明及冻结声明工厂，
配置已校验并递归冻结。普通代码图、JSON、参数生成图和策略子类都可用版本绑定；旧Dag
通过StrategyGraphs及addDeclaredTaskNode提供同一发布身份。匿名Supplier、无版本登记或未绑定
声明输入的旧工厂仍明确拒绝发布，其普通内存执行保留。详见[策略元数据合同](STRATEGY-METADATA.md)。

definitionHash 的格式为 definitionFormat=1，摘要包含 handlerVersion 和不带发布引用的完整计划：
节点声明及流水线顺序、任务类型/版本、配置schema及配置摘要、效果/恢复声明、依赖、
输入输出绑定顺序与必需标记、投影开关、图及节点schema摘要，以及执行/排队预算和完整重试策略。
策略节点还包括逻辑Task序列、节点实现/钩子版本/工厂类别和已知管理元数据摘要。
同一内容改graphId或graphVersion不改变内容hash，改handlerVersion会改变hash。
从已发布图再次发布不会把旧引用递归计入新hash。

当前计划统一导出formatVersion=17，包括默认策略、执行域、停止合同和扇出结果模式都参与身份。
从格式5升级时需重新编译和发布，不能给新图套用旧definitionHash；JSON输入的
schemaVersion仍为1。当前同步重试准入、时间线和迁移示例见[节点执行策略](NODE-EXECUTION-POLICY.md)。

配置摘要采用带类型的结构流，区分Integer/Long/Float/Double/BigInteger/BigDecimal、
负零、十进制scale、Map/List和标量，并保留Map迭代顺序及List顺序。配置对象顺序改变
也会保守地改变身份，因为工厂可观察该顺序；需要跨进程稳定身份时使用明确有序的输入，
不要依赖Map.of等未承诺的迭代顺序。Jackson生成器直接写入摘要流，不生成业务正文制品。
计划只导出配置摘要，不导出配置值、工厂对象、参数或结果。

handlerVersion 是宿主对实现/闭包的版本声明。框架不反射序列化lambda、业务字段或字节码，
也不能证明两个宿主提供的同名同版本工厂行为相同。变更实现或捕获配置时须更换声明版本。
发布身份本身不证明外部效果幂等或跨版本兼容；可选持久运行另按
[公开持久合同](DURABLE-RUNTIME.md)执行，恢复要求完整引用及宿主handler保持匹配。

## 原子发布与alias

`registry.publish(id, version, handlerVersion, graph, alias)` 先准备图，随后原子加入版本并切换alias。
也可先prepare，再publish(prepared, alias)，省略alias表示只登记确切版本。
同一graphId/version不得重复发布，即使内容相同也拒绝；并发重复发布只有一个成功。
校验失败、容量不足或重复版本均不会部分登记版本或改变alias。

alias按graphId隔离，`activate(alias, reference)`切换到已存在且完整身份匹配的版本。
回退是将alias切回保留的历史引用。`compareAndSetAlias(alias, expected, next)`提供条件更新，
expected=null表示alias尚不存在；竞争失败返回false，不覆盖其它更新。
resolveVersion不隐式选择latest，resolve(reference)核对完整身份，resolveAlias显式读取alias。

snapshot返回只读时点快照；后续发布/切换不改变它。versions和aliases查询只读，不暴露工厂。
原注册表保留全部历史版本，不后台自动删除。`copyRetaining`可在维护窗口创建只保留
明确引用及全部alias目标的新表；宿主须同时提供持久活动/暂停run的完整引用，旧表和快照
不变。维护及归档顺序见[历史保留与回收](RUN-RETENTION.md)。
默认最多10000个版本、10000个alias，可用构造器调整，alias上限可为0。
达到上限明确拒绝，不无限增长；该内存合同不是持久存储或历史清理方案。

## 提交时固定

`MerakJob.referenced(name, registry.selectAlias(id, alias))` 保存查找条件，每次submit接收时
原子解析一次并把确切图写入提交快照。排队、编译、运行期间均不再读取alias；
重用原Job的新提交会重新解析。selectVersion和select(reference)分别选择确切版本和完整引用。
未知或不匹配的选择在接收时同步拒绝，释放原Job标记和已预留资源，不创建业务任务。
选择式Job不能同时设置固定graph、生成器或DSL。

`MerakJob.published(name, published)` 和普通 `MerakJob.of(name, published.graph())` 直接固定版本。
withParameters和withTimeout保留图引用。解析后提交快照不保留源发布表选择器；
完成句柄保留引用、计划和元数据，不保留源表或已完成图的工厂闭包。普通及持久句柄在
自身运行结束时释放引擎控制引用；仅保留句柄、释放关闭引擎后，发布表和宿主扩展/任务
工厂捕获对象可被回收。真实GC测试覆盖此边界；宿主主动放入结果或诊断的数据仍由宿主负责。

`handle.graphReference()` 在接收已固定图时即可读取，即使编译排队、取消或超时仍保留。
`handle.plan()` 继续按原合同在成功编译后可用。参数生成器返回已发布图时，引用在编译后
通过计划可见，之前没有凭空生成引用。RunEvent增加可选graphReference；接收时已知的引用
进入全部事件，生成图编译前的历史事件保持空值，不被事后改写。

## JSON确切引用

解析器需显式配置发布表：`new JsonGraphParser(tasks, limits, graphs)`。
引用文档只接受schemaVersion和graphRef，不能混入nodes、inputSchema或outputMapping。

```json
{"schemaVersion":1,"graphRef":{
 "graphId":"answer","graphVersion":"2","schemaVersion":1,
 "definitionHash":"0000000000000000000000000000000000000000000000000000000000000000",
 "handlerVersion":"handlers-1"
}}
```

示例hash仅展示格式，必须替换为实际发布引用。JSON解析在parse时核对全部身份并固定图，
不在后续submit时重新查alias。引用图同样接受该解析器的节点、边、任务、标识符和绑定上限
检查，不能借用已发布图绕过Limits。错误用JSON Pointer定位且不回显业务配置或异常链。

GraphPlan当前导出格式为17，包含配置/策略摘要、逻辑任务数、执行工厂数、节点策略、
分支/join、FanOut/Loop声明和可选graphReference；
equals比较这些元数据，sameStructure只比较逻辑拓扑/流水线结构。TaskPlan、NodePlan
和RunEvent只保留完整正式构造合同，所有字段须显式提供。

实际JAR示例：[GraphPublicationExample.java](../examples/consumer/src/main/java/example/GraphPublicationExample.java)。
测试覆盖摘要类型/顺序/版本/绑定变化、纯发布、CAS竞争、失败原子性、历史回退、排队及在飞
固定、完整JSON引用、解析限额、生成图、策略子类、取消/超时、事件身份及完成后的GC边界。

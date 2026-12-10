# 引擎实例扩展

`ExtensionRegistry`登记策略任务类型、DSL解析器和DAG调度器。JSON的`TaskRegistry`
负责版本化任务工厂及配置schema；两者最终编译到同一图和运行时。
静态登记器及隐式线程作用域已经删除，所有查找都使用明确的注册实例。

## 注册与快照

`new ExtensionRegistry()`只带内置parser/scheduler工厂，不自动扫描任务。
用`registerTask(type)`、`registerTask(alias, type)`或`registerTasks(map)`登记任务。
批量登记在全部名字和构造器验证通过后，以CAS一次发布；重复或非法项不发布部分状态。
普通任务不在登记时构造。显式别名不要求任务类声明静态名字。

`discoverTasks("example.tasks", "example.shared")`将宿主明确指定包内的注解声明加入当前实例。框架不会扫描未指定的包，也不会把扫描范围固定为框架自身包。
包名必须明确且合法，空参数、null、重复项或通配符在扫描前拒绝；不要求宿主使用框架包名。普通静态名字只读取元数据；
自定义实例别名需要构造一次探针。重复发现也按重复登记拒绝，不覆盖已有声明。

`MerakConfigurator.builder().extensions(registry).build()`构建时固定只读快照。
`MerakEngine.createAndStart(configuration)`只接受完整配置，创建成功即为可用引擎。扩展快照构建时冻结，默认配置不带宿主任务。
默认配置只有内置parser/scheduler，不隐式发现任务；宿主如需注解扫描，应先显式调用
`new ExtensionRegistry().discoverTasks("example.tasks")`，再将结果放入配置。
`engine.extensions()`与`configuration.extensions()`返回同一只读快照；只读快照上的发现和登记操作在扫描前拒绝。
源表后续新增声明仅影响此后从源表构建的新配置；`toBuilder()`沿用已经固定的快照。
配置与引擎均不保留可变源表引用，避免未来新增对象延长宿主类加载器的生命周期。
释放注册实例和运行后，元数据缓存不会独自保留任务类加载器。

宿主构图可以显式使用`engine.extensions().newTask(alias, jobName)`。
带`MerakJob`的创建重载使用对应构造器，不回退到无参构造器。
创建返回的失败保留原始原因；任务会初始化独立身份和作业名字。

## 解析器上下文

`DSLParser.parse(MerakJobDSL dsl, ExtensionRegistry extensions)`接收本次编译的只读快照。
解析器使用`extensions.newTask(...)`创建策略任务；不会读取其它引擎或源表后续新增的声明。
直接调用`registry.parse(name, dsl)`也会固定同一份解析器与任务类型快照。
宿主自行创建的线程或任务需要显式持有快照；框架不通过线程局部状态传播注册表。

配置默认parser/scheduler名字按选定快照校验，未登记则在运行时启动前拒绝。
`configuration.validate()`预检本配置自己的冻结扩展表，没有另传注册表的校验旁路。
无效限额、超时、执行器或默认名字不会触发注解别名探针。

## 编译工厂与共享单例

`registerParserFactory(name, supplier)`和`registerSchedulerFactory(name, supplier)`只登记工厂，
注册、快照和启动不会调用supplier。每次实际编译才创建新实例，默认扩展也遵守此合同。
工厂返回null、抛错或复用旧实例时，该次编译失败并保留原始原因。
身份检查使用弱引用，不调用业务对象的equals、hashCode或toString。
supplier本身可能被并发调用，其闭包线程安全由宿主保证。

`registerParser(name, parser)`和`registerScheduler(name, scheduler)`显式共享单例。
同一对象跨注册表和引擎使用同一把可中断锁。parser的完整parse、scheduler的
setDag/optimize/scheduler分别作为一段操作串行执行。
锁等待消耗有界编译资源与总deadline；取消或超时中断等待，不在释放后补执行。
已经运行且忽略中断的宿主代码不能被强行终止，迟到结果由运行时拒绝。

快照固定名字和对象引用，不深复制扩展对象。解析器必须返回本次请求独立的可变Dag，
调度器不得在后续编译中修改已经交付的节点。任务和节点实例仍遵守并发复用保护合同。

独立JAR例子见[InstanceExtensionsExample.java](../examples/consumer/src/main/java/example/InstanceExtensionsExample.java)。
隔离测试覆盖同名双实例、在飞编译、惰性工厂、单例锁等待取消、批量登记原子性、
借入线程上的显式查找、注解隔离和实际GC释放；各批结果以任务证据为准。

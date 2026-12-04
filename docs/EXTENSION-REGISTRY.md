# 引擎实例扩展与兼容登记

ExtensionRegistry 管理旧策略 Task 类、DSLParser 和 DAGScheduler 的实例登记。
它与 JSON 的 TaskRegistry 分工不同：后者仍负责统一 Task 工厂、确切版本和配置schema，
不依赖全局表。两种注册入口都进入唯一 TaskGraphCompiler、ActorAgentGraph 和运行时。

## 创建与快照

`new ExtensionRegistry()` 只带内置 parser/scheduler 的每次编译工厂，没有自动扫描或全局任务。
用 registerTask(type) 或 registerTask(alias, type) 登记策略类；公开构造器和具体类型检查
沿用 TaskMetadata，不试构造普通Task。类型静态名称检查与显式别名均保留。
同一实例内重名拒绝；批次并发发布使用不可变状态CAS，已取得快照不会改变。

`MerakEngine.createAndStart(configuration, registry)` 或 `new MerakEngine(registry)` 在启动时
固定只读快照。启动后的源注册表修改供其它引擎使用，不改变已经启动的引擎或运行。
`engine.extensions()` 返回本引擎固定快照，关闭后仍可读取；未启动时抛生命周期错误。
在宿主线程构图时用 `engine.extensions().newTask(alias, jobName)` 明确选择本引擎工厂。
成功启动后引擎释放可变源registry引用，只持有固定快照，不连带保留源表未来新增的对象。
带 MerakJob 的 newTask 重载保留旧有专用构造器合同，不自动回退到无参构造器。

没有显式registry的兼容引擎启动时发现 `merak` 包中声明自动登记的策略类型，并合入
当时全局TaskFactory、parser和scheduler的登记快照；显式全局任务登记优先于发现类型。
自动发现仅填充新引擎本地快照，不改写全局TaskFactory。宿主仍可显式调用
AnnotationProcesser.process 操作旧全局表。自定义注解实例别名可能需要构造一次探针，
这是既有注解发现合同；显式别名登记避免这类初始化。

配置默认parser/scheduler名称按选定快照校验，未登记即在创建运行时前拒绝；
`configuration.validate(registry)` 可显式预检对应实例，普通validate保留兼容查询。
普通限额、超时、执行池及默认名称校验先于注解发现，不因无效配置触发别名探针构造。

## 每次编译工厂

`registerParserFactory(name, supplier)`、`registerSchedulerFactory(name, supplier)` 登记惰性工厂。
注册、快照、配置预检和启动不会调用supplier，实际编译才创建实例。
默认parser和scheduler也按每次编译创建，不共享 StaticDAGScheduler 的可变dag字段。

工厂必须每次返回新的实例，不能用返回缓存对象的supplier冒充工厂。包括顺序复用在内的
重复实例会在使用前失败；null或工厂抛错同样成为该次运行FAILED，保留原始异常。
实例身份检查不调用业务对象的equals/hashCode/toString。登记使用弱身份引用，
不因为历史工厂实例而永久保留业务对象或类加载器；活跃定义本身仍持有其工厂和类。
supplier闭包的线程安全由宿主负责，两个编译线程可能并发调用同一supplier。

## 旧单例与静态兼容

registerParser(name, parser)、registerScheduler(name, scheduler) 用于显式共享单例。
引擎使用全局弱身份索引为同一对象找到同一把可中断锁，跨注册表和引擎也串行调用。
parser的完整parse在锁内，scheduler的setDag、optimize和scheduler组成一次锁内操作。
等待占用原有界编译线程和总deadline；取消或超时中断锁等待，不在锁释放后再调用扩展。
已经执行且忽略中断的宿主方法仍无法被强行停止，迟到编译结果按原协议丢弃。

旧 MerakEngine.registerMerakTask/registerDslParser/registerDagScheduler 和底层静态登记
保留覆盖语义，但只影响之后启动的兼容引擎及显式全局调用。
新增静态 registerDslParserFactory/registerDagSchedulerFactory 提供同样的惰性工厂兼容方式。
旧单例parser现在串行化，依赖单个对象并发parse的宿主应改为每次编译工厂。
底层 create 返回原始扩展对象的手工调用不属于引擎的受控编译流程，由调用者管理并发。

## 线程作用域与边界

编译和节点工作调用进入引擎快照作用域，静态TaskFactory.newTask/taskIsRegister以及
parser/scheduler兼容查询读取该快照，未知任务不能回退到其它引擎或全局登记。
编译或任务失败、正常返回时都恢复先前线程状态，借入线程不残留引擎类引用。
作用域只覆盖同步调用栈，不传播到宿主自行创建的线程、Future回调或取消动作；
这些位置需要显式持有只读registry。运行内部的静态全局登记或注销明确拒绝，
避免业务调用改写其它引擎的未来默认值；实例局部TaskRegistry不受此限制。

扩展对象的业务字段不会反射深复制；实例快照固定名称和对象引用，不保证宿主对象本身
不可变。使用原始Task对象直接构建的策略Dag仍遵守原有任务实例并发保护合同。
parser应返回本请求独立的可变Dag，scheduler不得在后续编译中改写已经交付的节点。
这里没有新增编译器、工作池、执行引擎或运行状态模型。

独立JAR例子：[InstanceExtensionsExample.java](../examples/consumer/src/main/java/example/InstanceExtensionsExample.java)。
ExtensionIsolationTest覆盖双实例同名解析、在飞编译期间全局覆盖/注销、实际并发工厂、
重复实例、共享单例取消/超时锁等待、借入线程清理、原始工厂异常、CAS登记和注解发现隔离。
ExtensionRetentionTest真实GC验证运行中引擎不保留可变源表和已完成的工厂实例；修复前的
源表保留反例报告独立保存，不用功能回归通过替代引用释放验证。

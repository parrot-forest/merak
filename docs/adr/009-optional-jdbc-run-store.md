# ADR-009：可选JDBC事务快照与单owner恢复

状态：采纳选型；生产JDBC存储、原owner运行树恢复、公开持久入口及自动提交栅栏已通过双JDK完整回归。Agent事务状态、效果对账和完整运行时强杀矩阵继续实施。

## 决策与证据

主实现选择JDK JDBC SPI下的事务快照，当前使用公开H2 2.4.240作为可重复合同测试基线。
默认内存执行不引入数据库驱动；宿主显式注入RunStore才开启持久模式。H2仅用于测试和
经过合同验证的本地部署，其他数据库须通过相同合同才能声明支持。数据库连接与凭证
来自宿主DataSource，不写入图、检查点、事件或模型上下文。

`tools/persistence-spike`为独立选型探针，未成为第二套生产运行时。JDK17/21各7项通过：

- H2状态与outbox同事务提交、回滚、关闭后重开。
- 新owner递增epoch后，即使旧owner知道最新revision也不能提交。
- 唯一事件ID冲突回滚同事务状态更新。
- 在提交前、提交后分别强制结束子JVM，重开文件后只读到对应的已提交状态和outbox。
- Akka Persistence 2.6.20的EventSourcedBehavior在同一ActorSystem中停止重建后重放事件。
- 新ActorSystem不能恢复testkit内存日志，明确它不是耐久存储插件。

原始报告分别在`docs/evidence/persistence-selection-java17`和`persistence-selection-java21`。
这是存储机制验证，未覆盖Merak节点/子图/Agent恢复，不能关闭T09-02至T09-15。

后续`jdbc-store-full-v2`已在实际`JdbcRunStore`上通过双JDK各956库+39默认+39真实
host-versions消费者完整回归，覆盖10个存储事务强杀边界。新增RunStore、StoredRun/
StoreCommit/StoredEvent、类型保真编码、schema检查、CAS/epoch、分方向去重与有界outbox。
追加分页总字节限制和采集器profile预检后完成最终复验，457文件候选摘要一致。
H2仅测试依赖，主库无需H2驱动。具体合同见[RunStore](../RUN-STORE.md)。该历史批次只覆盖
存储层，不能把保存任意checkpoint数据等同于已经保存并恢复完整Merak运行树。

原ExecutionCoordinator及FanOut/Loop/资源/等待/事件/期限的内部快照已实现，组件恢复仍使用
同一协调器与共享协议，不运行工厂。后续已接到原Guardian/JobActor的内部运行树导出/
恢复：冻结activation、动态控制、等待/重试/续跑时钟、历史节点及内部聚合消息一并恢复。
真实JDBC与三个原owner的接续执行专项通过。具体数据及时间政策见
[运行时快照](../CHECKPOINTS.md)。上述内部专项由测试显式驱动存储。

后续`durable-runtime-full`在原ActorRuntime中借入RunStore并使用独立有界存储执行面，
公开submitDurable/suspend/resume与原owner自动提交、只读视图及派发栅栏接线通过。
JDK17/21各1108库测试、40默认和40真实host-versions消费者，零失败/错误/跳过。
包括嵌套动态图、两引擎接管、持久事件去重、准备/读写超时、关闭落盘及三类期限恢复。
此批在同JVM创建引擎，不能代替实际运行时强杀矩阵，也未完成Agent与工具效果事务。
当前公开合同见[持久运行入口](../DURABLE-RUNTIME.md)。

真实运行时强杀进一步发现首次create与outbox分两事务的空隙，现以StoreCommit.initial
在同事务创建revision0/epoch1、完整快照、outbox及去重。其后嵌套恢复稳定复现旧H2
2.3.232关闭压缩AssertionError及已提交修订回退，原始数据库/trace保留并在初始化
schema前拒绝该已证实不安全版本；主库和JAR消费者测试驱动升为公开2.4.240，不向宿主
传递驱动依赖，也不禁用压缩、增加锚连接或放宽强杀边界。130项专项通过，含28种实际
运行时强杀及5次嵌套重复、10个存储强杀、公开API与存储/生命周期回归，详见
[真实强杀回归](../DURABLE-CRASH-TESTS.md)。原独立选型探针和历史232报告保持原件。

## 比较

| 维度 | JDBC事务快照 | Akka Persistence 2.6.20 |
|---|---|---|
| 运行状态所有权 | 原JobActor生成纯数据快照，存储不解释调度状态 | 可用EventSourcedBehavior拥有状态；迁移现有owner须重新规定事件与重放合同 |
| 原子边界 | 一次数据库事务保存revision/epoch、状态、预算、等待、去重与outbox | 日志原子写入事件；外部业务表/outbox需插件和应用层协调 |
| 依赖 | 生产代码只需JDK java.sql/javax.sql，宿主提供公开驱动 | 新增persistence/typed/query及stream等模块；耐久日志另需公开存储插件 |
| 恢复模型 | 校验图/handler/codec后导入快照；效果状态逐条裁定 | 重放已提交事件，再恢复snapshot/等待；仍须自行解决外部效果和版本迁移 |
| 运维 | 迁移schema、备份、事务/锁/空间、连接池和历史保留 | 另管理journal、snapshot store、删除/保留、插件配置与序列化迁移 |
| 已做验证 | 本地H2文件真实跨JVM强杀边界 | testkit同系统事件重放；未声称其具备跨进程日志能力 |
| 许可证 | H2发布POM列MPL2.0/EPL1.0，SPI是JDK公共API | 精确2.6.20发布POM为Apache-2.0，不推断后续版本许可证 |

依赖树和发布POM的许可证字段已进入探针报告。Akka的事件恢复模型可以满足持久需求，
但当前项目已有唯一协调器及清晰的快照边界；JDBC方案更直接地将预算、审批消费和
outbox置于一个可验证事务中，因此本轮只维护这一种耐久状态实现。不会同时接入
Akka Persistence生产状态机，也不会把不持久的testkit包装成可恢复引擎。

## 存储合同与接线顺序

1. 定义RunStore及不可变有界记录：runId、revision、ownerEpoch、确切GraphReference、
   格式/codec版本、绝对deadline、状态JSON和同事务outbox。只存JSON/显式标量，不使用
   Java对象序列化、类名反射、ActorRef、线程、闭包或SDK客户端。
2. 用JDBC实现schema预检、版本、有界读写、revision CAS与epoch fencing；DataSource是
   借入资源，store不能关闭宿主连接池。连接和事务每操作独立，错误回滚且不虚报成功。
3. 在原运行时增加独立有界存储执行面。owner冻结候选转换，提交成功后才发布接纳、
   结果或事件；存储期间封闭对应状态的前进，仍能响应取消/关闭。不得在owner上做JDBC。
4. 原ExecutionCoordinator、FanOutState、LoopState与等待表提供显式导出/导入，保留
   原run/节点路径/轮次/attempt身份、已完成贡献、选路/汇合、重试及累计资源预算。
5. durable图必须可按确切handlerType/version/config和GraphReference解析。匿名闭包
   继续支持内存执行；持久模式在工厂/副作用前拒绝不能恢复的图与不可编码参数。
6. 副作用先记录intent/稳定幂等键与预算预留，再调用SDK，完成后提交效果/实际用量。
   已提交完成不重做；未知在途读操作按原重试合同裁定；写操作必须幂等/查账，否则
   标记UNKNOWN_EFFECT并等待或失败。未来Agent持久模式不能复用当前每运行闭包捕获
   会话，须让显式会话数据进入同一owner事务；不另建Agent调度或预算状态机。
7. 外部事件校验身份后，在同事务消费等待、审批、去重键并更新状态/outbox，提交后
   才回复ACCEPTED。outbox可重发，接收方按eventId去重，不承诺任意外部效果exactly-once。
8. close默认取消并提交终态；suspend先提交可恢复检查点再停止本机执行，resume使用
   原runId并提升epoch，旧owner后续提交全部拒绝。恢复绝对deadline不重置预算；时钟
   回拨采取保守上限，必须通过受控时钟测试，不依赖模型决定是否超时。
9. schema迁移、事件/快照上限和历史回收先明确定义，再运行每个提交/效果边界前后
   子进程强杀矩阵、存储不可用/超时/冲突、版本漂移、重复审批与效果未知测试。

## 剩余验收

提交接线明确区分两类修订：原协调器revision是逻辑转换序号，RunStore.revision是每次
存储事务恰加1的CAS修订。一个owner消息可产生多个逻辑转换；存储提交不能重置已有
逻辑计数，也不能用二者混用绕过CAS。逻辑修订随checkpoint和RunEvent元数据一并保存，
outbox的存储修订属于同一事务。

持久模式区分owner的候选状态与对用户可见的已提交只读视图。结果future、等待
ACCEPTED、observer事件、查询快照和新任务调度都必须经过提交确认；不能只延后future，
却提前暴露未落盘的节点/等待/结果。只读发布缓冲不拥有业务调度状态，唯一owner保持。
取消、deadline与close在存储挂起时仍须有界接收，存储结果未知或失败不得虚报成功。
这些栅栏已由公开API阻塞真实JDBC提交和前后抛错/超时测试验证；后续仍须覆盖每个
运行时/效果边界的真实进程强杀，Agent会话/预算/审批及完整效果合同。

T09-01选型已有探针和本ADR，阶段依赖尚未退出，状态继续为进行中。T09-02的真实
RunStore存储层已通过完整回归，后续仍需同一owner接线和完整用户流程。最初H2两处
强杀探针及现有10个存储强杀场景，均不替代每个Merak运行时持久/效果边界的完整矩阵。

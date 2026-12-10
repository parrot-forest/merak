# RunStore事务存储合同

`merak.store`提供同步RunStore SPI和基于JDK JDBC/DataSource的`JdbcRunStore`。当前实现用
公开H2 2.4.240验证，驱动仅作为主库测试依赖，普通应用引入Merak不会自动得到数据库驱动。
宿主提供连接池/驱动和DataSource；存储关闭不关闭借入的连接池。

原MerakEngine已增加显式submitDurable/suspend/resume，在原owner中连接自动提交栅栏、
完整运行树和已提交只读视图。创建JdbcRunStore或配置存储不会改变普通submit的内存语义。
公开接入、事务确认、暂停接管及故障合同见[持久运行入口](DURABLE-RUNTIME.md)。
Agent预算/审批与效果intent、实际运行时强杀矩阵仍待完成，不能以存储层强杀冒领完整恢复。
原协调器、FanOut/Loop、资源、等待/事件与期限组件的显式快照合同见
[运行时快照](CHECKPOINTS.md)，公开API专项已覆盖同JVM换引擎与两引擎接管。

## 记录与编码

`StoredRun`固定runId、revision、ownerEpoch、完整GraphReference、宿主checkpoint codec
引用、创建时间和可选绝对deadline。可变部分是原RunState、suspended标记和显式checkpoint
数据。常规提交不解释节点、分支、子运行、等待、预算或外部效果，这些仍由唯一owner负责。
显式终态对账另按StateReconciliation的局部修改合同校验，不能改变这些执行状态。

快照与事件数据只接受深冻结、非null的有界JSON值，不接受任意Java对象、默认槽、lambda、
线程、ActorRef或SDK客户端。需要保存Values默认槽时，由运行时显式转换为命名数据文档。
编码是封闭的JSON类型标签，保留Byte/Short/Integer/Long/BigInteger/BigDecimal/Float/Double、
精度/scale、负零及对象键顺序；不使用Java对象反序列化、类名查找或Jackson默认多态。
宿主codec引用描述checkpoint内容版本，存储的结构格式仍为版本1，SQL schema现为版本2。
schema1不再自动升级；初始化在执行任何schema或数据写入前拒绝，原快照和去重记录保留。

`StoreLimits`限制编码后的快照、单事件、整个事务字节数、批次条数、每运行保留的outbox
数量、去重ID数量、分页大小和SQL查询超时。默认值分别为1MiB、64KiB、8MiB、128、65536、
65536、128和5秒；同时沿用JSON深度/条目/字符串限制。超限明确失败，不截断或静默淘汰。

运行头和生命周期行在首次提交的同一事务创建；读取缺失的生命周期行按CORRUPT_DATA拒绝，不补写或重新推断保留时钟。

每个payload有SHA-256完整性校验，读取BLOB时最多读到上限加1字节，避免先整体分配
损坏的超大记录。损坏、未知标签、schema不符或不兼容记录直接失败，不降级重跑任务。
摘要是损坏检测，不是对数据库管理者的认证或加密。

## 事务与身份

| 操作 | 原子条件与结果 |
|---|---|
| initialize | 创建/检查schema版本、列类型/长度/非空、主键与必要唯一索引；成功返回后才可使用 |
| create | 新记录revision=0、ownerEpoch=1；相同runId已存在返回false，不覆盖 |
| commit(initial) | StoreCommit.initial使用expectedRevision=-1，原子创建revision=0/epoch=1的状态、outbox和输入去重；已有run返回CONFLICT |
| load | 按确切runId读取不可变记录，缺失返回Optional.empty |
| claim | 对expectedRevision/expectedOwnerEpoch加锁CAS；成功后revision和epoch各加1，内容/deadline保持不变 |
| commit | expectedRevision到next.revision恰加1，epoch匹配，图/codec/创建时间/deadline不可改变 |
| reconcile | 可选终态单键状态CAS；执行结果和控制状态不变，仅同事务追加对应审计/outbox |
| hasReceived | 查询本run是否已经消费指定外部eventId |
| pendingEvents | 按runId、afterSequence和limit做有界keyset分页，只返回未确认outbox |
| acknowledge | owner epoch匹配才能将指定outbox标为已确认；重复确认返回false |
| pruneAcknowledged | 当前owner按sequence边界有界删除已确认outbox，释放保留容量 |
| scanRuns | 按runId字符串字典序及排他游标扫描；条数和原快照总字节均有界 |
| prepareArchive | 锁定确切终态revision/epoch，无未确认outbox时返回可校验的快照ZIP |
| retire | 调用者已可靠保存归档后，检查保留期限、冻结运行，分批清理至永久墓碑 |
| isRetired | RETIRING和PURGED均为true，已冻结的运行不能再业务提交或重建 |

`StoreCommit`一次提交新快照、待发布outbox和本次消费的外部事件ID，包含首次创建事务。快照、ID消费和outbox
在同一数据库事务提交；任意步骤失败全部回滚。已终态记录不能再普通commit或接管，outbox仍
可由最后owner确认/清理。存储不会重置绝对deadline，也不会因接管而重置运行预算。

终态业务记账使用显式`reconcile(StateReconciliation)`，JdbcRunStore对确切owner:1格式
在同一事务锁内校验单个已有键、CAS修订、原执行结果/控制数据不变及一条审计增量。
自定义RunStore默认不声明该能力，引擎在写入前拒绝。详见[终态对账](TERMINAL-TASK-STATE.md)。

输入事件和输出事件的ID分方向去重。同一UUID可在不同方向使用，但同方向不能重用；
已确认outbox被清理后仍保留ID依据。去重记录有独立容量，满额时拒绝新提交，重复事件
仍返回DUPLICATE_EVENT。只有全run进入不可逆的归档清理，才删除去重记录；不能通过删
去重记录继续运行来绕过幂等合同。归档、备份、保留期限、artifact与图版本维护规则见
[迁移与历史回收](RUN-RETENTION.md)。自定义RunStore默认不支持这些可选方法。

每批outbox使用递增的原运行协议sequence，允许间隔，禁止重复或倒退；清理不重置最后
sequence。分页的afterSequence是排他的，同时受maxPageSize和maxTransactionBytes总字节
限制，因此可能在条数上限前返回一页；调用方以最后一条sequence续读。未确认事件可
被重复读取，消费者须按eventId去重。
ACK不会与任意外部接收方组成分布式事务，不承诺世界效果exactly-once。

事务结果APPLIED表示这次提交已确认完成；CONFLICT表示修订/owner不匹配、run缺失或已
终态；DUPLICATE_EVENT表示输入/输出ID已登记，整批不消费任何新状态。

## 失败与线程

存储SPI是同步I/O，调用方必须使用独立、有界的存储执行面，不能在Actor控制线程或
observer回调上直接调用。SQL语句设置queryTimeout；DataSource连接获取/登录超时由宿主
连接池配置。close封闭新操作，已进入的操作允许完成，不强制关闭借入资源或中断提交。

`RunStoreException`只公开错误码和标准SQLState，不附带可能包含连接地址、凭证、载荷的
驱动消息、cause或suppressed异常。driver错误不自动重试业务写入。尤其在commit或连接
关闭时断开，数据可能已经提交；调用方必须重新load并按revision、epoch、eventId确认，
不能把收到异常解释成“肯定没写入”，也不能据此无条件再次发起外部副作用。

初始化使用幂等DDL，表未准备完整时不发布schema版本。必要outbox索引作为同一条建表
语句中的唯一约束创建，避开H2并发独立CREATE INDEX IF NOT EXISTS的内部错误。当前
新空库同时创建生命周期目录，校验完整结构后直接发布版本2。schema1或未知版本在
任何DDL/DML前拒绝；版本2缺表或列/约束错误也明确失败，不自动修复已声明完成的schema。
已经初始化的实例在每次事务开始时核对版本2。备份保留在独立位置，不混写或原地降级。

H2 2.3.232在本项目真实嵌套强杀恢复中复现关闭压缩断言及已提交修订回退，原始数据库和trace已单独本地归档，反例编号为`h2-232-restart-corruption`；当前实际资格见[强杀合同](DURABLE-CRASH-TESTS.md)。initialize在执行schema语句前
返回UNSUPPORTED_DATABASE_VERSION拒绝该版本。主库测试和实际JAR消费者改用公开
2.4.240，不关闭压缩或改变连接生命周期；其它驱动版本仍须通过合同才能声明支持。

## 验证范围

存储专项覆盖数值类型/容器、深冻结、字节和批量限制、两实例32路提交/接管、旧owner、
去重/容量/清理、schema不兼容/损坏、连接/提交/回滚/关闭失败和并发初始化。
`JdbcRunStoreCrashTest`在create、claim、commit、ack、prune提交前后各强杀真实子JVM，
重新打开文件，校验状态、epoch、deadline、outbox和去重；这10个场景只覆盖存储事务层。
真实JAR消费者验证存储API、精确数值类型、暂停标记和旧owner拒绝。

新增[真实运行时强杀](DURABLE-CRASH-TESTS.md)覆盖原引擎28种边界及5次嵌套重复，
含首次提交、派发/完成/等待/事件、终态/暂停/接管/取消/期限与动态树、未知写不重放。
`JdbcRunRetentionCrashTest`另覆盖旧schema拒绝前后、归档准备提交前后以及退休首批/末批
提交前后的8个真实子JVM强杀。定向回归和实际JAR流程见[迁移与历史回收](RUN-RETENTION.md)。
完整Agent和异步/重试/内部聚合剩余强杀、P9门槛仍按TASKS推进，全部原范围保留。

# 存储迁移与历史回收

本合同适用于公开H2 2.4.240及`JdbcRunStore`。SQL schema当前为2，快照编码仍为1，
`merak.owner:1`等业务codec版本独立演进。数据错误明确失败，不自动换成新运行或再次调用SDK。

## 升级、备份与恢复

1. 停止所有提交、恢复、终态对账及outbox写入方，关闭引擎、连接池和数据库连接。确认没有
   其它进程继续使用该文件库。旧二进制不能和新schema混写。
2. 将关闭后的数据库`.mv.db`复制到独立备份位置，记录SHA-256、H2驱动版本和旧应用制品。
   不能直接复制仍在写入的文件。内存库无法作为重启备份；使用其它数据库的宿主须自行验证
   驱动合同，不能套用H2文件操作。
3. 在副本先执行`initialize()`。schema1的原表必须完整；迁移只创建`merak_lifecycle`并
   核对列、非空、长度、主键及保留索引，最后把marker从1改到2。原快照、payload摘要、
   epoch、revision、outbox及双向去重均保持原样。H2 DDL自动提交；在DDL之后、marker之前
   崩溃可重复初始化。schema2缺表、错误列/索引或未来版本直接失败，不能删marker掩盖错误。
4. 在副本读取旧暂停和终态样本，核对原快照摘要、事件顺序及去重；使用支持旧codec与完整
   GraphReference的原恢复流程验证。然后按同样过程升级正式库。失败期间保持写入停机。
5. 回退时关闭全部连接，把保留的schema1备份恢复到另一个数据库位置，用匹配的旧制品启动。
   禁止仅把schema2的marker改回1，禁止覆盖正在使用的数据库；迁移之后产生的新写入需要
   宿主单独对账，不能因回退而认为外部效果不存在。

`JdbcRunRetentionTest`在关闭的真实文件库执行schema1备份、副本恢复和再次升级，检查
原BLOB、状态、事件和输入去重。强杀测试另外核对迁移marker前后真实落盘状态。
fixture是与旧schema1相同的SQL布局和编码1数据；这些测试不宣称旧制品能读取schema2。

## 归档前提与保留时钟

`scanRuns(Optional<UUID> afterExclusive, int limit)`按UUID标准字符串的SQL字典序扫描，
不用Java UUID的有符号比较；以最后一条runId续扫，空页结束。页同时受`maxPageSize`和
`maxTransactionBytes`限制；有并发新增时不是全库一致快照，维护扫描必须暂停所有写入方。

`prepareArchive(runId, revision, epoch)`只接受确切终态且没有未确认outbox的运行。
活动、等待、暂停、版本冲突或缺失均返回empty；损坏和不兼容抛明确错误。接管不会重置
deadline；保留时钟独立于业务deadline和createdAt。普通提交、接管、成功ACK和实际outbox
清理会推进生命周期`touched`，只向前取`max(旧时钟, 当前Clock)`，墙钟回退不能缩短保留期。
schema1旧记录没有完成时钟，第一次写入/归档观察从当前时间开始保守计时。

保留期限由宿主按业务和审计政策配置，例如以`Instant.now().minus(retention)`作清理截止。
传入的`touchedBefore`为包含边界；不晚于截止时间才可首次冻结。未知外部效果、迟到费用、
待对账SDK或未关闭的结算通道应延长保留期，不能单凭运行已CANCELLED就清理。
归档和退休不会证明世界效果已经结束，也不会把未知预算归零。

## 归档格式与可靠保存

`RunArchive.encoded()`是固定两个STORED条目的ZIP：类型化`manifest.json`和原始字节
`run.json`。manifest绑定runId、revision、epoch、最后事件序号、保留时钟及原payload摘要。
`RunArchiveReceipt`还绑定完整ZIP的SHA-256；读取必须提供预先可信保存的摘要和字节上限。
解析器检查类型、终态、字节边界、CRC、摘要、固定条目和规范完整ZIP，不提取任何路径。
未知字段、压缩条目、路径穿越、额外条目、尾部垃圾和截断均拒绝，不反序列化任意Java类。

归档是终态checkpoint及其有界事件历史，**不包含完整outbox表或去重表**。宿主应先把所需
事件可靠交付到自己的审计存储，再ACK；ACK不是分布式事务，消费者仍按eventId去重。
宿主将ZIP及摘要写入自己的可靠存储，按该系统的持久性合同完成刷新/复制，再读回
`RunArchive.read`核验。收到receipt本身不证明已经保存，Merak不能验证外部归档的可靠性。

调用示例中的`persistAndVerify`由宿主实现，不能替换成仅在内存保留byte[]：

```java
StoredRun current = store.load(runId).orElseThrow();
RunArchive archive = store.prepareArchive(runId, current.revision(), current.ownerEpoch()).orElseThrow();
persistAndVerify(archive.encoded(), archive.receipt().archiveSha256());
RunRetirement step;
do {
    step = store.retire(archive.receipt(), retentionCutoff, 128);
} while (step.status() == RunRetirement.Status.IN_PROGRESS);
// 只有PURGED表示全run清理完成；CONFLICT/NOT_ELIGIBLE等必须另行处理。
```

`prepareArchive`之后仍可能有终态对账。首次退休在同一事务重新校验完整receipt及保留时钟，
旧归档不能冻结新快照。冲突后应重新读取、保存新归档，而非绕过校验。实际JAR消费者验证
原引擎终态对账使旧receipt失效，再将新终态保存为文件后清理，未重复执行原任务。

## 分批退休与永久身份

### 运行时生成的图正文

动态图使用同一个`StoredRun`和`RunArchive`，不另建图文件表。终态checkpoint包含原始
根`GraphReference`、冻结的document/patch、binding manifest、接纳回执、scope初始/有效
hash、节点实例代际及退役历史、效果档案和累计资源账本；Agent会话的模型/工具操作及
预算也在原checkpoint中。它们随`run.json`整体保存，退休删除该payload时一起回收。
归档不重编译计划、不创建任务、不查询模型/工具，也不退还累计预算。

归档读取是只读审计，不是`resume`入口。已经PURGED的运行即使保留完整归档，也不能
用旧initial commit、事件或工厂重新创建相同runId。旧handle可继续返回已经接受事件的
`DUPLICATE`回执；该回执仅来自历史事实，不会重新写入已退休数据库。

`GraphEvolutionRetentionTest`从真实普通任务和Agent执行产生终态，核对完整快照往返、
冻结计划、manifest、scope/代际、回执及预算，并覆盖准备/首次RETIRING/最后PURGED的
事务前后真实强杀。真实JAR消费者另从四模式暂停及两次接管走到归档退休。具体候选和
通过范围见[实施记录](RUNTIME-GRAPH-EVOLUTION-IMPLEMENTATION.md)；这些测试不替代复杂
hold/租约owner和在途未知外部效果的回收条件。

### 事务与墓碑

首次`retire`锁定原运行，核对终态、receipt、截止时间及全部事件已ACK，原子变成RETIRING。
本批最多删除`maxEntries`条outbox/去重子行，固定的头记录和目录更新不计入该数；清空后
删除运行头、目录改为PURGED。未完成返回IN_PROGRESS；崩溃后用同一receipt继续。
每批事件检查类型、摘要及修订/序号上界，去重记录检查UUID、方向和修订；损坏时本批
冻结和删除全部回滚。事件读取还受事务字节预算限制，可能比条数上限更早停页。
已经冻结后不再重新计算截止时间，避免清理因时间/策略变化卡在一半。

RETIRING和PURGED都拒绝业务commit、reconcile、claim、ACK和普通prune。
清理期间load仍可读到原终态，header删除后load返回empty、resume明确MISSING_RUN；它不会
恢复为新运行。原有handle中的历史结果不变。相同receipt重复退休返回PURGED，错误receipt
返回CONFLICT；未存在的run返回MISSING，条件不满足返回NOT_ELIGIBLE。

目录留下最小永久墓碑，防止去重依据删除后旧runId再被create。初始插入在等待删除事务
之后也再次核墓碑，两个store并发清理/重建不得复活运行。墓碑不会自动GC，仍占目录与索引
空间；需要连墓碑一起删除时，应退役整个数据库/运行ID命名空间并保留外部隔离依据。
Merak不提供绕过墓碑的同ID重跑接口，也不承诺清理SQL立即压缩H2文件大小。

## Artifact所有权与清理

核心库没有artifact文件库，也不持有宿主对象存储客户端；`AgentMessage.Source.ARTIFACT`
只是数据来源标记。模型文本和工具返回的路径不是删除权限，归档或退休不会读取/删除它们。
大结果的引用应由宿主登记`namespace/id/version/digest/size`及拥有者runId；真实凭证和
任意文件路径留在宿主artifact服务，checkpoint只存经过schema验证的引用数据。

宿主artifact服务按自己的引用账本执行：冻结写入后，核对所有活动/等待/暂停/未归档终态、
共享run、其它业务拥有者及法律保留；任一引用未释放就保留。归档需要长期审计的artifact
应先将字节及摘要复制到归档拥有者并读回校验，再释放原run引用；归档包含一个引用不等于
已归档artifact正文。只有所有拥有者已释放、保留期限满足、无在途上传/迟到效果且操作
幂等时，宿主才可删除其确切对象。失败记录并重试，未知情况保留，不遍历模型提供的目录。
这是一条宿主生命周期合同，不能把Merak的PURGED回执当成任意对象或文件可删的证明。

## 旧图版本的维护回收

`GraphRegistry.copyRetaining(required)`从同一不可变发布状态创建独立可写注册表，保留
完整确切引用和全部alias目标，未知或摘要/handler不符的引用失败。原注册表、运行中已固定
的图和旧snapshot保持不变，容量限制沿用；它不会在原表里删除正在使用的图。

宿主维护顺序为：停止所有发布/alias切换/新提交/恢复/终态写入；暂停或等完现存运行，
关闭旧引擎；完成所需归档退休；扫描全部仍有header的run（包括暂停、未归档终态和正在
清理的记录），把其GraphReference与其它业务固定引用加入required；调用copyRetaining并
用新表重建引擎。所有alias目标自动保留，需回收某alias旧目标时先显式切到其它保留版本。
移除版本的原定义和handler制品按归档保留政策单独保存，不能因审计只读而假定无需版本。

在所有旧引擎、Selection、snapshot和宿主强引用都释放后，已移除图才可由GC回收。
只构建副本不释放原表不会回收内存；不能在并发提交时扫描一次就宣称引用已清空。
图版本ID应全局不可复用，保留外部发布清单；新表不携带已删除版本的身份墓碑。
当前没有跨进程自动pin/GC协议，因此维护窗口是该操作的前提。实际JAR流程在全部引擎关闭、
run完成归档清理后替换为空表，并验证resume失败且原工厂调用次数不增加。

# 终态业务状态对账

`engine.terminalTaskState(runId, ownerEpoch)`返回显式的`TaskStateAccess`，用于已持久终态
运行的业务记账。它复用原引擎的有界存储、完成及回调执行面；不创建RunController、图工厂、
节点、重试或额外调度器。宿主可以在新引擎中使用它，无须重新发布已经结束的图。

普通attempt的`context.state()`仍在任务停止后封闭，普通`RunStore.commit`和`claim`仍
拒绝终态。显式入口处理的是诸如取消后供应商才报告的实际用量；不会把CANCELLED、
FAILED或TIMED_OUT改成成功，也不会重新执行模型或工具。

## 使用与可见性

```java
TaskStateAccess usage = engine.terminalTaskState(runId, ownerEpoch);
CompletionStage<TaskStateAccess.Update> receipt =
        usage.compareAndSet("usage.v1", 1, Values.of("spent", 5L));
```

以上CAS示例经过[真实JAR消费者](../examples/consumer/src/test/java/example/DurableRuntimeConsumerTest.java)
实际编译执行。业务方还须按操作身份、请求摘要及供应商回报计算完整候选数据；普通
JSON CAS不自行证明远端账单、幂等或工具效果。凭证不进入状态文档。

`read(key)`返回最后已提交的数据；`compareAndSet`核对当前状态键修订，并将它恰加1。
修订冲突返回applied=false及最新确认状态，不自动重试。键必须已经存在，禁止在运行
结束后创建新的状态键；read不存在的键返回revision0，写入expectedRevision0直接拒绝。
该入口的`isTerminalReconciliation()`为true，不能用对账回执授权新的SDK请求。

已交付JobHandle继续表示原来的终态确认帧，既有结果、节点、状态查询与事件快照不因
后续对账改变。最新业务状态通过显式对账入口读取；新增审计事件从持久outbox读取。
旧观察订阅已经结束，不重新开放它们，也不补发新的运行终态。

## 原子修改边界

`RunStore`新增可选`supportsTerminalStateReconciliation()`及`reconcile(StateReconciliation)`。
旧自定义实现默认不支持，源/二进制兼容；需要同时声明能力并实现原子校验/提交，不能
仅把reconcile转发给拒绝终态的普通commit。JdbcRunStore已实现该合同。

只支持确切`merak.owner:1`格式的终态owner数据。存储层在事务锁内核对以下边界：

- 原run的revision与ownerEpoch均匹配，成功时存储revision加1、epoch保持。
- 原RunState、suspended、图/codec/创建时间/deadline与原终态结果全部不变。
- owner的协调器、运行树、节点/尝试、等待、时钟、控制请求和其它字段不变。
- 只修改一个已存在的taskStates键；其它键不变，选中键修订恰加1。
- journal只追加一个`merak.state/STATE_RECONCILED`事件；历史满时仅按原规则淘汰最早
  一条，不能改写旧审计。逻辑协调修订保持，事件sequence加1。
- 同事务追加一条对应outbox，不消费新的输入事件ID；元数据只有键名与状态修订，
  不复制业务状态正文。事件ID沿用runId与sequence的稳定生成方式。

该专用校验没有放开任意终态checkpoint改写。仍使用原SQL schema/存储格式1，没有
新增数据库驱动依赖；图/业务状态的语义校验依然由相应业务组件负责，存储不执行宿主
转换函数或SDK。校验、容量或SQL失败回滚整批，终态仍不能claim/resume。

## 容量、故障与关闭

状态名字/JSON/条数/字节沿用原TaskStates和`maxEventBytes`限额。对账请求总在途数
受引擎`eventHistoryCapacity`约束，同时使用原存储队列及完成/回调容量；不存在无界
兜底执行器。快照、事务、outbox保留及去重ID还受StoreLimits限制，满额失败而不删依据。
若新宿主降低容量，不能容纳已存状态或历史时明确拒绝，不静默截断。

回执只在事务确认后成功。未确认候选不进入旧handle、outbox读取结果或已发布事件
计数。若存储实际已提交但调用抛错，仍返回UNKNOWN_COMMIT，宿主须重新read/load确认；
不假装肯定失败，也不自动重复记账或外部动作。

| 情况 | 结果 |
|---|---|
| run缺失 | MISSING_RUN |
| run仍活动或suspended | NON_TERMINAL_RUN |
| ownerEpoch过时 | CONFLICT；不会自动使用新epoch |
| 状态键修订冲突 | applied=false及当前确认状态 |
| RunStore未声明实现该能力 | 写入前PREFLIGHT |
| 读取失败、读取阶段超时/关闭 | UNAVAILABLE；迟到读取不能开始写入 |
| 写入开始后异常、超时或关闭 | UNKNOWN_COMMIT；任何异常类型都不证明回滚 |

请求在读取与写入之间有独立阶段栅栏，关闭/超时先封闭请求。已经进入提交的操作可能
随后完成；引擎关闭仍等待自有存储执行面，忽略中断的宿主I/O可能使close预算耗尽。
不会关闭借入的RunStore或DataSource，不把操作异常附带的载荷/cause交给用户。

## Agent 接线状态

包内AgentSessionAccess遇到终态对账通道时，先用原AgentBudget封闭会话候选，再执行
计量转换：未发起预留释放，已发起费用保留至真实回报，新模型预留/工具start拒绝。
晚到实际用量、响应及超报标记一起CAS保存；重复同一报告不再次收费，完整BigInteger
超报仍保留。原运行终态不变，重开引擎后可以读取该记账结果。

公开AgentJobs的模型/工具SDK回调现已自动接入settlement，唯一AgentController已切换
原owner显式会话并绑定实际attempt/intent。后续仍须固定耐久版本图和审批消费，处理中途
任务已结束但run尚未终态时的计量路由，以及重启后供应商幂等/查询对账。不得用本批
会话组件测试宣称完整Agent跨进程恢复已经完成。

现在任务还可预先取得`context.state().settlement()`：原attempt结束后继续通过原owner
串行记账，确认终态并结束owner后自动转交本入口，SDK适配器无需用旧attempt重开任务。
暂停或持久失败不自动升级epoch，关闭的存储执行面不重启。详见
[跨attempt受限结算](TASK-STATE.md#跨-attempt-的受限结算通道)。这是通道与SDK流水线
适配接线，公开AgentController的全部预算/批次/自动回调仍须统一迁移。

## 验证

专项覆盖四类终态、旧handle不变、宿主无图重开、两引擎16路单胜者、旧epoch拒绝、
不可新增键、能力预检、坏数据/字节拒绝、读写前后异常/超时、关闭与迟到I/O，以及15类
执行状态/结果/历史审计篡改。Agent会话还验证取消后迟到普通及超报费用、封闭和重复结算。

`TerminalStateCrashTest`启动真实引擎子JVM，在reconcile的JDBC commit前/后阻塞，父进程
确认边界后destroyForcibly，再打开相同文件库；核对键修订、费用、outbox同进退，原终态
结果/epoch保持。它新增2个实际运行时强杀实例，未替代Agent真实SDK效果边界矩阵。
原始失败及修复批次、双JDK完整回归由TASKS/current.json绑定，全部既有范围保留。

`terminal-state-lifecycle-fixed`147项专项通过。`terminal-state-full`在JDK17/21各通过
1261项库测试、43项默认真实JAR消费者和43项真实host-versions消费者，零失败/错误/
跳过；494候选文件与全部归档摘要一致。JDK21行7939/8309、分支6040/7627。报告摘要：
`e24305e31dbdbbbe030d36f6421e5ec3eded884775c16c7257ac539819268ea0`。

保留的失败包括初始关闭夹具错误（91项有1错误）、候选未提交却计入发布指标的真实
反例（15项有1失败，计数11变12），以及生命周期命令误含不存在测试类（实际147项
通过仍判失败）。分别以新批次修正/复验，原始报告不覆盖或改摘要。

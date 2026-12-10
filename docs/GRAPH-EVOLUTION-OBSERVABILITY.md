# 运行时结构与操作查询

查询通过原 `JobHandle` 提供。持久句柄读取已确认帧，生成拓扑、操作及预算的
持久提交和恢复已经接线；完整组合与最终资格仍按任务清单分别验收。

## 初始计划与有效结构

`handle.plan()` 始终表示初次编译的计划。PATCH 成功后，它仍保留原节点及原定义，
不能用它判断当前有哪些可派发节点。

`handle.effectivePlan(scope)` 返回指定 scope 的当前有效计划；
`handle.topologySnapshot(scope, afterRevision)` 只在该 scope 的拓扑修订大于
`afterRevision` 时返回快照。首次查询使用 `-1`，修订从 `0` 开始。scope 必须是
完整运行时路径，以 `/` 开头和结尾，根 scope 是 `/`。未知 scope 返回 empty。
当前有效计划包含活动节点，历史退役实例通过拓扑快照的 retired 字段查询。
scope 生命周期沿用原拓扑索引，本次运行保留的已结束 scope 仍可查询其计划和身份。
持久接管保存已物化 scope 的身份，不要求额外声明未使用的演进能力；历史档案
未保存的 UUID 无法倒推，不会伪称恢复了原值。

```java
var initial = handle.plan();
var current = handle.effectivePlan("/");
var topology = handle.topologySnapshot("/", -1);
```

这些接口用于可信宿主查询。对外提供 HTTP 接口时，宿主仍须执行自己的访问授权，
不能把全运行时快照直接暴露给不可信模型。

## 有界操作分页

```java
var cursor = GraphEvolutionCursor.beginning(handle.id());
var page = handle.graphEvolutions(cursor, 32, 64 * 1024);
for (var operation : page.operations()) {
    var phase = operation.phase();
    var source = operation.sourceAttempt();
    var resultReference = operation.resultReference();
}
cursor = page.nextCursor();
```

每页最多 1 至 256 条，字节上限为 256 至 1048576；UTF-8 JSON 总字节包含页包装、
游标和全部记录。下一条记录本身放不下时明确拒绝，调用方可增大页预算；接口不返回
无法推进的空页。超过上限、跨运行或超前游标会被拒绝。

记录按最新更新序号排序，每个逻辑操作只保留一条最新状态。同一操作更新后取得
新序号，调用方经过旧状态后，仍能在后续页读取新状态。分页不是历史事件快照；
并发更新可以替换尚未读取的旧状态。`lastSequence` 是查询当时的更新上界，
`hasMore` 表示当次视图仍有记录；已消费完也可用 `nextCursor` 继续轮询更新。
序号独立于拓扑修订、owner 协议修订和 RunEvent 序号。

记录包含固定模式、阶段、源 attempt（含 owner epoch 和 generation）、三种内容
摘要、是否已接纳、拓扑修订及固定失败原因。它不包含 GraphDocument、模型正文、
参数、结果载荷、异常或异常消息。结果引用只提供确切 run/scope/operation/hash，
宿主可关联原执行结果；它不授予读取结果正文的权限。

## 事件、幂等与指标

结构操作的 PROPOSED、VALIDATED、APPLIED、REJECTED、COMPLETED、FAILED、CANCELLED
阶段沿用原 `merak.graph/EVOLUTION` TaskEvent 和有界 EventJournal。最终阶段在
运行终态事件之前发布。源 attempt 已在 RunEvent 外层，元数据不重复长 scope 路径，
也不复制正文或执行结果。APPLIED 只证明结构接纳，子图执行失败另记 FAILED。

操作索引受原运行 attempt 上限约束，保留逻辑操作的最新状态；事件环淘汰旧事件
后仍可分页查询操作。已确认的重复逻辑请求不重复发阶段事件，也不重复计指标。
取消后迟到完成不能将操作的 CANCELLED 改成 COMPLETED。

`engine.graphEvolutionMetrics()` 只按固定 mode/phase/reason 枚举计数，不使用
runId、scope、任务名、operationId 或 hash 作标签。沿用原 Metrics 发布面，
查询相互独立，不把不同瞬间的多个快照宣称为事务一致的联合视图。

## 验证与边界

组件验证覆盖整页精确字节边界、容量、跨运行/超前游标、更新后分页及不可变快照；
实际运行验证覆盖四模式、初始计划保留、子 scope 当前计划、幂等、取消、失败原因、
敏感正文/异常脱敏以及事件淘汰。真实 JAR 消费者从重建制品加载这些 API，分别
执行四模式。最新原始结果由 `docs/progress/current.json` 的证据批次关联。

持久路径把图正文、manifest、修订、代际、操作索引、预算和 outbox 纳入原事务，
仅在确认后发布查询字段。公开JDBC链已验证replace/remove/add/replace四修订，
每次提交前的旧视图与提交后的多次接管，以及第三次提交前/后异常的恢复。
静态图和原定义身份按当前正式格式继续纳入回归；旧checkpoint仅作为副作用前拒绝、
原数据不变的负例保留，不作兼容恢复入口。局部链路不代表所有组合退出。

当前已把拓扑、累计计量与操作索引的不可变副本纳入 CommittedRunView。捕获帧后
原索引/预算继续变化，不会改变该帧；未确认帧不对句柄公开。真实 JDBC 阻塞提交
验证节点状态与拓扑状态一起确认，纯组件验证候选的阶段和指标仅在发布时生效、
恢复历史不重计。纯静态根图和已结束FanOut/Loop子scope的修订0身份也进入保存，
双引擎公开测试比较原UUID、声明序、节点代际及原等待，不重新执行已提交任务。

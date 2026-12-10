# 策略任务与节点的唯一执行合同

本轮为破坏性重构。当前v13完整功能、实际API与双JDK消费者已通过；最终中文文档和交付封套另行收口，任务状态以TASKS为准。

## 任务与上下文

同步任务、策略流水线、Start/End和节点输入输出钩子均接收同一个`merak.api.MerakTaskContext`。
上下文由运行时为本次节点尝试创建，不建立API包装视图，也不在任务之间复制结果。
类型不可继承，外部不能构造只有节点和JobContext、缺失取消/输入/身份的半初始化实例。

```java
public final class DraftTask extends MerakStrategyTask {
    @Override
    public boolean preExecute(MerakTaskContext context) {
        return context.parameters().get("enabled").isPresent();
    }

    @Override
    public void execute(MerakTaskContext context) {
        context.setOutput("draft", "新的工作稿");
    }

    @Override
    public void postExecute(MerakTaskContext context) {
        context.setResult("reviewed", true);
    }
}
```

任务只覆写`preExecute / execute / postExecute`。pre成功返回后，body无论成功、跳过还是抛错，
post均调用一次；pre抛错不调用post。body和post同时失败时保留body为主异常，post作为suppressed。
输入验证/接收失败时不进入pre；输出通知只在body和post成功后运行。
失败节点不发布局部输出。实例占用从验证前开始，至输出/失败收尾释放，跨异步等待保持。

异步策略继承`AsyncStrategyTask`，异步body覆写`executeAsync(AsyncTaskContext)`。
pre/post仍使用同步上下文，body使用不可变输入快照，结果通过`TaskOutcome`合入原节点。
异步等待释放业务worker，续跑复用同一实例占用和生命周期。
任务、节点工厂不得并发复用可变实例；声明式工厂还要求每运行返回新任务实例。

## 分支与就绪

`StrategyNodeDeclaration`第三个字段直接使用`NodeControls`。
分支选择使用`MerakTaskContext.selectBranches`或`TaskOutcome.routed`，Join由共享owner裁定。
节点输入钩子可以做业务验证，外部事件使用正式等待节点。
节点输入容器负责数据收集和重置，不承担第二套就绪调度。

自定义节点需要每运行工厂。输入、输出、Start/End及同步整段流水线覆写保留。
同步整段覆写使用共用生命周期，内部包含异步任务时编译拒绝，不能通过同步等待占住worker。
示例见`examples/consumer/src/main/java/example/StrategyControlsExample.java`。

## 删除与替代

| 已删除的结构 | 正式位置或合同 |
| --- | --- |
| core.task.TaskContext、asMerakContext、API视图/复制包装、TaskGraphCompiler.Bridge | 唯一MerakTaskContext |
| core.task.strategy三个策略基类及多组同义pre/body/post | api.MerakStrategyTask、MerakStrategyStartTask、MerakStrategyEndTask的正式生命周期签名 |
| Task.executeWithLifecycle和独立策略收尾接口 | 内部TaskLifecycle，Attempt续接和同步节点共用 |
| StrategyControlDeclaration及FILTER/LEGACY控制模式 | NodeControls、selectBranches、TaskOutcome.routed |
| ReadyDetector、SimpleReadyDetector、onReady | owner的Join与正式任务/节点验证 |
| onToOutNode | 受声明端口约束的分支选择 |
| monitor开关和未实现的监控回调 | 正式隔离事件观察API |
| StrategyPlan重复控制字段和多版本GraphPlan写入 | NodePlan.controls与唯一计划导出格式17 |

发布图的定义摘要包含正式控制与格式。宿主需要重新准备并发布引用，不能把旧引用或存储自动重写成新身份。
原数据和历史成功/失败证据单独保留；没有兼容转发、旧模式开关或历史格式读取器。

## 原行为用例的迁移

| 原用例范围 | 本轮继续验证的行为 |
| --- | --- |
| StrategyControlAdaptationTest的5组有效选择 | 两入口、同步/异步、左右/空/全选择、可变原节点边不改变冻结图、未选路径零尝试 |
| 同类5组非法过滤 | null选择、重复提交、未知端口、条件异常和只读端口修改拒绝；失败不发布输出或运行后继 |
| 同类3组就绪规则 | ALL_SUCCESS、ALL_TERMINAL、ANY_SUCCESS的owner真值表及冻结输入结果 |
| 控制身份与编译拒绝 | 控制改变发布摘要，旧接口不存在；非法端口/失败输入、缺少自定义节点工厂和工厂结构漂移明确拒绝 |
| 整段覆写与取消 | 同步覆写继续使用正式路由，异步整段覆写拒绝；取消后迟到异步结果不能路由或运行后继 |
| UnifiedStrategyContractTest的14组不良图 | 保留边、保留ID、环等拒绝；已删除的检测器配置用例迁到非法正式控制声明 |
| AsyncStrategyLifecycleTest、TaskHookContractTest | 验证/输入/pre/body/post/输出次序，失败suppressed，取消、重试、实例占用与节点输入清理 |
| MerakTaskContextContractTest及数据所有权用例 | 完整上下文下的命名/整数输入、所有默认槽、结果与输出隔离、元数据、输入快照和尝试局部别名 |

同义钩子和半初始化构造器本身不作为保留能力；对应数据和生命周期行为迁入唯一正式入口。
历史断言及失败原件不改写，限定批次不相加冒充完整回归。

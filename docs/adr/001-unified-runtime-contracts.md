# ADR 001：统一执行与扩展合同

状态：采纳，按任务分阶段实施；不代表本文能力已全部实现。

## 状态与身份

唯一运行协调器提交状态。runId为UUID，每次提交新建；节点实例含run/path/node/轮次；每次尝试有递增attempt与唯一attemptId。worker及异步回调只发送带身份的完成，旧/重复/未知完成不得改变状态。事件在owner提交时分配严格递增sequence，快照有revision。

Run：ACCEPTED -> COMPILING -> RUNNING -> WAITING（可返回RUNNING）-> SUCCEEDED/FAILED/TIMED_OUT/CANCELLED。ACCEPTED为接收后的初态，统一原草案CREATED名称。接收或编译中可直接失败、超时或取消，不能直接成功。持久暂停使用SUSPENDED，恢复创建新owner epoch继续同一run，不伪装取消。终态不可逆。节点：PENDING/READY/QUEUED/RUNNING/ASYNC_WAIT/RETRY_WAIT/WAITING/终态，终态包含SKIPPED；尝试失败与节点最终失败分开。

## 数据与结果

默认槽、命名结果、cause、耗时、配置超时阈值分别保存。协调器保存不可变终态；公开ValueMap兼容API采用每观察者独立视图，completion和await各得独立外层容器。payload内存模式浅引用，不能宣传深不可变。异常保存Throwable兼容引用与可序列化诊断分离。

祖先只读结果、本节点局部贡献分别持有；本尝试成功才发布，失败写入不泄漏。最终冲突按稳定声明/展开顺序右侧覆盖，不按回调到达时间。默认槽未写不覆盖已有值，显式清空如需支持应独立建模。

## 图与注册

ActorAgentGraph保持唯一图入口，编译计划冻结节点/边/绑定/注册handler版本并预计算索引。代码、JSON和策略适配都生成同一计划。图引用含graphId/version/schemaVersion/hash，运行固定版本，注册更新不影响在飞run。校验不执行业务factory。全局兼容登记在引擎启动快照，实例注册优先且不跨引擎泄漏。

任意已启动拓扑重写拒绝。受控动态能力只产生分支选择、已封闭扇出子运行和下一轮次。子运行复用同一调度资源与总预算，不在worker里同步阻塞等待另一个Job。

## 异步与重试

同步Task保留；异步Task适配返回CompletionStage并可登记取消动作。pre、任务调用、post均运行于业务执行面，异步等待释放worker。完成后先收尾再提交；pre失败不post、pre=false仍post、主异常优先且保存suppressed。上下文在完成后封闭，迟到写入不发布。

总deadline自接收提交开始覆盖编译、排队、异步等待、退避、子运行和循环。节点/尝试timeout取自身与总剩余最小值。重试有次数、退避、可重试分类及幂等声明，创建新任务和局部上下文；取消关闭取消定时器和外部动作，不宣称外部效果回滚。

## 分支和汇合

每条预期输入边最终为成功/失败/跳过/取消之一，按来源实例与attempt去重。路由未选边发送SKIPPED封口，递归传播。ALL_SUCCESS默认，任一失败按默认fail-fast；ALL_TERMINAL等待全部边终结并显式处理状态；ANY_SUCCESS首个成功可就绪，全部终结无成功则失败或跳过（全部跳过时）。任意自定义ReadyDetector无法翻译时编译拒绝。

扇出先登记数量与顺序，再逐项产生身份；空展开立即闭合。聚合顺序由输入项索引固定，重复业务键不得复用执行身份。循环有最大轮次、历史/字节上限；父取消贯穿所有子运行；旧轮次消息隔离。

## 资源与关闭

编译、同步业务、完成回调/observer分别有界隔离，用户parser/factory/callback/codec/JDBC不运行在Actor控制线程。限制Job、静态/动态节点、等待数、并发工具与事件历史。饱和明确拒绝，禁止CallerRuns执行业务。资源所有权显式标记，自有资源有界关闭，宿主资源不关闭。关闭先停止接收、封闭工作登记，再按政策取消/排空/持久暂停，最后释放线程与定时器。

## Agent

Agent是同一运行时的结构化控制节点；模型SPI返回动作，只允许白名单工具/子图/终结/等待。不额外创建引擎、队列或状态机。参数按schema校验，工具有版本、读写类别、授权范围与幂等合同。确认令牌绑定run、动作、规范化参数hash、权限及有效期；变更参数必须重新确认。凭证不进入模型上下文/事件/检查点。预算并发预留后结算，超额动作执行前拒绝，模型与工具来源分开且历史有界。

## 持久与效果

默认内存无数据库依赖；RunStore可选。JDBC单owner实现需以真实公共驱动证明事务、revision CAS、epoch fencing和进程中断恢复。只接收稳定handler/version/codec/schema图，不保存任意lambda/线程/对象。状态、事件、outbox同一事务；恢复先校验版本/hash，成功步骤不重复执行，在途按工具合同重试、查账或进入UNKNOWN等待对账。

工具intent先持久化再外部调用；不承诺通用exactly-once。外部支持幂等键时重试用相同effectId，不支持查账/幂等的写操作崩溃后只能标UNKNOWN并人工裁定。外部事件有身份、类型、来源、序号与去重，未知/过期拒绝。deadline保存墙钟截止与剩余预算，恢复检测时钟变化并采用保守政策；不能把进程内nanoTime跨进程使用。

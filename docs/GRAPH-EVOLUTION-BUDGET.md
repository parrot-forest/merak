# 图演进累计预算与计量

运行时演进沿用原owner、RunResources和全局资源准入，由一份EvolutionBudget维护
累计结构计数；宿主可调用`handle.graphEvolutionUsage()`获取不可变GraphEvolutionUsage。
持久句柄只展示已确认帧中的计量。未使用演进的普通静态运行返回empty；句柄只由正式引擎提供。
返回值没有图正文、参数、结果、工厂或SDK闭包。

## 计量口径

| 字段 | 含义 |
| --- | --- |
| validationAttempts | 新演进提案及prepare/stop校验次数；已完成幂等重送不重复计量 |
| proposedOperations | 已登记的不同scope/operationId提案，包含随后编译或授权拒绝的提案 |
| appliedOperations | 原owner实际接纳并安装结构的操作数，随后执行失败或取消不退款 |
| documentBytes | 每份新登记提案的实际文档字节；重复回执不再累加 |
| generatedNodes / generatedEdges | 每次安装的递归结构定义成本，包括私有工具模板和引用的FanOut/Loop模板 |
| continuationSegments / selfRewrites | 已接纳的新图段、自身重写次数 |
| deepestScope / deepestTemplate | 接纳时记录的实际祖先加模板最深层级，以及单提案模板深度；根scope深度0、根模板深度1 |
| maxNodeGeneration | 已接纳PATCH节点代际的最大值 |
| admittedNodes / attemptRecords | 原运行资源实际累计接纳的节点实例、尝试记录；包含静态/传统展开/Agent控制节点 |
| reservedCandidateNodes | 尚未提交的PATCH新实例临时预留，失败/取消/CAS冲突后回滚 |
| sealed | 原运行已封闭，不再接纳新工作；迟到SDK结算另走原Agent账本，不重写结构计数 |

结构模板按每个声明计算一次，不乘以FanOut潜在孩子数或Loop最大轮数；共享同一
模板的两个声明各自计入。实际展开的每个孩子实例和每次attempt继续受原运行及
全局节点/attempt限制。模型不能用私有工具封装、同一模板引用或切换演进mode
消除结构成本；计划schema、每提案和累计上限都保留。

PATCH按重新绑定/新增/保留但修改的节点递归计定义成本；移除节点仍消耗一个
修改单位，不返还此前花费的定义成本。仅改绑定也必须计算该节点保留的私有模板。
实际节点实例准入只计算新增或替换后的代际，删除不创建新实例，内部模板在真正
展开时才进入原实例账本。预留中只列reservedCandidateNodes，提交后转入admittedNodes。

## 准入与查询

编译器在原有界编译工作面输出GraphStructureCost，owner不重新遍历业务工厂。
四种mode及直接PATCH使用同一份候选计数；先检查累计节点、边、图段及完整祖先+
模板深度，成功安装后才提交结构计数。候选在等待停止确认时不冒充applied；最后
复查会考虑期间已经接纳的其它操作。新提案、prepare和无效图校验消耗有限处理
预算，已提交操作或已完成回执不能通过取消、删除、代际替换返还累计成本。

查询只复制不可变计量值，不持有运行资源本体。运行结束后全局实例和attempt额度
归零，句柄仍保留该运行最后累计值；sealed表示封闭，不保证所有异步远端效果
都已确认。不同查询时间可能分别看到正在撤回的临时预留和随后释放的状态。

本轮修复了非PATCH入口只计根图、漏记私有工具节点/边的实际反例：四mode×节点/边
八项中六项错误放行，PATCH两项正确。统一递归成本后另批复验。详细批次、失败
原件及最终候选见运行时结构演进实施记录。

## 失败政策与硬限制

`GraphEvolutionRequest.FailurePolicy.FAIL_NODE`是默认政策（设计中的FAIL_FAST）：
任何演进失败都使源节点失败。`RETURN_OUTCOME`允许普通编译/边界/输入合同拒绝
和普通子图执行失败返回`GraphEvolutionResult`错误回执；调用者必须检查`status`，
错误回执的`outputs`和`result`为空，不导出已经执行子节点的部分结果。

两种政策都不能将LIMIT、FORBIDDEN_CAPABILITY、DISABLED、CANCELLED、DEADLINE、
STORAGE_UNCERTAIN或STALE_ATTEMPT转换为成功源节点。已接纳的嵌套子图仍保留
具体失败原因，不能将LIMIT统一改为EXECUTION_FAILED后当作普通失败吞掉。
已发生的结构/实例成本不因失败退款，实时查询、操作档案和恢复后回执采用相同分类。

生成图参数只来自请求的`parameters`冻结快照；不会自动导入父参数、祖先贡献或
Agent会话。图级输入schema不匹配分类为INPUT_CONTRACT，发生在新节点工厂前；
图的输出投影先于结果回执构造。回执字节以及父输出绑定后最终output/result的
字节都受`maxDocumentBytes`约束，超限为LIMIT。PATCH在最终输出校验通过前
不切换拓扑或发布源结果。

Agent的单计划容器使用FAIL_FAST传播硬失败，普通可修正拒绝仍以错误回执交给
`after.plan`，已接纳的普通执行失败仍禁止自动修正。运行时结构超额和撤权的根因
现直接为`GraphEvolutionException`及其LIMIT/FORBIDDEN_CAPABILITY原因；不会经
COLLECT_ALL丢成GRAPH_PLAN_FAILED，也不再由after.plan改成AgentBudgetExceededException
或GRAPH_PLAN_FORBIDDEN_CAPABILITY。模型决策阶段原有Agent预算/权限异常保持原合同。
因此启用图计划的Agent定义hash会变化，持久运行必须使用其发布的原图/原制品处理器，
不能把新hash冒充旧图恢复；未启用图计划的Agent图hash保持。

## 验证边界

本页查询合同与生成拓扑、操作去重、审批、累计计量及原checkpoint/outbox同事务
持久化分别验证。T13-16及18至21已完成对应验收和真实强杀，最终C22至24另有
双JDK、真实JAR、成本长稳及独立交付证据。原静态RunResources或Agent普通
格式5恢复不替代生成结构预算恢复；当前裁定与原件见TASKS及最终交付清单。

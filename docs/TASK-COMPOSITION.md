# 宿主注册的组合任务

`TaskRegistry.registerComposedVersion(descriptor, composition, factory)`将一个公开的
确切任务版本与宿主冻结的内部子图绑定。GraphDocument仍决定本次外层节点数、依赖、
分支、配置和输入输出绑定；内部子图只封装该能力的生命周期，不替代运行时生成图。
这项基础能力本身不等于Agent工具适配、费用结算或生成拓扑持久恢复已经完成。

`composition`是使用`FanOutDefinition.ResultMode.SINGLE_CHILD`的声明。它必须有
`maxChildren=1`、`FAIL_FAST`和显式图输出投影。工厂收到冻结任务配置，普通Task通过
`requestFanOut`、AsyncTask通过`TaskOutcome.expanding`请求这个声明，恰好携带一个
`FanOutItem`。请求仍须位于节点流水线最后；注册与编译都不调用工厂或SDK。
ActorAgentGraph自动安装声明，调用方不能用另一个同名声明替换它。

内部图可以使用原分支、事件等待、异步任务、重试、扇出和循环。父等待继续由原
owner维护并释放worker和Actor许可，所有子任务共享原runId、取消、deadline和资源。
没有内部Engine、阻塞Future或新线程池。宿主工厂和闭包仍采用原图的引用合同；
相同元数据不证明两个宿主工厂的业务行为相同。

## 输出与失败

SINGLE_CHILD只在唯一孩子成功后，将该子图显式`outputMapping`生成的result作为父
节点的局部result，并合入父output，再执行父NodeBindings输出映射及schema校验。
父原先暂存的局部result被这个明确的导出结果替代；内部各节点私有result不会自动
穿透。父已暂存output仍按原合并规则保留，工具适配器应只暂存允许公开的数据。
默认AGGREGATE输出FanOutResult包装并保留父result；直接构造FanOutDefinition时显式指定结果模式。

空孩子、多个孩子、孩子失败、取消、输出超限或输出schema不符均失败，不发布父
暂存贡献。原输入/结果行/最终输出包装字节上限继续计量；SINGLE_CHILD不绕过这些
保护。取消后的迟到孩子结果不能改变父终态。

## 权限与冻结身份

生成图只需被允许的公开组合任务，不需要将其私有控制任务放入全局白名单。
私有权限只在该注册声明的内部图递归生效，不能被同级普通FanOut/Loop借用，模型
也不能通过type直接引用私有任务。私有子图不允许自行授予GraphEvolutionPolicy。

注册时检查全部内部任务为确切TaskBinding、已声明效果；公开效果不得弱于内部
任务，公开重放安全/幂等合同不得掩盖不可重放效果，显式无效果停止合同须覆盖
内部每个写任务。持久编译仍要求全部内部任务存在恢复合同。内部图同样计入
提案节点、边和嵌套深度上限，执行准入继续使用原资源账本。

组合模板配置、图引用、声明名、输入输出/并发/节点/深度限额及结果模式形成
`compositionHash`，进入公开策略合同及GraphBindingManifest格式3；内部任务合同
也进入manifest并检查同名版本冲突。实际图计划包含模板摘要和结果模式，单孩子
导出使用GraphPlan格式14。没有新模式的默认计划/manifest仍保持原格式及字段。

## 当前验证边界

测试覆盖纯编译零工厂调用、私有能力隔离、效果/恢复/停止合同、哈希漂移、限额、
生成图真实执行、单worker/单许可、下游取值、失败/输出超限、取消及迟到结果。
静态组合图已使用原持久FanOut在内部事件等待中暂停并恢复，确认父工厂和内部
等待不重复执行。运行中生成拓扑的持久恢复另由T13-18至21实现并完成强杀验收；
当前完整候选另有C22至24回归、长稳和独立交付证据，不能只凭静态组合证据外推。
原始批次与最终候选范围见运行时结构演进实施记录与TASKS。

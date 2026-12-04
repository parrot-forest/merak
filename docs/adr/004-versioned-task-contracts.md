# ADR 004：确切任务版本和配置合同

状态：采纳，内存注册与配置校验已实施；旧策略完整翻译、实例扩展注册和恢复仍按后续任务推进。

TaskRegistry沿用原工厂模型，新增不可变TaskReference和TaskDescriptor，不创建另一套
Task、上下文或结果。版本化登记必须给确切版本和配置schema，可以声明效果与恢复政策。
类型/版本重复登记失败，不提供隐式latest或降级。旧无版本登记独立兼容，不伪造版本。

解析返回TaskBinding并固定描述、工厂及深冻结JSON配置。工厂只在原NodeActor的工作线程
实际执行时创建Task；预检不试构造。工厂初始化失败经原完成协议返回FAILED。
注册更新使用不可变状态原子发布，snapshot只读，单次JSON解析使用同一快照。

配置schema使用公共networknt 1.5.3的2020-12实现，不另写schema执行器，不下载外部
schema。标准meta-schema来自JAR，配置只接收有界非null JSON值，不反射任意业务对象。
原库自引用StackOverflow已有真实失败证据；通过keyword扩展包装原引用校验器，以每次
校验的(schema位置, 输入位置)栈检测无进展循环并限制活跃引用64层，其余语义继续委托库。
普通沿属性消耗输入的递归保留，引用栈在finally清理，并发校验不共享该栈。

GraphPlan导出格式2包含OPAQUE/LEGACY/VERSIONED任务绑定、确切版本、配置schema摘要、
效果和恢复声明。equals比较结构及可取得的绑定元数据，sameStructure仅比较结构；不把
它们当作工厂行为、完整definitionHash或恢复兼容性证明。配置正文和工厂引用不进入计划。

Effect/Recovery是宿主声明，不证明远端只读、幂等、查账能力或已完成恢复。后续持久模式
必须进一步验证版本、codec、绑定、写操作效果协议及真实恢复流程，不能仅凭声明接纳。

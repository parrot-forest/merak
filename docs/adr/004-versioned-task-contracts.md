# ADR 004：确切任务版本与配置

状态：2.0正式合同，撤销旧无版本登记与别名兼容要求。

`TaskRegistry.registerVersion`按完整TaskDescriptor和工厂登记，`bind(TaskReference, configuration)`选择确切版本；组合任务使用正式`registerComposedVersion`。重复类型/版本、未知引用、坏schema及缺失版本在副作用前拒绝，不选择latest或猜测实现。

描述与配置按声明冻结，编译不试构造任务、不运行body探测效果或Java类型。匿名代码工厂只用于其明确的内存合同，不能自动拥有发布/恢复身份。效果、恢复与停止能力由宿主准确声明；声明本身不是远端幂等或真实停止证明。

策略节点和动态生成图使用同一绑定、权限及预算，宿主更新实现应升级相应任务/handler版本。原数据不自动迁移或重置。用法见[任务注册](../TASK-REGISTRY.md)、[策略声明](../STRATEGY-METADATA.md)和[迁移](../../MIGRATION.md)。

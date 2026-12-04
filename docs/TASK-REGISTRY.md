# 任务版本与配置合同

TaskRegistry是实例注册表。旧register(type, factory)和resolve(type, configuration)
保留无版本兼容入口；新增registerVersion(descriptor, factory)登记确切版本，
bind(TaskReference, configuration)或三参resolve解析版本化任务。类型和版本必须非空、
最多256字符，不存在隐式latest、自动版本选择或降级。同类型不同版本可共存，
同类型/版本重复登记失败。旧无版本入口是独立登记，不能自动解析某个版本。

## 描述与绑定

TaskDescriptor包含TaskReference、ConfigurationSchema、Effect和Recovery。
Effect为UNKNOWN、PURE、READ_ONLY或WRITE；Recovery为NONE、REPLAY_SAFE、IDEMPOTENT
或RECONCILE。这些是宿主声明，不证明外部效果或已经实现持久恢复。UNKNOWN只能声明
NONE；WRITE不能声明通用REPLAY_SAFE，须明确幂等或查账合同。inMemory(type, version)
使用任意对象配置schema，效果UNKNOWN、恢复NONE。

解析时固定工厂、描述和配置，返回TaskBinding。只有实际运行调用get才创建Task，
注册、解析、构图或导出时不试构造。初始化异常或返回null属于实际运行失败。
计划不引用工厂或配置正文。工厂闭包仍可能可变，并发安全由宿主保证。

登记使用不可变状态的原子发布，重复版本竞争只有一个成功。snapshot返回只读快照，
descriptors返回只读版本描述列表。JSON每次parse取得一个注册快照，整份文档使用同一
状态。不同注册表完全隔离；旧TaskFactory、parser、scheduler现由[引擎实例扩展](EXTENSION-REGISTRY.md)固定快照，单例串行或每次编译工厂均进入同一运行时。

## 配置 Schema

ConfigurationSchema使用公共networknt JSON Schema validator 1.5.3，采用2020-12方言，
先用内置meta-schema检查schema，再初始化校验器。标准meta-schema从JAR资源读取；
用户schema不加载外部网络、文件或任意classpath资源。本地文档引用可用。
format断言启用，不宽松转换类型，也不把default写入配置。

引用校验使用库的keyword扩展包装原$ref/$dynamicRef，不重写schema语义。每次配置校验
独立维护引用栈，同一schema位置和输入位置重复进入时明确拒绝，同时限制活跃引用64层；
finally清理登记，不污染其它分支或并发校验。沿属性消耗输入的普通递归仍可使用。
失败探针确认原库的无进展自引用会StackOverflow，原报告保留；新增守卫直接检测循环，
库内部其它极深求值的StackOverflow另转为明确的深度拒绝，不附原始schema或配置链。

schema UTF-8上限65536字节、嵌套64、数值token128字符，拒绝重复属性、尾随文档和
其它方言。不暴露可变JsonNode；json显式返回规范化文档，sha256按对象字段排序计算，
数组顺序保留。toString只给摘要，不输出正文。

版本化配置只接收不含null的JSON值：字符串、布尔、标准JDK数值、字符串键Map和List。
没有Values默认槽，不接收任意POJO或自定义Number来触发getter/序列化。递归冻结容器，
保留标准不可变数值；NaN/无穷、浮点范围溢出和非零下溢拒绝。限制嵌套64、值数量100000、
单字符串65536字符及约1MiB文字/数值与节点记账预算；这不是转义后编码长度承诺。
JSON入口另有原UTF-8文档上限。原无版本resolve保留浅引用兼容合同。

配置不匹配抛IllegalArgumentException，不返回原值或schema断言正文。JSON错误定位到
任务config；未知类型定位type，缺失/未知版本定位version，不附带原解析器异常链。

## JSON与计划

任务新增version字符串，例如`{"type":"double","version":"2","config":{"value":21}}`。
原不带version格式继续解析旧登记；图级schemaVersion=1及显式绑定见[图绑定合同](GRAPH-BINDINGS.md)，完整引用见[图发布合同](GRAPH-PUBLICATION.md)。

GraphPlan导出formatVersion=6，NodePlan.taskBindings区分OPAQUE、LEGACY和VERSIONED。
OPAQUE为任意Supplier或尚未翻译的策略适配；LEGACY有登记名但没有版本/效果/恢复承诺；
VERSIONED保存确切类型/版本、配置schema及配置摘要、效果和恢复声明，不包含配置正文。
equals比较结构及这些绑定元数据，sameStructure只比较结构；两者都不证明宿主工厂行为
相同，也不能替代宿主实现版本或恢复校验；版本化图的definitionHash包括配置与绑定，handlerVersion仍由宿主声明。

独立JAR示例见examples/consumer/src/main/java/example/VersionedTaskExample.java：
按version=2解析JSON，校验整数配置，在原运行时得到42并读取版本与schema摘要。
旧策略内部流水线现逐Task描述；显式StrategyTaskDeclaration复用同一TaskDescriptor，
冻结配置由声明式节点工厂实际接收，同图同类型/版本实现和描述必须一致，见[策略合同](STRATEGY-METADATA.md)。
版本化图及声明式旧Dag已支持内存发布和回退。同步节点重试已核对效果声明：
PURE/READ_ONLY可用，WRITE仅接受IDEMPOTENT，UNKNOWN/匿名/无版本及WRITE+RECONCILE拒绝，
不试构造任务；每次实际尝试还要求新Task实例。合同与实际JAR示例见[节点执行策略](NODE-EXECUTION-POLICY.md)。
异步/其它控制策略和实际持久恢复仍由对应任务推进。

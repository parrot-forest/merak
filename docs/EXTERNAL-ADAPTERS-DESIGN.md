# 外部调用与模型框架适配设计

> 历史说明：本页只记录相应旧候选、日期和批次；旧类型、构造器、命令及当时未完成状态均不属于2.0现行用法。当前接入见[运行时指南](PLUGGABLE-RUNTIME-GUIDE.md)，当前资格见[最终验收](RUNTIME-FINAL-ACCEPTANCE.md)。

本轮核心仍为Java17的单一MerakEngine，Actor fork-join dispatcher保持不变。
适配器独立构建，核心不反向依赖Spring、Reactor、LangChain4j或AgentScope。

## 实际接口比较

以下版本均从Maven Central读取制品/POM，并用javap核对真实公开签名；不是根据
当前开发分支源码猜测已发布版本。调研也阅读了官方接口及工具调用说明。

| 框架/固定首期版本 | 低层接口 | 等待方式 | 额外执行层与职责边界 |
|---|---|---|---|
| Spring AI 1.1.8 | ChatModel.call(Prompt)，另有StreamingChatModel.stream | 同步ChatResponse或Flux | 不创建ChatClient advisor链、记忆或工具执行管理器；请求明确internalToolExecutionEnabled=false |
| LangChain4j 1.1.0 | ChatModel.chat(ChatRequest) | 同步ChatResponse | 不使用AiServices、Agent循环和工具执行器；新版本的异步API不能冒称1.1.0已有 |
| AgentScope Java 1.0.0 | Model.stream(List<Msg>,List<ToolSchema>,GenerateOptions) | Flux<ChatResponse> | 不创建ReActAgent或toolkit；无可执行工具传入，GenerateOptions显式单次尝试 |

Spring的Prompt包含分角色Message和ChatOptions，响应的Usage为接口，缺省可能是
EmptyUsage；LangChain4j的ChatRequest包含消息/工具描述/响应格式，TokenUsage可为空；
AgentScope以ContentBlock表示内容，流事件可能是增量或累计，ChatUsage不是价格。
这决定了抽象不能等同一个String到String函数，也不能把所有框架统一成某一个框架DTO。

## 模块布局

```text
merak                         原核心，独立Java17 JAR
adapters/
  external-api                纯JDK通用调用/结果/退出/取消与配额接口
  external-executor           Java17平台线程受限卸载，通用同步SDK封装
  external-virtual            Java21任务级虚拟线程实现，共用同一准入协议
  model-api                   框架无关单轮模型网关、类型化映射与Merak桥接
  spring-ai                   只依赖Spring低层模型API
  langchain4j                 只依赖LangChain4j低层模型API
  agentscope                  只依赖AgentScope Java低层模型API
```

external-api不依赖核心或任何实现；model-api生产依赖核心和external-api，
不依赖平台/虚拟实现；框架模块在生产只依赖model-api与本框架。
平台实现仅以test作用域用于桥接/框架测试。应用自行选择一个Dispatcher实现，
不会因为使用Spring适配器就被迫引入AgentScope。

## 通用调用合同

`ExternalClient<I,O>.execute(input, CallOptions)`返回`ExternalCall<O>`。
I/O类型由具体适配器定义，凭证、SDK、连接池由宿主以构造器注入。
CallOptions提供有限正超时和可选稳定operationKey；键只用于支持该合同的传输
映射，不能仅因设置了字符串就声称服务端幂等。今后Lettuce或R2DBC客户端可以
实现同一接口，调用方和任务桥接不需要依赖同步卸载实现。

一个调用有三种不同可观察结果：

- result：面向调用者的结果，可在取消/本地期限到达时提前失败。
- completion：底层实际调用的最终响应，允许在result失败之后返回迟到usage。
- settled：本地调用确实退出，之后活动配额才可复用；不证明远端写回滚。

平台和虚拟实现都先限制“活动数+等待数”，拒绝发生在宿主方法执行之前。
最多concurrency个真正调用，剩余进入有界FIFO。等待队列取消/超时直接移除，
工厂调用为零；已调度或运行中的取消只请求中断，直到run实际返回才结算。
忽略中断的方法继续占额。close封闭准入并请求取消，termination等待所有
调用及所属执行器/期限线程真实退出；它不在Actor线程阻塞等待，也不承诺强杀Java或撤回远端写。
执行器由Dispatcher独占，组件负责关闭；宿主SDK/连接池不随Dispatcher关闭。
同步CompletionStage回调可能在调用者、执行器或期限线程运行，须保持短小；耗时
后处理使用应用显式执行器的异步回调，不能阻塞期限线程或在所属线程等待termination。

默认不自动重试任何外部调用。重复提交、断线重连、SDK内部重试的所有权须明确。
每个HTTP/Redis/SQL服务还需要自己的连接数、超时、限流和效果合同；虚拟线程
不扩大这些上限。同步SDK和原生异步客户端都必须实现本地退出的真实含义，
不能通过Future.cancel返回值伪造SDK停止证明。

## 模型与工具桥接

ModelGateway复用完整ModelRequest/ModelResponse，不复制另一套Agent状态或预算。
ModelMapping<Q,R>在外部执行面映射框架的原生请求/响应；可通过包含CallOptions
的encode重载映射服务支持的原操作键、请求头或调用参数，凭证不进入模型文本。
默认JsonActionProtocol发送消息来源标签、工具schema/效果/审批声明、图能力与
动作schema，响应必须为现有AgentAction JSON；支持finish、callTools及evolveGraph等原动作。
原生toolCall、多模态和供应商专用参数通过显式映射器扩展，默认映射不会静默丢弃。

GatewayModelClient与GatewayToolClient把取消登记接入原AgentCallContext，
实际completion返回原AgentController，保留取消后迟到token/费用结算。
若只把提前超时result返回给Agent，就会丢掉迟到usage，因此桥接特意等待actual
completion；原Agent模型期限/顶层deadline仍负责及时终止运行，迟到结果只结算。
普通ExternalTask在同一个AsyncTask协议中适配任意ExternalClient，不新建运行时。

Merak仍唯一负责：Agent轮次和会话、图计划校验与提交、工具执行与逐参数审批、
token/费用/并发额度、取消和总deadline、owner/attempt、持久效果查询与恢复。
框架负责模型传输/供应商SDK/原生响应。应用负责凭证、真实模型选择、定价函数、
SDK配置和重试关闭。适配器不包装高层Agent、不运行第二套工具循环。

JSON默认映射在系统消息中只放宿主协议规则；历史TOOL/RETRIEVAL/RUNTIME等来源
保留为数据标签，不把工具文本升级成系统指令。请求和响应有字节上限，usage缺失、
非整数或负值拒绝；费用由显式UsagePricing计算，不能编造供应商实际计费。
模型的token上限只控制输出且不同供应商语义可能不同，原Merak累计实际usage
仍需结算和检查，不能把输出上限当总token绝对保证。

## 流与恢复边界

AgentScope模型本身也可能在Flux订阅时阻塞，故首期在受限外部执行面订阅并等待，
不在Actor/业务worker调用block。限制1024事件及1MiB累计文本。
DELTAS拼接增量，SNAPSHOTS使用最后内容快照；累计usage使用最后非空值，不按事件重复相加。
宿主必须按provider实际语义选择模式或自定义映射，不自动猜测。
取消中断阻塞订阅使Reactor取消，settled仍只表示本地适配调用退出。
首期框架适配返回完整模型响应，不新增面向调用者的逐token流API。

GatewayModelClient不是ReconcilingModelClient：没有供应商按原操作键查询、
NOT_STARTED围栏和确切版本恢复处理器时，不能声称未知模型/写调用可安全重放。
宿主如有此能力应显式实现原恢复接口；图持久恢复能力不替代外部供应商效果合同。

## 公共依赖与验证

框架之间传递不同Jackson版本；首轮实际Merak集成捕获ParserMinimalBase方法缺失，
因此适配器父工程统一Jackson BOM2.21.7和SLF4J2.0.16，核心POM不变。
固定框架版本是已测合同，不宣称任意新版本自动兼容。
测试使用真实框架接口/DTO和原MerakEngine，不需要付费账户；供应商SDK可通过宿主配置
的低层model实现接入。发布模块独立JAR、sources/Javadoc/POM，核心仍单独发布。

参考：

- https://docs.spring.io/spring-ai/reference/api/chatmodel.html
- https://docs.spring.io/spring-ai/reference/api/tools.html
- https://github.com/langchain4j/langchain4j/tree/1.1.0/langchain4j-core
- https://github.com/agentscope-ai/agentscope-java
- https://openjdk.org/jeps/444
- https://openjdk.org/jeps/491

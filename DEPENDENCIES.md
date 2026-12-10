# 公开依赖与模块边界

当前采用 `io.github.actoragentgraph:merak-parent:2.0.0-SNAPSHOT` 父构建及
`merak-bom` 版本清单。正式库按职责独立交付，依赖和构建插件使用 Maven Central
公开坐标；源码不依赖私有业务包。当前完整验收尚在执行，状态以 [任务清单](docs/TASKS.md) 为准。

## 运行时依赖

| 模块 | 直接依赖及用途 | 最低 JDK |
|---|---|---|
| `merak-runtime-core` | Vavr 0.10.4、Reflections 0.10.2、SLF4J API 1.7.36、Jackson Databind 2.18.11、networknt JSON Schema Validator 1.5.3；共享任务图、Agent、持久化与运行时协议 | 17 |
| `merak-runtime-akka` | 核心、Akka Typed 2.6.20、Scala Library 2.13.16；Actor 控制承载 | 17 |
| `merak-runtime-executor` | 仅核心；有界执行器控制承载 | 17 |
| `merak-dispatch-virtual` | 仅核心；有界虚拟线程任务执行 | 21 |

核心编译期使用 Lombok 1.18.36，provided 作用域，不要求宿主运行时安装。
最小 EXECUTOR 应用只引入核心及 EXECUTOR 模块即可运行平台和原生异步执行域；
需要虚拟执行时再引入 `merak-dispatch-virtual`。它们的运行依赖不包含 Akka/Scala。
Actor 后端和节点执行域分别配置，使用虚拟线程不要求更换协调后端。

Jackson 组件由公开 BOM 和显式版本声明管理。宿主最终的依赖管理决定实际版本组合，
以相应解析树和真实消费者报告为准，不外推任意版本组合。networknt 的模块描述符要求 Jackson YAML 模块，因此保留
该公开传递依赖及 SnakeYAML；Merak 配置入口仍只处理正式 JSON 合同。模块路径用法见
[Java 模块接入](docs/MODULE-PATH.md)。
标准 meta-schema 从 JAR 加载，不在注册或校验时下载远程 schema。无进展引用循环由
有界求值守卫处理，其余校验继续使用原库。Reflections 保留显式注解发现能力，不在启动时隐式扫描。

## 外部调用与模型适配

| 模块 | 直接依赖及分工 |
|---|---|
| `merak-external-api` | 无第三方依赖；外部调用、取消及结果协议 |
| `merak-external-executor` | external-api；平台线程有界卸载器 |
| `merak-external-virtual` | external-executor；Java 21 有界虚拟卸载器 |
| `merak-model-api` | runtime-core、external-api；框架无关的模型及工具接口 |
| `merak-spring-ai` | model-api、Spring AI Model 1.1.8 |
| `merak-langchain4j` | model-api、LangChain4j Core 1.1.0 |
| `merak-agentscope` | model-api、AgentScope Core 1.0.0 |

三个 SDK 彼此独立，未选择的框架不会因 model-api 自动进入应用。
Merak 负责图执行、预算、审批、恢复、取消和资源限制；模型 SDK 负责各自的模型与工具接入。
HTTP、Redis、SQL 驱动由宿主按外部调用协议接入，核心不绑定具体客户端。
详细接入与 SDK 所有权规则见 [适配指南](adapters/README.md)。

适配父 POM 对 SDK 的传递闭包统一管理公开修复版本：MCP BOM 1.0.1、Guava
33.7.2-jre、HttpClient 5.6.5、HttpCore/HTTP2 5.4.4。MCP 带入的 Jackson 3 独立命名空间
使用 `tools.jackson:jackson-bom:3.1.9` 对齐；核心及 SDK 的 Jackson 2 仍按其原 BOM 管理，
两者不是 Merak 持久格式的双读或兼容分支。Jackson 2 同时受核心显式 Databind 声明及宿主 BOM 管理，
不宣称所有宿主解析出的组件版本都相同。Spring AI 1.1.8 使用 Spring 6.2.19 与
Micrometer 1.15.12。没有复制第三方源码或增加运行时兼容包装。

## 测试与宿主版本

JUnit Jupiter 5.10.3、Mockito 5.14.2、H2 2.4.240 和 SLF4J Simple 均为测试依赖，
不会进入正式运行时。Mockito 使用子类 MockMaker；Merak 不携带 JDBC 驱动，
宿主提供 DataSource、驱动及日志实现。H2 历史强杀问题与失败证据见
[强杀测试](docs/DURABLE-CRASH-TESTS.md)。

普通消费者默认使用项目 Jackson/SLF4J；`host-versions` 改用宿主管理的
Jackson BOM 2.21.7、SLF4J 2.0.16，并引入 Guava 33.7.2-jre 和 Commons Lang 3.18.0。
核心已删除 Guava/Commons Lang 直接依赖。消费者实际加载本批 JAR，成功范围不能外推任意 SDK、
Akka/Scala 或宿主版本。验证命令见 [测试指南](TESTING.md)。

## 来源、漏洞与许可

最终交付必须在空公共 Maven 缓存中解压重建，并逐件记录公共依赖及插件来源、字节摘要和
POM/父 POM 许可声明。现有历史单 JAR 的 32/35 项审计属于旧候选，不能代替当前多模块候选
及 SDK 闭包的审查。未完成的项目在任务清单中保留，不把本机缓存可用当作公共来源证明。

Akka 2.6.20 使用 Apache-2.0 公开版本，没有商业仓库或授权密钥要求；Scala、Jackson、
networknt 和 Vavr 使用公开 Apache 版本，SLF4J、Lombok 使用 MIT。
Reflections、Javassist、H2 等存在多许可声明，应以逐件原始 POM 为准。
Merak 不重打包第三方类，不删除第三方 JAR 的法律声明。
漏洞审计的零匹配只表示查询时未匹配公开通告，不证明没有未知漏洞。

本轮 SDK 全闭包审计发现原默认/宿主配置各有13条未撤回通告。第一组隔离修复解决这些
版本后，MCP 新引入的 Jackson 3.0.3 又命中20条通告；两组失败原件均保留。
第二组统一版本后，默认137项与宿主142项坐标的原始公开查询均零匹配，许可声明完整；
早期Java17 SDK27项和Java21消费者130项预检作为历史保留。当前v13完整19阶段及双JDK空公共缓存独立重建已通过，默认/宿主消费者各331、SDK88/130及实际闭包POM/JAR字节均重新绑定原公开来源、许可和通告查询时间；不伪造新的漏洞查询。

项目自身分发许可证由权利人确定。独立构建和本地交付不等于远程 Maven 发布，
仓库与交付包不保存发布凭证或模型密钥。

## 当前独立重建附加元数据

实际默认/宿主公共生产来源分别115/120项，全scope许可/原通告闭包137/142项；零匹配只限原查询时间与确切坐标/字节。完整下载缓存包括构建插件，其来源、摘要和许可声明/缺失逐件另列。旧工具两依赖dom4j 1.1、plexus-i18n 1.0-beta-7在POM/JAR及可用源码中无许可声明，该缺失事实保持；它们不属于宿主闭包，也不重打包或分发。Classworlds精确源码的多种历史法律文本完整保留，不将一个新包文件头推为整个依赖的单一许可。

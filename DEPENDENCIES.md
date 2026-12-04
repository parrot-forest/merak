# 依赖说明

项目没有父 POM，不引用任何私有业务依赖。依赖和插件统一从 Maven Central 解析；依赖版本不继承其他项目的依赖管理。

| 公开依赖 | 版本 | 用途 |
|---|---|---|
| `com.typesafe.akka:akka-actor-typed_2.13` | 2.6.20 | 统一运行时的本地 Typed Actor 调度 |
| `com.fasterxml.jackson.core:jackson-databind` | 2.18.11 | JSON 配置与迁移清单处理；同版本公共 BOM 统一 Jackson 组件 |
| `org.scala-lang:scala-library` | 2.13.16 | 显式覆盖 Akka 传递版本，向消费者传递已修复的公共版本 |
| `com.networknt:json-schema-validator` | 1.5.3 | 版本化任务配置的JSON Schema 2020-12校验，Apache-2.0公共版本 |
| `io.vavr:vavr` | 0.10.4 | 保留原 API 的 Try、Option、Tuple 等数据类型 |
| `org.reflections:reflections` | 0.10.2 | 保留原任务注解扫描入口 |
| `org.slf4j:slf4j-api` | 1.7.36 | 显式声明框架使用的日志门面与MDC合同，无日志后端 |
| `org.projectlombok:lombok` | 1.18.36 | 编译期生成原 API 的 getter、setter、builder，provided 作用域 |

测试另外使用公开的 JUnit Jupiter、Mockito、SLF4J Simple 和 H2 2.4.240，均为 test 作用域，不进入运行时依赖。Mockito 使用子类 MockMaker，不需要 PowerMock，也不依赖动态 Agent 注入。H2 2.4.240发布POM列MPL 2.0/EPL 1.0；它替代了实际强杀恢复中复现关闭压缩回退的2.3.232，失败原件及版本裁定见[强杀回归](docs/DURABLE-CRASH-TESTS.md)。宿主自行提供可通过合同的公开驱动和DataSource，Merak制品不携带数据库驱动。

networknt仅用于JSON配置schema，排除其YAML模块传递依赖；公共的itu传递依赖提供标准日期格式校验。标准meta-schema从JAR读取，不在注册或配置校验时下载远程schema。对原库无进展引用循环增加有界求值守卫，其余校验语义仍由原库处理。默认与宿主Jackson/SLF4J组合均由独立消费者实际执行版本化任务校验。

Akka 2.6.20 为 Apache-2.0 公开版本；未引入需要商业仓库或授权密钥的版本。Scala 标准库、Typesafe Config、Jackson Core/Annotations、Javassist等传递依赖由 Maven 解析公开坐标。Guava与commons-lang3的少量集合/枚举/空白字符串调用已替换为JDK接口，两项直接依赖及Guava的附带依赖已从库依赖树移除。

Lombok 注解不要求消费者在运行时安装。JAR 不内嵌其他库，宿主应用通过 Maven 正常获取传递依赖，并负责选择 SLF4J 的日志实现。与现有 Akka 或 JSON 技术栈整合时，可以用 Maven dependencyManagement 统一依赖版本。

`examples/consumer`默认使用Jackson 2.18.11/SLF4J 1.7.36且Guava/commons不在classpath。`host-versions`使用宿主显式管理的Jackson BOM 2.21.7、SLF4J API/Simple 2.0.16，并引入Guava 33.7.2-jre及commons-lang3 3.18.0。最终双JDK矩阵按TASKS中的当前批次裁定，不能外推任意Akka/Scala或其它版本。运行`bash tools/verify.sh --host-versions`复现，配合`--offline`可使用已备齐的公共缓存。

## 漏洞与许可证审查

`tools/audit_dependencies.py`对Maven实际解析的全部scope坐标查询OSV，保留请求、原始响应、
每条通告、依赖JAR摘要，以及来自POM或其parent的许可证声明和POM摘要。
只发送公开包坐标/版本，不发送项目源码。无通告表示查询时无匹配记录，不证明不存在未知漏洞。

初始`dependency-audit-initial`在32个依赖中发现17条公开通告，涉及Jackson core/databind和
Scala。升级Jackson BOM至2.18.11及Scala至2.13.16后，`dependency-audit-patched`对32个
坐标零匹配，且全部找到许可证。保留原失败，不以新结果覆盖。
宿主树`dependency-audit-host`发现Guava33.3.1-jre匹配CVE-2026-102554，已改为33.7.2-jre；
`dependency-audit-host-patched-v2`对35项零匹配，许可齐全。Commons升级3.18.0，宿主Jackson升级2.21.7。
JDK17/21各1537库及59默认/59宿主消费者通过。全新目录、从空缓存开始逐件公共下载后，
独立构建及59+59消费者通过；`p9-clean-public-dependencies-v2`确认新解析树的坐标/作用域、
第三方JAR字节和许可证POM/parent与已审计版本完全一致，不宣称重新查询了OSV。
首次Maven下载停滞、725文件预取中4项SSL失败及仅补取4项的记录均保留。

Akka/Scala/Jackson/networknt采用公开Apache版本；SLF4J为MIT、Vavr为Apache、
Lombok为MIT。Reflections的POM同时列WTFPL和Apache，Javassist为多许可，H2测试驱动
为MPL2/EPL1可选；逐依赖原始声明均保留，不把整棵树概称为单一Apache许可。
Merak不重打包第三方类，不修改或删除依赖JAR中的法律声明。

正式远程发布仍需发布方确定项目自身的分发许可证与凭证。第三方依赖的许可审查不替代
项目权利人的授权，仓库不会自行替权利人添加开源许可或保存发布凭证。

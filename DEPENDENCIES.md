# 依赖说明

项目没有父 POM，不引用任何私有业务依赖。依赖和插件统一从 Maven Central 解析；依赖版本不继承其他项目的依赖管理。

| 公开依赖 | 版本 | 用途 |
|---|---|---|
| `com.typesafe.akka:akka-actor-typed_2.13` | 2.6.20 | 统一运行时的本地 Typed Actor 调度 |
| `com.fasterxml.jackson.core:jackson-databind` | 2.17.2 | JSON 配置与迁移清单处理，替代原 JSON 字段类型 |
| `io.vavr:vavr` | 0.10.4 | 保留原 API 的 Try、Option、Tuple 等数据类型 |
| `org.reflections:reflections` | 0.10.2 | 保留原任务注解扫描入口 |
| `com.google.guava:guava` | 33.3.1-jre | 保留原集合和枚举工具实现 |
| `org.apache.commons:commons-lang3` | 3.17.0 | 原策略任务的字符串工具 |
| `org.projectlombok:lombok` | 1.18.36 | 编译期生成原 API 的 getter、setter、builder，provided 作用域 |

测试另外使用公开的 JUnit Jupiter、Mockito 和 SLF4J Simple，均为 test 作用域，不进入运行时依赖。Mockito 使用子类 MockMaker，不需要 PowerMock，也不依赖动态 Agent 注入。

Akka 2.6.20 为 Apache-2.0 公开版本；未引入需要商业仓库或授权密钥的版本。Scala 标准库、Typesafe Config、SLF4J API、Jackson Core/Annotations、Javassist 和 Guava 的传递依赖均由 Maven 解析公开坐标。

Lombok 注解不要求消费者在运行时安装。JAR 不内嵌其他库，宿主应用通过 Maven 正常获取传递依赖，并负责选择 SLF4J 的日志实现。与现有 Akka 或 JSON 技术栈整合时，可以用 Maven dependencyManagement 统一依赖版本。

项目未声称已完成依赖漏洞扫描。正式发布时还需由发布方确定仓库归属、项目分发许可证与发布凭证；这些不会写入代码或测试包。

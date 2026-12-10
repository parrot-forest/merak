# Java 模块路径接入

正式运行库在 JAR manifest 中声明稳定的 `Automatic-Module-Name`。当前采用自动模块，
支持命名模块消费者，不宣称已经提供强封装的显式 `module-info.class`。
构建要求和完整交付状态仍以 [总计划](PLUGGABLE-RUNTIME-EXECUTION-PLAN.md)为准。

| 制品 | Java 模块名 |
| --- | --- |
| merak-runtime-core | merak.runtime.core |
| merak-runtime-akka | merak.runtime.akka |
| merak-runtime-executor | merak.runtime.executor |
| merak-dispatch-virtual | merak.dispatch.virtual |

应用模块声明核心和所选后端。下面是最小 EXECUTOR 应用的描述符：

```java
module example.application {
    requires merak.runtime.core;
    requires merak.runtime.executor;
}
```

选择 AKKA 时将后端声明改为 `requires merak.runtime.akka;`，并声明
`requires jdk.unsupported;`，用于公开版本 Akka 2.6.20 的内部队列实现。
Java 21 虚拟派发还需 `requires merak.dispatch.virtual;`。
应用自己使用 `ServiceLoader<RuntimeBackendProvider>` 时，另外声明
`uses merak.runtime.spi.RuntimeBackendProvider;`；仅调用引擎无需应用自己发现 Provider。

将 Maven 解析得到的全部运行时依赖 JAR 放入模块路径。自动模块不会自动将第三方显式
模块全部加入解析图，因此启动时解析所提供的完整模块路径：

```sh
javac --release 17 --module-path "$MODULE_PATH" -d output \
    src/module-info.java src/example/Main.java
java --module-path "output:$MODULE_PATH" --add-modules ALL-MODULE-PATH \
    --module example.application/example.Main
```

`MODULE_PATH` 是当前应用的实际运行依赖，不能混入测试 JAR、多个版本或其它模块的
`target/classes`。Java 17 不加入虚拟派发模块。使用 Windows 时路径分隔符改为分号。
不需要 `--add-reads`、`--add-opens` 或退回 classpath。

networknt 1.5.3 的模块描述符直接要求 Jackson YAML 模块。核心保留该公开传递依赖，
由 Jackson BOM 对齐版本，同时带入 SnakeYAML；应用无需手工补依赖。Merak 的图、
配置及动作入口仍只接受各自正式 JSON 合同，依赖存在不会自动开放 YAML 输入或远程 schema。

交付驱动 `tools/package_release.py` 会在空公共缓存解压重建之后创建独立命名模块，
分别验证 AKKA、EXECUTOR 的实际 JAR、Provider 模块身份、JSON Schema 正反例以及所有
受支持执行域。EXECUTOR 模块路径同时扫描并断言没有 Akka/Scala。
双 JDK 的限定模块验证不能代替整个 19 阶段矩阵、性能、长稳和独立交付验收。

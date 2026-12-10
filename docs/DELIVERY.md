# 独立多模块交付与复现

当前发布合同为 `io.github.actoragentgraph` 下的 `2.0.0-SNAPSHOT` 多模块制品。
旧 `merak:1.0.0-SNAPSHOT` 聚合坐标、旧源码布局和旧持久格式均不作为当前入口。
本轮完整矩阵、性能、长稳和双JDK独立交付均已按[T18总计划](PLUGGABLE-RUNTIME-EXECUTION-PLAN.md)核验，实际结果见[独立交付摘要](RUNTIME-DELIVERY-RESULTS.json)。全部24项当前候选与最终本地封装另由交付封套固定。历史单JAR数量不混入当前资格。

## 交付内容

交付包含父 POM、BOM，以及核心、两协调后端、虚拟执行和独立外部适配库的 POM、
binary/sources/Javadoc JAR。最低公共版本为 Java 17；虚拟执行及虚拟卸载模块要求 Java 21。
测试合同模块、基准程序及示例用于验证，不作为宿主必须依赖的运行库。
模块依赖与第三方版本见 [依赖说明](../DEPENDENCIES.md)。

完整源码 ZIP 包含生产源码、分层测试、独立消费者、小说示例、公共构建配置、中文文档及
必要验证工具。最终封装固定源码、制品、报告和验收保存点摘要，提供 SHA256SUMS。
原始成功与失败证据本地归档，分发材料不携带 Git 对象、依赖缓存、数据库、私密配置或模型密钥。

## 从源码构建

解压源码包后进入项目目录，设置所选 JDK，再构建正式模块与消费者：

```sh
mvn -s .mvn/settings.xml clean install
bash tools/verify.sh --host-versions
```

Java 21 会启用虚拟执行模块。宿主按需要引用后端及适配器，使用 BOM 对齐本项目版本；
接入示例见 [运行时指南](PLUGGABLE-RUNTIME-GUIDE.md)。仅使用 EXECUTOR 的应用无需引入
Akka/Scala；最终验证会检查实际 classpath 并运行平台、原生异步及 Java 21 虚拟执行。
源码重建不代表已向远程 Maven 仓库发布，当前不执行远程 Maven 发布。

## 正式交付验证

下面的路径变量由执行者指向实际成功的完整矩阵及新输出目录：

```sh
python3 tools/package_release.py --matrix "$EVIDENCE/runtime-matrix" --jdk "$JDK17" \
  --output "$EVIDENCE/release-17"
python3 tools/package_release.py --matrix "$EVIDENCE/runtime-matrix" --jdk "$JDK21" \
  --output "$EVIDENCE/release-21"
python3 tools/finalize_delivery.py --qualified-build "$EVIDENCE/release-21" \
  --checkpoint "$ACCEPTANCE_CHECKPOINT" --output "$EVIDENCE/final-delivery-21"
```

打包器先逐项验证 19 阶段的原报告、完整覆盖率、源码快照和同 JDK 确切制品，再从空公共
缓存解压重建，比较 binary/sources/Javadoc 的字节摘要。默认依赖、宿主版本、SDK 三类
独立消费者必须实际加载重建的 JAR；最小 EXECUTOR 宿主不能含 Akka/Scala 类。
命名模块消费者另以真实 `--module-path` 编译和启动两后端，验证 Provider 模块身份、
JSON Schema 正反例及全部受支持执行域；启动要求见 [模块路径接入](MODULE-PATH.md)。
README 和运行时指南中的代码围栏参与冻结与解压后重验；最终验收文字可更新，执行代码不能漂移。

正式发布还须具备同候选完整性能/长稳报告、公共来源与许可证审查、删除清单和人工职责审查。
工具职责及来源清单由 `tools/audit_tool_migration.py --output <新报告路径>` 核验；
它检查未分类工具、摘要漂移和已退休入口重新出现，不将工具清单一致当成功能验收。
一次构建成功或空缓存重建成功只能证明对应范围。最终逐项状态、原件摘要及未完成边界统一登记
到 [任务清单](TASKS.md) 与进度页，完整退出条件未满足时维持进行中。

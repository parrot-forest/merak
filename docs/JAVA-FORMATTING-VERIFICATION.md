# 全项目Java排版验收

> 历史说明：本页只记录相应旧候选、日期和批次；旧类型、构造器、命令及当时未完成状态均不属于2.0现行用法。当前接入见[运行时指南](PLUGGABLE-RUNTIME-GUIDE.md)，当前资格见[最终验收](RUNTIME-FINAL-ACCEPTANCE.md)。

2026-12-05完成T16-01至T16-05，范围为775个Java来源文件。736个文件产生排版变化，
39个原本已符合当前格式。核心生产/测试642、适配器及消费者/线程程序30、两个示例87、
工具16，使用独立`rg`清单再次对账，没有遗漏。

统一四空格缩进、空格和换行，采用与小说示例相同的格式配置。明确关闭import排序、
未使用import清理、长字符串重排和Javadoc重排；原有无大括号分支和多变量声明保留。
没有对现有代码进行重构、命名修正或全量编码规则整改。

## 不变性验证

实施前保存全部来源原件ZIP和SHA256。JDK词法器逐项校验token种类及原始文本，
775个文件均与基线一致；字符串内部空白、字符、文本块和Unicode转义也参与摘要。
专项反例确认这些内容发生变化时会被识别。第二次格式检查775个文件零变化。
本轮之前尚未提交的功能修改是输入基线，没有被回退或归为排版新增逻辑。

格式化器固定为公开google-java-format 1.24.0的四空格模式，已对照公开校验值，
工具内固定SHA256，JAR不加入Merak运行依赖。格式化器和工具来源摘要见
[正式报告](evidence/java-formatting/report.json)。

## 编译和简单回归

| 层级 | Java17 | Java21 |
|---|---:|---:|
| 核心代表性合同 | 161 | 161 |
| 公共适配模块 | 26 | 35 |
| 独立适配消费者 | 25 | 25 |
| 原独立消费者短套件 | 60 | 60 |
| 小说示例 | 19 | 19 |

全部无失败、错误和跳过。核心生产及全部313个测试来源均重新编译；短套件覆盖
公开API、基础执行、异步、Agent、命名会话、图文档/任务组合和持久预算。
消费者使用本轮安装的核心及模块JAR，测试保留实际JAR来源断言。
tools中的Java程序分别在双JDK编译，持久化探索工程的测试来源也编译通过；
Java21线程比较程序只编译，不运行性能负载。共19个编译/回归阶段全部成功。

上述结果是排版后的短回归，不等于重跑历史4501项完整核心、330项完整消费者、
强杀矩阵、付费供应商、浏览器全流程或性能对照。历史报告与冻结发布包原件保留，
本次来源和证据单独记录；没有在本轮发布或提交代码。

## 后续复用

使用JDK17或更新版本运行格式化器。`FORMATTER_JAR`指向公开版本1.24.0的all-deps
JAR，`JDK17_HOME`和`JDK21_HOME`由宿主提供，`EVIDENCE`指向仓库外证据目录。
输出目录必须不存在。通用工具在Java17编译；直接使用虚拟线程/全线程分配计数的
并发与容量测量工具在Java21编译，不属于Java17运行库的依赖。

```sh
# 默认只检查，不改源码；若有不合规文件则返回非零。
python3 tools/format_java.py --jdk "$JDK17_HOME" --formatter "$FORMATTER_JAR" \
  --output "$EVIDENCE/java-format-check-new"

# 显式写入，同时先保存全部原件；token变化或失败会恢复本批来源。
python3 tools/format_java.py --jdk "$JDK17_HOME" --formatter "$FORMATTER_JAR" \
  --output "$EVIDENCE/java-format-apply-new" --write

# 双JDK编译及短回归，使用各自独立核心/消费者/示例构建目录。
python3 tools/verify_java_formatting.py --output "$EVIDENCE/java-format-regression-new" \
  --jdk17 "$JDK17_HOME" --jdk21 "$JDK21_HOME" --repository "$HOME/.m2/repository"
```

原始来源、日志与报告本地归档；仓库内摘要绑定来源及原件校验值。
执行范围和任务定义见[正式计划](JAVA-FORMATTING-PLAN.md)。

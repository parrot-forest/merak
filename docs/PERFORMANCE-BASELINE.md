# 优化前性能基线

> 历史说明：本页只记录相应旧候选、日期和批次；旧类型、构造器、命令及当时未完成状态均不属于2.0现行用法。当前接入见[运行时指南](PLUGGABLE-RUNTIME-GUIDE.md)，当前资格见[最终验收](RUNTIME-FINAL-ACCEPTANCE.md)。

候选主源码：`f7dd96b`，源码与制品摘要见 `evidence/baseline-initial`。测量工具为 `tools/PerformanceBaseline.java`，原始4500个串行延迟及15组聚合在 `evidence/performance-initial/report.json`。测量完成后才新增测试，不混入后续运行时修改。

## 方法与限制

OpenJDK21、macOS arm64，本机CPU数/最大堆记录在JSON。固定 `-Xms256m -Xmx512m`、4 worker、4096队列、128活动Job。每图8节点，分别为普通链、8独立节点、策略桥接链；每个fixture预热200次，重复5组，每组串行300次，另以32并发提交10批测吞吐。每次检查成功、节点数及关键结果，关闭引擎。

端到端计时包含提交、编译适配、Actor物化、排队、任务、结果发布和Future等待。无网络或业务I/O，不代表生产请求容量。策略链通过代码图混入原策略子类，用同一引擎；11节点策略Dag正确性由独立回归固定，后续还需扩展规模和Dag编译基准。

ThreadMXBean记录所有边界可见线程分配差额，15组消失线程均为0；新生线程累积量计入，但仍可能漏掉边界之间创建又退出的线程。堆前后差只作为资源线索，不能当分配量或泄漏结论。采样线程数及运行结束active/queue也保存；尚未跑生产持续负载或多JVM统计。

## 结果

下表为5组指标的中位数，延迟单位微秒，分配单位字节/Job。

| fixture | p50 | p95 | p99 | 串行Job/s | 32并发Job/s | 分配 |
|---|---:|---:|---:|---:|---:|---:|
| 普通链 | 272.3 | 356.4 | 688.0 | 3593 | 10830 | 112717 |
| 普通宽图 | 150.3 | 221.3 | 303.5 | 6223 | 14052 | 78335 |
| 策略链 | 231.4 | 282.8 | 448.0 | 4195 | 14696 | 151265 |

普通链p50组间范围245.0–429.8微秒、p95范围320.7–1076.5微秒，首组JIT/调度噪声明显；宽图p50范围131.2–158.3微秒；策略链202.4–253.6微秒。fixture按固定顺序运行，不能拿策略链比普通链更快宣称适配零成本。分配组间较稳定：链112319–115397，宽图78263–78491，策略链150846–151560。

## 后续优化裁定

已追加第二个独立批次 `evidence/performance-full-baseline/report.json`，同一运行主源码、四类fixture共6000个串行样本，增加8节点策略Dag实际编译入口。四类p50中位数分别295.5、160.7、241.0、199.6微秒，分配分别113772、78728、151284、146849字节/Job；原始20组结果均保留。策略Dag只有6个业务策略节点及2个系统起止节点，因此不能用它与8个业务策略的链直接比较性能优劣。串行测量复用定义，每次submit仍经过编译；并发测量每次创建独立可变Dag，避免跨运行共享节点。优化前后优先使用这一完整批次。

首先修正确性，然后比较同fixture、同工具、同JDK/堆/资源配置的前后结果。结构优化优先减少策略桥接转换、祖先重复遍历、无谓全量Actor物化；不靠共享可变容器降低分配。

性能容差是复查触发条件：中位吞吐下降超过25%、p95上升超过35%、分配增加超过10%触发调查；这些是考虑已测噪声后的工程阈值，不是统计显著性结论。触发后至少以3个新JVM、对调fixture顺序复测并解释，不能删除最差样本。新增合法检查成本必须单列，不能直接称无退化。最终T10-03/T10-04仍需大图、长时资源与端到端场景验证，此处不提前关闭。

## 复现

先构建库和runtime classpath，再运行JDK17或21的source-file工具，输出目录须不存在：

```sh
mvn -s .mvn/settings.xml clean install
mvn -s .mvn/settings.xml dependency:build-classpath -Dmdep.includeScope=runtime -Dmdep.outputFile=target/runtime-classpath.txt
java -Xms256m -Xmx512m -cp "target/classes:$(cat target/runtime-classpath.txt)" tools/PerformanceBaseline.java docs/evidence/performance-new
```

日志实现为测量环境提供；宿主仍自行选择日志后端。原始数据不覆写，后续每次新建批次。

M0最终对照见`docs/CURRENT-OPTIMIZATION-REPORT.md`及`evidence/optimization-comparison-final`。工具已补充Java线程CPU、GC计数/耗时和fixture结束后请求GC的整个JVM活堆近似；计时循环内不强制GC。`capture_performance.py`固定候选JAR、工具摘要和3个新JVM的轮换顺序，`compare_performance.py`核验环境/原始摘要并使用本文既定阈值。原初版与途中触发报告保留，不能将本地八节点fixture外推为生产容量。

# 统一引擎测试说明

所有测试使用同一个 `merak.MerakEngine` 和同一套任务模型。旧 ActorExecutor 的直接测试已迁移为统一入口的行为回归，没有保留第二个运行时来通过旧测试。

当前v7 C22完整功能门禁：双JDK各4494库测试、默认/宿主各330真实JAR消费者，
同build覆盖率行均96.37%、分支JDK17为80.14%/JDK21为80.10%，305类1509JUnit方法无漏跑。
完整串联Agent12及混合组合8进入全部消费者。`audit_final_evolution_regression.py`
核当前生产/库测试、原class/exec/XML、sources逐Java字节及原85%/75%门槛；
`audit_evolution_acceptance.py`另核逐需求语义映射。两层不能互相替代。
当前同候选正式成本及真实10000/2000后另计时3600.081秒长稳已通过C23，
独立源码clean构建及默认/宿主各330和C24交付审计均通过，149项全部已验证。
唯一最终制品与原始证据见最终交付清单；下面较早测试数是历史限定证据。

| 领域 | 覆盖内容 |
|---|---|
| 融合行为 | 普通 Task 与策略子类在一个图和一个流水线中混用，JSON 工厂返回策略子类 |
| 策略执行 | 原 11 节点多分支流水线经统一工作线程池执行，类型化输入、默认槽、祖先结果和结束节点结果 |
| 自定义扩展 | DSL、调度器、TaskNode 只负责构图，编译失败、未知依赖和不支持的动态扩展明确报错 |
| 任务生命周期 | 同一策略经代码图与策略 Dag 提交，验证、pre / execute / post、跳过及各阶段异常、suppressed 原因完全一致 |
| 图校验 | 空图、循环、未知/重复依赖、稀疏标识、多根多终点、深图 |
| 数据契约 | 参数提交快照、命名及默认槽、输出与结果分离、流水线共享、确定性合并 |
| 并发 | 250 次参数化并发，四调用线程各提交 100 次的多轮运行，任务实例与引擎隔离 |
| 超时取消 | 普通任务和策略节点共用中断机制，运行/排队/立即取消、取消竞态、2000 次立即取消 |
| 工作登记 | 登记和取消互斥，迟到任务拒绝，取消 Future 时从队列移除 |
| 生命周期 | 关闭取消、重复关闭、回调关闭、调用线程中断、工作线程释放、队列及 Job 上限；同一 Job 通过三种等待方式连续复用 300 次 |
| 独立接入 | 单独 Maven 工程只引用产出 JAR，运行混合 JSON 图和策略 Dag |
| 文档示例 | 直接提取README全部五个Java围栏，使用JDK编译器编译并运行；不维护第二份示例字符串 |
| 诊断指标 | 实际四终态及编译失败计数、排队/执行/编译时间、回调异常、MDC全量恢复、日志32条预算及payload不渲染 |
| 优化资源 | 2000后继的延迟Actor物化、取消归零、100根宽图公平性、启动部分失败、executor入队后Error及关闭交接 |
| 宿主共存 | JDK17/21分别运行默认依赖和host-versions的Jackson/SLF4J/Guava/commons组合，保留实际依赖树 |
| 持久运行 | 公开submitDurable/suspend/resume、已提交视图/派发/事件栅栏、准备close/迟到回调、claim前后失败及正常关闭落盘 |
| 任务事务状态 | 原owner共享CAS、提交确认/查询隔离、动态子项并发及跨run隔离、暂停恢复、旧owner/取消/暂停拒绝、坏帧先于claim；Agent预算显式预留/未知/实际超报JDBC往返 |
| 真实强杀 | 原引擎28种JDBC事务前后子JVM强杀及5次嵌套重复；首次原子提交、动态树、接管/取消/期限和未知写不重放，详见docs/DURABLE-CRASH-TESTS.md |
| 运行时结构 | 四模式未知任务组合、未来七操作/区域/输入原子变更、自身重写、代际/owner围栏、hold/region、claim/revoke竞争及SDK真实停止证明 |
| Agent新计划 | 实际搜索结果再生成验证子图、未来区域替换、反馈模型再新尾段；逐实际工具授权/审批、共享预算、取消/暂停/真正强杀及归档退休 |
| 架构约束 | 重复引擎、重复 API 包和旧 Actor 调度器不可加载；消费者直接检查 JAR 条目；迁移清单覆盖保留及合并项 |

## 运行

要求 Maven 本身使用 JDK 17 或以上。执行：

```sh
mvn -s .mvn/settings.xml clean verify
MERAK_MAVEN_REPOSITORY=/tmp/merak-m2 bash tools/verify.sh
MERAK_MAVEN_REPOSITORY=/tmp/merak-m2 bash tools/verify.sh --offline
MERAK_MAVEN_REPOSITORY=/tmp/merak-m2 bash tools/verify.sh --offline --host-versions
```

脚本先执行库的 clean install，再在独立消费者 POM 中执行 clean verify。依赖与插件只从 Maven Central 获取。测试由 JUnit 5 自动发现，无手工套件过滤和跳过项。覆盖率门槛保持行 85%、分支 75%，未通过排除旧源码来掩盖融合后的覆盖变化。

报告位置：

- `target/surefire-reports`：库测试 XML、文本与预期失败场景日志。
- `target/site/jacoco/index.html`：完整覆盖率报告。
- `examples/consumer/target/surefire-reports`：独立 JAR 接入测试。
- [VERIFICATION.md](VERIFICATION.md)：本轮实测记录。

测试验证功能、并发和生命周期，不是吞吐基准或形式化并发证明。忽略中断的用户代码仍可能继续执行，取消不撤销已经发生的业务副作用。

CLI回归脚本和证据采集器使用`target/merak-verification`中的批次/JDK独立目录，避免编辑器Java自动编译覆盖共享`target/classes`。`merak.build.directory`只覆盖当前Maven调用，不更改用户编辑器配置；普通Maven默认仍为target。`coordinator-extraction-full`保留真实class ID不匹配失败，隔离输出后的v2覆盖率门槛与全部回归通过。隔离构建的具体产物路径写入各批summary.json。

`tools/capture_tests.py`先清理旧构建XML，再运行本次选择；全部请求的测试必须实际出现于原始报告，缺少任何一项、零测试、失败/错误/跳过均判为不成功，即使Maven返回0。`test-selection-negative`保留“请求不存在测试但Maven成功”的真实反例，本脚本按合同返回失败。`capture_baseline.py`执行双JDK、完整覆盖率、sources/Javadoc及独立消费者，并可加`--consumer-profile host-versions`记录第二组宿主验证。

不将历史各批测试数相加。默认全量没有排除目录或降低覆盖率，源码/制品/原始报告摘要与每个批次绑定；有意的反例批次和修复途中失败均保留。最新有效候选由`docs/TASKS.md`的明确任务裁定记录确定。

## 分层回归与最终资格验证

局部修复先运行所涉类和相关合同，通过后再集成；纯文档/跟踪修改运行对应工具校验。
运行时所有权、跨模块API、公共依赖升级或积累较大改动后，执行一次完整库回归、原覆盖率
门禁、默认/宿主两组实际JAR消费者及双JDK。失败后先定向修复和复验，再按实际影响决定
是否重做整轮；不为每个小改动重复全量。

`tools/RuntimeQualification.java`从固定真实JAR独立运行，包含noop、blocking、async、
deep128、wide64、diamond、strategy、generated、FanOut、Loop、Agent与真实JDBC恢复。
benchmark保留逐次延迟及p50/p95/p99、串行/并发吞吐和分配量；它是本机参考，不是生产容量。
`capture_performance.py`及`compare_performance.py`保留旧四形状的多新JVM前后对照，
复查阈值为吞吐下降25%、p95上升35%或分配量上升10%，不得删除最差样本。

soak模式先预热，独立计量10000短运行及2000取消，再执行真实3600秒持续负载。
同一持久等待每分钟暂停/恢复、旧句柄围栏、outbox ACK/清理贯穿测试。
每批及每5分钟保存同进程GC直方图；静默队列/许可/外部登记回到明确基线，保留一个
有意存活的持久等待。预先容差为GC后堆增长32MiB、Future256、ActorCell64、句柄16、
元数据1024；关闭后Merak线程必须为0。参数不足的5秒烟测只能证明工具可运行。

`capture_qualification.py --help`列出固定候选、源码摘要、依赖classpath和JDK参数。
候选与当前生产源码及两份POM不一致即拒绝，报告保留编译/运行原件和所有摘要。
生产代码后续改变时需重新固定候选并评估相关证据，不能沿用旧JAR冒称新实现已验。

可观测性口径与专项边界见[OBSERVABILITY](docs/OBSERVABILITY.md)，依赖审查说明见
[DEPENDENCIES](DEPENDENCIES.md)。最终长稳/性能结果以TASKS中实际报告为准。

动态子图专项包括FanOutIntegrationTest、FanOutCompositionTest、LoopIntegrationTest、
LoopStateTest和LoopContractTest。loop-runtime-full-v2双JDK各716库+26默认消费者+
26宿主消费者零失败/错误/跳过，包含真正0/1/N轮、carry隔离、单worker单Actor、
并发窗口、父取消/超时/旧轮次、跨重试单调预算、精确历史字节和组合图；独立JAR
代码/JSON各执行0/1/9轮。该批验证当前候选，不代替Agent、持久恢复或最终长稳。

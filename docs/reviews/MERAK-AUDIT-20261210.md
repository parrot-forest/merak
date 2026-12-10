# Merak 任务与代码全面审核

审核日期：2026-12-10（Asia/Shanghai）。对象：`<local-workspace>/work/merak` 当前工作区，基准提交 `36b3f64`。当前模块迁移包含大量未提交及未跟踪文件，本审核以实际工作区及来源摘要为准。

**结论：发现 4 项需要修正的问题，其中 1 项 P1、3 项 P2；本轮完整核心回归另出现 1 项 JDBC 并发初始化错误。现阶段不应把“203 项已验证”解读为当前代码没有待处理缺陷。**

本次增加审核报告及仓库外复现材料，未修改生产代码、原测试或任务状态，未覆盖原验收结论及历史失败。

## 1. [P1] 外部调用发起后，取消登记失败会丢失实际完成与用量结算

位置：[GatewayModelClient.java:23](<local-workspace>/work/merak/adapters/model-api/src/main/java/merak/model/GatewayModelClient.java:23)。同样的顺序出现在 [GatewayToolClient.java:23](<local-workspace>/work/merak/adapters/model-api/src/main/java/merak/model/GatewayToolClient.java:23) 和 [ExternalTask.java:39](<local-workspace>/work/merak/adapters/model-api/src/main/java/merak/model/ExternalTask.java:39)。关联任务：T14-04、T18-08、T18-19。

三个桥接器都先执行 `execute()`，随后登记 `onCancellation()`，最后才订阅 `settled()` 和 `completion()`。若请求已经发起，而登记时尝试已经取消或取消登记额度耗尽，登记会抛出异常，后续订阅完全不会执行。已经发起的操作没有收到取消请求，真实响应也无法返回原结算链。

两种触发均已在真实 AKKA 和 EXECUTOR 引擎、当前同来源实际 JAR 上复现：

| 触发 | 运行终态 | 外部 cancel 调用 | completion 订阅 | 实际返回用量 | 账本 spentTokens | 遗留额度 |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| 请求发起与取消登记之间取消 | CANCELLED | 0 | 0 | 7 输入 + 4 输出 | 0 | model inFlight=1、uncertain=1 |
| 取消登记容量已满 | FAILED | 0 | 0 | 7 输入 + 4 输出 | 0 | model inFlight=1、uncertain=1 |

实际响应及 settled 均已完成后，上述状态仍不收口，预留 8192 tokens 及费用额度仍在。取消场景以屏障模拟线程在调用返回边界被抢占；容量场景的网关立即返回，不依赖阻塞式 ExternalClient。容量场景在进入桥接器前占满合法取消登记额度。

建议：把取消通知义务的准入放在外部效果之前；处理“取消先发生、句柄后取得”的交错。外部效果一旦开始，任何登记异常均必须保留真实完成及结算通道，不能通过提前释放额度掩盖未结束的调用。对三个桥接器补充登记拒绝及取消边界回归，直接断言实际用量、取消请求与最终资源排空。

复现：[源码与日志](<local-workspace>/merak-archives/review-20261210/probes)。`GatewayRaceProbe.java`、`GatewayCapacityProbe.java` 及各自的 AKKA/EXECUTOR 日志。首版容量 1 的夹具在模型发起前即被拒绝，原失败单独保留；正式复现采用容量 16，并在桥接器入口占满余量。

## 2. [P2] 小说任务首次保存失败后，仍运行的模型调用失去项目句柄

位置：[NovelService.java:130](<local-workspace>/work/merak/examples/novelist/src/main/java/merak/examples/novelist/NovelService.java:130)。关联任务：T15-04、T15-05、T18-19。

`action()` 已经通过 `workflow.write/interview` 提交任务，随后先保存项目，再登记完成回调。若首次保存因磁盘满、权限或文件系统错误失败，catch 会将 `project.handle` 清空，却没有取消已提交任务，也没有为其安装完成回调。

隔离临时目录中注入实际 `FileSystemException` 后，观测到 `project_status=failed`、`project_handle=null`，同时 `engine_active_jobs=1`、`model_issued=true`、`cancel_calls=0`。页面取消入口依赖该句柄，因此无法停止此调用；再次发起协作还可能产生重叠模型调用及额外费用。即使随后磁盘恢复，正常完成回调也尚未登记。

建议：明确任务提交前的持久准备和提交后的补偿路径；任务一旦提交即保留完成跟踪。首次保存失败时请求取消并跟踪实际结束，完成清理前保留可取消句柄，后续保存异常也应保留原始失败信息。

复现：[SaveFailureProbe.java](<local-workspace>/merak-archives/review-20261210/probes/SaveFailureProbe.java)、[日志](<local-workspace>/merak-archives/review-20261210/probes/SaveFailureProbe.log)。未调用真实模型。

## 3. [P2] CI 报告上传仍使用旧目录，当前测试与覆盖率证据不会被收集

位置：[build.yml:16](<local-workspace>/work/merak/.github/workflows/build.yml:16)，参照 [verify.sh:16](<local-workspace>/work/merak/tools/verify.sh:16)。关联任务：T18-20、T18-23。

`verify.sh` 使用 `target-verification-script-<pid>-<timestamp>` 作为每模块构建目录，原始 Maven 日志默认写入 `mktemp`。工作流却只上传根 `target/surefire-reports`、`target/site/jacoco` 和消费者旧 `target/surefire-reports`，这些路径与当前输出无对应关系。当前覆盖率目录还已经改为 conformance 模块的 `coverage`。此外，上传步骤缺少 `if: always()`，构建失败时直接跳过，恰好无法保存最需要的失败原件。

建议：在 CI 固定独立日志目录，匹配各模块实际构建目录中的 surefire-reports、coverage 及日志；失败时也执行上传，并把未找到预期报告视为明确错误。本项通过工作流及脚本对照确认，本轮未触发远程 GitHub Actions。

## 4. [P2] 权威任务清单的“当前状态”与条目及进度页相互矛盾

位置：[TASKS.md:15](<local-workspace>/work/merak/docs/TASKS.md:15)、[current.json:4](<local-workspace>/work/merak/docs/progress/current.json:4)，另见 [TODO-MASTER.md:17](<local-workspace>/work/merak/docs/TODO-MASTER.md:17)。关联任务：T18-24。

任务条目及进度工具返回 203 项全部已验证，进度页声明全目标完成；但 TASKS 开头仍自称“当前”，写着 190 已验证 / 9 待验证 / 4 进行中、v13 准备复验、交付未完成，并列出已完成的矩阵和交付为“真正剩余”。TODO-MASTER 仍写当前剩余 4–17 工程人日。它们没有被标为历史快照，与文档声称的唯一状态来源冲突。

本次实际运行 `progress_tracker.py --root . check` 仍返回 warnings=[]。工具校验的是编号任务的结构、状态及镜像，不能证明前言和叙述中的当前状态正确，也不能据此证明“93 份文档全部通过”的语义结论。

建议：生成或统一维护唯一当前摘要；把旧候选数字和剩余工作移到明确的历史区域。新增缺陷应形成新的跟踪记录或重新验收相关任务，保留原验收的候选及日期边界，避免覆盖历史原件。

## 审核范围与已核实事实

| 范围 | 本次检查方式 | 结论及边界 |
| --- | --- | --- |
| 203 项任务及 T18 全部 24 项 | 任务解析、依赖及计划镜像校验，阅读当前/历史验收边界 | 结构校验通过；当前叙述存在第 4 项矛盾 |
| 当前模块、生产/测试/POM | 与 v13 source-manifest 逐文件核对 | 构建输入一致；README 等仅验收文字变化，代码块一致 |
| 845 个 Java 文件及 430 个生产类型 | 文件范围核对、架构检查；重点人工审读共享控制、两后端、派发、取消、预算、存储和外部桥接 | 架构检查通过；未声称逐行人工审读全部 845 文件 |
| 图编译、四模式演进、Agent、持久恢复 | 当前完整核心套件及归档完整矩阵证据审计 | 当前复测出现 JDBC 初始化错误，见下文 |
| SDK 与小说示例 | 审读三框架低层网关、外部调度器、桥接、项目保存、HTTP 与工具边界；实际 JAR 隔离探针 | 第 1、2 项已复现 |
| 性能与长稳 | 核对现行报告、原件绑定及机械审计；未重新采集性能或一小时负载 | 18 格 AUTO 均未达推广，保留 Actor 默认及 conservative-auto-1 的结论合理 |
| 独立交付、依赖与许可 | 归档同候选双 JDK 重建及机械审计 | 本轮未进行新的空缓存双 JDK 重建或在线漏洞查询 |
| CI 与文档 | 工作流、验证脚本、任务摘要及当前接入说明对照 | 第 3、4 项需要修正 |

当前构建输入一致性证明：[source-binding.json](<local-workspace>/merak-archives/review-20261210/source-binding.json)。完整矩阵原报告 SHA256：`0acee1fbc6c61d10e5f90a20b649c1cb9f5a07f6979fcf3d5c02937859e118e9`。归档矩阵的通过仅证明其已执行用例；本次补充探针发现了原测试未覆盖的调用边界。

## 本轮完整回归出现的 JDBC 错误

失败方法：[JdbcRunStoreTest.java:1061](<local-workspace>/work/merak/modules/runtime-conformance/src/test/java/merak/store/JdbcRunStoreTest.java:1061) 的 `concurrentInitializationOfOneDatabaseKeepsOneConsistentSchema`。实际异常链为 `ExecutionException → AssertionError: Bootstrap diagnostics: [] → RunStoreException: UNAVAILABLE`，生产异常位置为 [JdbcRunStore.java:109](<local-workspace>/work/merak/modules/runtime-core/src/main/java/merak/store/JdbcRunStore.java:109)。

随后额外执行 200 次原测试方法，以及 200 轮、1600 次带 JDBC 语句诊断的隔离初始化，均未重现失败。诊断探针中的版本头 INSERT 唯一键冲突被实现正常处理，不能把它认定为原失败原因。原失败的底层 SQLState 未写入 JUnit 错误文本，当前无法证明是哪个 JDBC 操作发生竞态，也不能归因于某个协调后端或虚拟执行域。

处理要求：保留完整失败 XML/日志，补足安全 SQLState/操作阶段诊断后调查；不得用后续定向通过覆盖本次全量失败。关联任务：T18-10、T18-18、T18-20、T18-23。本项属于已观测但根因未定的回归阻断，与前述 4 项已定位问题分开记录。

## 后续处理顺序

1. 修复第 1 项，补三个桥接器的取消/登记拒绝/迟到完成与资源排空断言。
2. 处理 JDBC 并发初始化失败的诊断与根因，完成受影响存储及恢复回归。
3. 修复小说首次保存失败后的任务补偿与跟踪，验证模型调用可取消且不重叠。
4. 修正 CI 原件收集及任务当前摘要，并核对相关验收状态。
5. 运行受影响回归，再按生产改动重新冻结候选及执行必需资格，保留本次与原有成功/失败原件。

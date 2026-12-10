# 测试与验收

当前代码采用共享内核、AKKA/EXECUTOR 两种协调后端，以及平台、原生异步、受限虚拟三种执行域。
功能、性能、长稳和独立交付分别验收。完整任务及实际状态以 `docs/TASKS.md` 为准；
本说明中的可执行命令不表示对应最终批次已经通过。

## 日常回归

Java 17 是正式公共 API 的最低版本；虚拟执行实现及其测试使用 Java 21。
聚合构建和独立消费者可以使用：

```sh
bash tools/verify.sh --host-versions
```

本命令执行正式模块、普通消费者及三框架 SDK 消费者。适配消费者在 Java 17 覆盖两后端的
平台/原生异步，在 Java 21 增加受限虚拟执行；全部框架均使用本地 SDK 替身，不调用付费模型。
外部同步 SDK 通过独立的有界卸载器执行，不能将其阻塞时间视为协调后端的等待线程。

需要可审计原件时使用 `capture_tests.py`。输出必须位于仓库外的新目录，禁止复用旧输出：

```sh
python3 tools/capture_tests.py --jdk "$JDK17" --output "$EVIDENCE/core" \
  --module conformance --full --test-backend AKKA --test-execution PLATFORM --forks 4 --timeout 5400
python3 tools/capture_tests.py --jdk "$JDK21" --output "$EVIDENCE/sdk" \
  --module adapter-consumer --full --timeout 1800
```

定向回归使用 `--test 'ClassName,OtherTest#method'`。不存在的类或方法、零测试、失败、错误、
跳过、源码变化、缺失/损坏/串写 XML 均判失败。每批独立构建目录和临时目录，强杀子 JVM
继承相同的后端和执行域。消费者必须实际加载该批构建的确切 JAR，不能使用仓库 classes 替代。
定向回归显式跳过完整覆盖率门禁，因此不能据此授予完整核心资格。

## 冻结完整矩阵

```sh
JAVA_TOOL_OPTIONS="-Xms128m -Xmx1024m" python3 tools/qualify_runtime_matrix.py --jdk17 "$JDK17" --jdk21 "$JDK21" \
  --output "$EVIDENCE/runtime-matrix" --forks 4 --timeout 5400
```

该入口冻结完整源码，串行运行 19 阶段：10 个完整核心配置、两 JDK 各自的普通消费者、
公共适配模块、独立 SDK 消费者、小说示例，以及 Java 21 虚拟派发模块。
共同业务来源切换后端和执行域；借入平台池、物理队列和线程局部量等平台资源机制测试
明确保留平台执行。它们不能用来声称已经验证同一机制的虚拟实现。

核心完整测试保留真实强杀、竞争、持久存储错误和全部用例期限，逐次保存 JaCoCo 执行数据
及聚合 XML；行覆盖率至少 85%、分支至少 75%。同 JDK 阶段的实际 binary/sources/Javadoc
摘要必须一致。阶段失败后保留所有原件；修复后冻结新候选，不覆盖或拼接失败阶段。

## 性能及长稳

测量前须通过同来源的完整功能合同。`docs/RUNTIME-EXPERIMENT-PROTOCOL.md` 固定负载、
资源公平性、原始延迟和收益门槛。`runtime_experiment.py` 审计多 JAR 候选、同功能比较和
原始样本关联；简单 Future DAG 只是参考对象，不具备完整 Agent/动态图/持久恢复合同。

```sh
python3 tools/capture_qualification.py --candidate-build "$FULL_CORE_BATCH" \
  --classpath "$PUBLIC_CLASSPATH" --jdk "$JDK21" --backend EXECUTOR --execution VIRTUAL \
  --runner evolution --mode soak --seconds 3600 --short-runs 10000 --cancellations 2000 \
  --output "$EVIDENCE/executor-soak"
python3 tools/audit_runtime_qualification.py --batch "$EVIDENCE/executor-soak" \
  --matrix "$EVIDENCE/runtime-matrix" --output "$EVIDENCE/executor-soak-audit"
```

成本、并发和容量采集使用同一完整矩阵的实际模块 JAR。先导出公共 classpath，避免混入旧项目 JAR：

```sh
python3 tools/export_runtime_dependencies.py --batch "$FULL_CORE_BATCH" \
  --output "$EVIDENCE/public-classpath.txt"
python3 tools/qualify_runtime_cost_matrix.py --matrix "$EVIDENCE/runtime-matrix" \
  --jdk "$JDK21" --classpath "$EVIDENCE/public-classpath.txt" --output "$EVIDENCE/cost-matrix"
python3 tools/capture_runtime_load.py --candidate-build "$FULL_CORE_BATCH" \
  --matrix "$EVIDENCE/runtime-matrix" --classpath "$EVIDENCE/public-classpath.txt" \
  --jdk "$JDK21" --backend EXECUTOR --execution PLATFORM --workload concurrency \
  --forks 3 --output "$EVIDENCE/executor-concurrency"
python3 tools/capture_runtime_load.py --candidate-build "$FULL_CORE_BATCH" \
  --matrix "$EVIDENCE/runtime-matrix" --classpath "$EVIDENCE/public-classpath.txt" \
  --jdk "$JDK21" --backend EXECUTOR --execution PLATFORM --workload capacity \
  --forks 3 --output "$EVIDENCE/executor-capacity"
python3 tools/audit_load_samples.py "$EVIDENCE/executor-concurrency" \
  --output "$EVIDENCE/executor-concurrency-audit.json"
```

正式限定决策与突发/公平性入口：

```sh
python3 tools/qualify_runtime_decisions.py --matrix "$EVIDENCE/runtime-matrix" \
  --jdk "$JDK21" --classpath "$EVIDENCE/public-classpath.txt" --output "$EVIDENCE/runtime-decisions"
python3 tools/capture_runtime_load.py --candidate-build "$FULL_CORE_BATCH" \
  --matrix "$EVIDENCE/runtime-matrix" --classpath "$EVIDENCE/public-classpath.txt" \
  --jdk "$JDK21" --backend EXECUTOR --execution PLATFORM --workload burst \
  --forks 3 --output "$EVIDENCE/executor-burst"
python3 tools/capture_runtime_load.py --candidate-build "$FULL_CORE_BATCH" \
  --matrix "$EVIDENCE/runtime-matrix" --classpath "$EVIDENCE/public-classpath.txt" \
  --jdk "$JDK21" --backend EXECUTOR --execution PLATFORM --workload fairness \
  --duration-millis 10000 --forks 3 --output "$EVIDENCE/executor-fairness"
python3 tools/audit_runtime_load_boundaries.py "$EVIDENCE/executor-fairness" \
  --output "$EVIDENCE/executor-fairness-audit.json"
```

限定决策覆盖两批 × 六配置 × 五个新 JVM，共 60 阶段；每 JVM 六类负载各真实至少10秒。
保留全部慢值，逐件检查原始分位数与资源，再调用同合同裁定器，绝不据结果自动改变默认后端。
公平性单独隔离协调承载，不能将它用于证明某种业务执行域更快。

成本矩阵串行运行六配置 × 两负载 × 三个新 JVM，共 36 阶段及 12 格审计。
并发负载每 JVM 包含闭环及开放到达，容量按独立任务和宽图分别测量。
普通 Future、平台阻塞池及虚拟阻塞实现是简化参考，不具有完整 Agent/恢复合同。
`--smoke`、JFR 或高频控制流采样仅授予诊断范围，不能替代正式吞吐结果。
AUTO 决策仍要求两个批次，每批每决策格至少五个新 JVM、每格至少 10 秒；
上面的三 JVM 完整矩阵不等于 AUTO 推广资格。

两后端分别真实运行至少 60 分钟，持续覆盖普通任务、Agent、四模式图演进、审批、取消和
持久接管；不得只在预热包含这些场景。审计核对运行数量、原始操作日志、各模式接管、
对象直方图、存活堆、控制单元和执行器载体、最终排空及关闭线程。
`--allow-incomplete` 只能审计冒烟，绝不授予正式长稳资格。

性能、诊断、长稳串行执行，避免争用机器。15 秒原期限保持；第 12 秒保存待完成操作的线程堆栈，
再次通过不能代替历史超时的根因证明。若未达到预定收益，应保留 Actor 默认及保守 AUTO，按实测报告。

## 独立交付

```sh
python3 tools/package_release.py --matrix "$EVIDENCE/runtime-matrix" --jdk "$JDK17" \
  --output "$EVIDENCE/release-17"
python3 tools/package_release.py --matrix "$EVIDENCE/runtime-matrix" --jdk "$JDK21" \
  --output "$EVIDENCE/release-21"
python3 tools/finalize_delivery.py --qualified-build "$EVIDENCE/release-21" \
  --checkpoint "$ACCEPTANCE_CHECKPOINT" --output "$EVIDENCE/final-delivery-21"
```

正式制品包含公共父 POM、BOM、各模块 POM、binary/sources/Javadoc 及项目源码 ZIP。
打包器要求完整矩阵成功，再使用空公共依赖仓库解压重建，比较确切制品摘要，并运行普通、
宿主依赖版本、SDK 三类独立消费者。另生成最小 EXECUTOR 宿主，扫描其实际 classpath
无 Akka/Scala 类，真实启动两种或三种执行域并核对业务结果。独立重建不等于远程发布。

## 工具与删除审计

```sh
python3 -m unittest discover -s tools -p 'test_*.py'
python3 tools/check_runtime_architecture.py --output "$EVIDENCE/architecture.json"
python3 tools/progress_tracker.py --root . check
```

`docs/RUNTIME-CLEANUP-CONTRACT.json` 逐项列出被直接替换的接口、配置与持久格式。
人工职责审查须绑定当前源码和成功报告；字符串无命中不能代替行为验收。

旧单 JAR、旧源码目录和旧持久格式的专用采集/审计脚本及其测试已连同 SHA256 原件本地归档，
替代入口和未完成边界记录在 `docs/RUNTIME-TOOL-MIGRATION.json`。归档不减少正式功能、
成本、原始样本、超时调查或交付门槛；历史文档中的原命令仅用于解释历史报告。


完整矩阵的测试JVM显式限制为初始128MiB、最大1GiB，父Maven与强杀子JVM继承同一设置；
四fork、全部参数及各用例原期限不变。该设置不改变生产运行时配置。
原未固定堆的v12失败、磁盘耗尽及不完整诊断原件保留，不据局部通过恢复完整资格。

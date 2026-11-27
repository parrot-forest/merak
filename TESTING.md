# 统一引擎测试说明

所有测试使用同一个 `merak.MerakEngine` 和同一套任务模型。旧 ActorExecutor 的直接测试已迁移为统一入口的行为回归，没有保留第二个运行时来通过旧测试。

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
| 架构约束 | 重复引擎、重复 API 包和旧 Actor 调度器不可加载；消费者直接检查 JAR 条目；迁移清单覆盖保留及合并项 |

## 运行

要求 Maven 本身使用 JDK 17 或以上。执行：

```sh
mvn -s .mvn/settings.xml clean verify
MERAK_MAVEN_REPOSITORY=/tmp/merak-m2 bash tools/verify.sh
MERAK_MAVEN_REPOSITORY=/tmp/merak-m2 bash tools/verify.sh --offline
```

脚本先执行库的 clean install，再在独立消费者 POM 中执行 clean verify。依赖与插件只从 Maven Central 获取。测试由 JUnit 5 自动发现，无手工套件过滤和跳过项。覆盖率门槛保持行 85%、分支 75%，未通过排除旧源码来掩盖融合后的覆盖变化。

报告位置：

- `target/surefire-reports`：库测试 XML、文本与预期失败场景日志。
- `target/site/jacoco/index.html`：完整覆盖率报告。
- `examples/consumer/target/surefire-reports`：独立 JAR 接入测试。
- [VERIFICATION.md](VERIFICATION.md)：本轮实测记录。

测试验证功能、并发和生命周期，不是吞吐基准或形式化并发证明。忽略中断的用户代码仍可能继续执行，取消不撤销已经发生的业务副作用。

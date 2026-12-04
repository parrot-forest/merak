# 验证范围更正记录

原始报告保留不可变；本文件记录事后核对发现的证据范围问题，不改写旧日志或成功标记。

## 不存在的Maven消费者profile

2026-11-29复核发现`agent-authorization-events-full`使用了`host-dependencies`，而消费者POM
的实际profile名是`host-versions`。Maven仅警告该profile不存在并退出0；旧采集脚本没有
验证profile存在，因此report.json的success=true不足以证明宿主依赖版本兼容性。

该批JDK17/21各887项主库测试和38项默认消费者测试的原始报告仍有效。标成
consumer-host-dependencies的另外38项实际是重复默认依赖测试，不能作为升级
Jackson/SLF4J后的宿主依赖消费者证据；此前进度文字中的这项声明作废。

错误日志证据是该批两个JDK目录下`consumer-host-dependencies.log`末尾的
`The requested profile "host-dependencies" could not be activated because it does not exist.`
其dependency-tree也使用默认版本。原报告、命令和摘要均不修改，以便审计。

前一批`agent-runtime-full-v2`使用的是实际存在的`host-versions`，双JDK的36项profile
消费者记录不受这次问题影响。本轮`jdbc-store-full`显式使用`host-versions`，结果另按
真实报告记录。该批双JDK各955库+39默认+39真实host-versions消费者全部通过；依赖树
确认Jackson 2.18.3、SLF4J 2.0.16，新的Agent授权/事件与JDBC存储已在此配置重新验证。

采集器随后已增加结构化POM profile预检。`verification-profile-guard`的6项测试通过，
覆盖已存在/默认/不存在/重复profile、损坏POM及输出路径约束；真实CLI反例
`verification-invalid-profile`在启动任何Maven阶段前返回success=false、stages=[]。
采集器改动先以独立工具测试验证，随后与分页总字节限制一起在`jdbc-store-full-v2`
完整复验：双JDK各956库+39默认+39真实host-versions消费者通过，457候选文件摘要一致。

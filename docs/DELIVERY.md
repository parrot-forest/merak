# 独立制品与复现

本页下述数量描述原核心交付。新增外部调用与模型框架模块独立交付，构建、边界和
本轮实际验证见[适配指南](../adapters/README.md)及[适配验收](EXTERNAL-ADAPTERS-VERIFICATION.md)。

当前制品统一放在[交付目录](../releases/1.0.0-SNAPSHOT)，使用同一个
`merak.MerakEngine`，坐标为`io.github.actoragentgraph:merak:1.0.0-SNAPSHOT`。
目录包含binary、sources、Javadoc JAR、POM、完整源码ZIP、SHA256SUMS和manifest.json。
项目没有执行远程Maven发布，不包含发布凭证。

## 本地安装

在制品目录执行：

```sh
shasum -a 256 -c SHA256SUMS
mvn install:install-file \
  -Dfile=merak-1.0.0-SNAPSHOT.jar \
  -DpomFile=merak-1.0.0-SNAPSHOT.pom \
  -Dsources=merak-1.0.0-SNAPSHOT-sources.jar \
  -Djavadoc=merak-1.0.0-SNAPSHOT-javadoc.jar
```

源码ZIP使用相对路径，解压后进入merak目录，按README命令构建。
它包含生产源码、测试、独立消费者、公共构建配置、中文文档及验证摘要，
不包含Git对象、机器路径、原始运行日志、数据库或依赖缓存。

## 验证范围

完整候选已通过双JDK各4494项库测试、默认与宿主各330项真实JAR消费者、
同build覆盖率和1509个测试方法对账。独立源码ZIP曾在全新目录clean install，
两个消费者配置各330项通过，全部727个构建和测试输入一致。

正式成本包含动态图2520样本、普通路径7200样本、两种JIT拓扑对照和公开引擎运行。
10000次短运行及2000次取消后另计时3600.081476542秒，累计73293次运行、
5013次取消、3013次双运行接管；固定8定义、1507对归档退休、85839条操作和17份
直方图通过核验。资源门槛未改变，最终活动资源和关闭后线程归零。

本次主分支整理保持全部生产源码、测试、POM和公共Maven配置的字节一致；
文档及归档组织的调整不等于重新运行上述全部测试。合并检查另见制品manifest。
已验证摘要及每个任务的原报告摘要见[验收摘要](evidence/release-verification/report.json)。

## 证据归档

完整原始报告、成功和失败日志、性能慢值、历史检查点已单独本地归档，未修改原件。
历史专题文档中的批次名、原始报告路径和提交编号用于对照该归档，不表示源码分发
包含全部原始材料。主分支的进度页展示已验证结果摘要，未把摘要冒充原始执行日志。

库32项及宿主35项公共依赖的坐标、字节和许可声明与既有审计一致；本次复用逐件
核验的公开缓存，不声称重新下载全部依赖或再次查询漏洞库。
项目自身的分发许可证由权利人决定。宿主自行提供日志后端、数据库驱动及模型/工具SDK。

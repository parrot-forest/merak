# Merak 项目进度

[唯一任务状态](TASKS.md) · [详细执行方案](EXECUTION-PLAN.md) · [使用文档](../README.md)

## 当前候选与进度来源

全部203项状态、依赖、剩余工作与批次由[TASKS](TASKS.md)唯一维护，交互页从同一来源读取，不在导航页复制易过期的人工数量。T18共24项完整范围保持，当前生产候选为runtime-matrix-v13，实际功能/性能/长稳及双JDK独立制品分别绑定原件。

当前中文接入见[运行时指南](PLUGGABLE-RUNTIME-GUIDE.md)，全部成功和失败、逐项退出及最终完成状态见[最终验收](RUNTIME-FINAL-ACCEPTANCE.md)和交付封套。历史候选、旧接口/格式及原测量不作为当前兼容入口。

## 范围与历史交付

原125项、动态图24项、外部适配9项、小说6项、排版5项和压力性能10项合计179项，
保留各自历史验收；2026-12-07新增T18可替换运行时24项，总计203项。
原1.0制品和证据不作为新2.0模块化运行时的完成证明。当前剩余4–17工程人日为未经校准的验证/收口估算，
共享批次不能逐项相加推算日历工期。各任务详细验收和依赖见[TASKS](TASKS.md)。

## 日常命令

在项目根执行，Python 3.9 及以上即可，无第三方运行依赖。

```sh
python3 tools/progress_tracker.py --root . sync-plan
python3 tools/progress_tracker.py --root . check
python3 tools/progress_tracker.py --root . serve
python3 tools/progress_tracker.py --root . checkpoint --note '实际结果、剩余问题和下一步'
python3 tools/progress_tracker.py --root . export --output docs/progress/PROJECT_TODO_OFFLINE_new.html
```

默认端口8782占用时自动顺延，以服务输出URL为准。本项目按用户要求绑定内网IPv4，当前网卡地址为127.0.0.1（2026-12-04）；同一内网其它机器使用http://127.0.0.1:8782/PROJECT_TODO.html。IP变化后更新config.host，或用`serve --host 新内网IPv4`覆盖；`serve --host 127.0.0.1`可显式改回仅本机访问。未配置host的通用项目仍默认环路。网页每30秒在可见时刷新，支持搜索、阶段和七状态筛选、任务详情、依赖跳转及文档浏览。离线导出保留生成时状态，不自动刷新。

## 修改记录

任务状态修改后同步计划、检查，再创建新保存点与离线导出；导出文件拒绝覆盖，使用新文件名。新增/移除范围必须同时维护 scope、计划、队列、分组和证据引用，保留理由与历史，不静默减少范围。

只有原始成功报告、固定 SHA-256、完整验收裁定、依赖退出和剩余人日归零全部满足，才能标为已验证。失败批次可关联任务但不能关闭它。

## 追踪数据

当前说明与执行顺序保存在 progress/current.json，页面和服务配置在 progress/config.json；
验证摘要在evidence，静态方案来源在progress/migrations。历史原始报告和检查点已
单独本地归档，主分支不分发历史运行材料。

保存点不包含源码或数据库备份。P0–P10全部逐项退出，完整双JDK回归、性能矩阵、
真实60分钟长稳和独立构建结果的原始证据保持归档。准确状态从TASKS.md读取，
当前制品及摘要见[交付说明](DELIVERY.md)。


2026-12-07新增T17-01至09：见[全面压力基准与性能优化](LOAD-PERFORMANCE-EXECUTION-PLAN.md)。旧验收不替代本轮基准。

2026-12-07性能任务扩展为T17-01至10，总179项；新增大规模活动/等待任务容量假设的三JVM实测。

本轮T17十项已完成执行、比较与分析，见[实测结果](LOAD-PERFORMANCE-RESULTS.md)。这不代表Actor的普遍性能优势成立；一次原始动态图15秒超时及主机负载限制仍在报告中保留。

## 可替换运行时的新范围

2026-12-07新增T18-01至24，总203项；原179项历史状态保留。本次交付[技术方案与收益](PLUGGABLE-RUNTIME-DESIGN.md)和[详细执行计划](PLUGGABLE-RUNTIME-EXECUTION-PLAN.md)，不代表新后端已实现。实施剩余初估45–75工程人日，按当前任务清单核对，非日历承诺。

修订2按用户要求取消旧API/ABI、兼容模块、旧配置映射与旧格式兼容门禁，改为统一正式合同、全部调用方迁移和旧路径删除验收。T18-02建立变更删除清单，12/20/23/24逐项核验；必要功能及回归覆盖保持，旧数据与历史证据原样隔离保存。

范围、历史编号映射及实时服务来源属于本机进度工作区；独立源码ZIP不复制实时状态。最终交付封套另附不可变状态保存点与离线页。

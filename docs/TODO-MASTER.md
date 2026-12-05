# Merak 项目进度

[唯一任务状态](TASKS.md) · [详细执行方案](EXECUTION-PLAN.md) · [范围](progress/scope.json) · [编号映射](progress/migrations/20261127/mapping.json) · [使用文档](../README.md)

## 范围与状态

原125项完整保留；2026-11-30用户授权新增P10运行时结构演进T13-01至24，共149项。新增范围包含实时新图/子图/未来区域改图/自身重写、排队撤回、Agent计划和持久恢复，旧交付不证明新能力。E01–E16和T01–T40仍为历史分析/测试矩阵编号。

TASKS.md 是状态唯一来源。历史库回归、已写方案与追踪组件通过均不能自动关闭修改任务。真实失败报告保留。任务工作量按整数区间取整，详见映射记录，不与阶段估算相加。

2026-12-04外部调用与模型框架适配T14-01至09验收后为158项；随后新增小说协作
示例T15-01至06，共164项。当前状态以TASKS.md和实时页面为准。
2026-12-05新增[全部Java统一排版目标](JAVA-FORMATTING-PLAN.md)T16-01至05，
共169项。保留语义和写法，先冻结来源，再排版与简单回归，单独留证。
核心制品见[运行时动态图交付清单](../releases/1.0.0-SNAPSHOT/manifest.json)，
可选模块见[适配模块交付清单](../releases/adapters-1.0.0-SNAPSHOT/manifest.json)。
仓库根目录是唯一开发入口；旧工作区、原始运行证据和保存点单独本地归档。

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

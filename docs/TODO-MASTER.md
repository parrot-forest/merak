# Merak 项目进度

[唯一任务状态](TASKS.md) · [详细执行方案](EXECUTION-PLAN.md) · [范围](progress/scope.json) · [编号映射](progress/migrations/20261127/mapping.json) · [使用文档](../README.md)

## 范围与状态

原修改计划的 122 项任务完整保留，映射到 T00–T10；T11-01 单独验收跟踪系统，T12-01 记录用户要求的 GitHub 提交。原 P 编号在详细方案中保留。E01–E16 和 T01–T40 是分析/测试矩阵编号，不是任务编号。

TASKS.md 是状态唯一来源。历史库回归、已写方案与追踪组件通过均不能自动关闭修改任务。真实失败报告保留。任务工作量按整数区间取整，详见映射记录，不与阶段估算相加。

## 日常命令

在项目根执行，Python 3.9 及以上即可，无第三方运行依赖。

```sh
python3 tools/progress_tracker.py --root . sync-plan
python3 tools/progress_tracker.py --root . check
python3 tools/progress_tracker.py --root . serve
python3 tools/progress_tracker.py --root . checkpoint --note '实际结果、剩余问题和下一步'
python3 tools/progress_tracker.py --root . export --output docs/progress/PROJECT_TODO_OFFLINE_new.html
```

默认端口 8782 占用时自动顺延，以服务输出 URL 为准；仅监听 127.0.0.1。网页每 30 秒在可见时刷新，支持搜索、阶段和七状态筛选、任务详情、依赖跳转及证据浏览。离线导出保留生成时状态，不自动刷新。

## 修改记录

任务状态修改后同步计划、检查，再创建新保存点与离线导出；导出文件拒绝覆盖，使用新文件名。新增/移除范围必须同时维护 scope、计划、队列、分组和证据引用，保留理由与历史，不静默减少范围。

只有原始成功报告、固定 SHA-256、完整验收裁定、依赖退出和剩余人日归零全部满足，才能标为已验证。失败批次可关联任务但不能关闭它。

## 追踪数据

当前说明与执行顺序保存在 progress/current.json，页面和服务配置在 progress/config.json；报告在 evidence，静态方案来源在 progress/migrations，保存点在 progress/checkpoints。

保存点不包含源码或数据库备份。当前项目本身已有独立 JAR 与源码；本次只建立追踪，不声称新计划已经执行或修复已知缺陷。

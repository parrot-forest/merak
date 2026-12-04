# ADR 002：终态数据冻结与异常分离

状态：采纳，补充ADR001中结果视图的实现选择。

选择冻结引擎发布的终态容器。独立completion调用可以复制容器，但用户复用一个CompletionStage再挂多个观察者时，仍会共享该stage的值；只在completion()复制不能保证全部观察者隔离。冻结后所有set/from/replace入口统一拒绝，复制时显式使用 `result().toValueMap()`。无需复制大批结果，也不依赖回调注册顺序。payload仍为浅引用，异常Throwable保留兼容引用，不承诺任意嵌套对象深不可变。

`status/cause/elapsed/configuredTimeout`独立于默认数据槽。引擎失败、取消或超时只保存成功节点贡献；从cause访问异常，JobFailed/JobTimeout.getException直接读cause。异常不再覆盖默认业务结果。

兼容静态 `succeed(data)/failed(exception)/timeout(exception,millis)` 仍返回调用方可编辑的数据容器；显式传入的参数保留其历史默认槽值，改写该槽不改变cause。`timeout`不再往默认槽写毫秒阈值，新增configuredTimeout()返回阈值，elapsed()表示实耗时间，静态工厂没有执行所以为ZERO。引擎completed()无论成功失败都冻结。构图失败同样冻结。

兼容变化：引擎结果的可变setter现在抛UnsupportedOperationException；通过默认槽读取引擎异常的代码改为cause()/exception()/getException()。显式工厂的历史默认值读取保留。这个区别来自调用方主动构造值与引擎发布终态的所有权，不产生另一套Result类型。

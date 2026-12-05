# 小说协作示例交付

`merak-novelist-runtime.zip`包含应用和运行依赖。解压后进入`novelist`目录，运行
`bash run.sh`，需要Java17或更新版本，以及Python3用于已批准的受限代码校验。
工作台地址为`http://127.0.0.1:8783/`，默认模型为`deepseek-v4-flash-v2`。
密钥和用户作品不在包中，配置方法见包内中文README。

`merak-novelist-source.zip`包含冻结的框架、公共适配器和独立示例源码，附逐文件
SHA256清单。已在新目录重建核心与示例所需公共模块，示例19项测试通过。
公开依赖复用已有缓存，初始缓存排除了本项目JAR；不声称从空缓存重新下载。

本目录同时提供更新后的核心binary、sources、Javadoc与POM，坐标保持
`io.github.actoragentgraph:merak:1.0.0-SNAPSHOT`。binary来自Java21完整验证构建，
编译目标为Java17。新增命名Agent会话和持续进程校时修正，具体边界见验收文档。
命名Agent仅支持内存运行，项目文件保存不等同RunStore跨进程恢复。

冻结源码包保留打包时文档，后续追加的验收状态以仓库
`docs/NOVELIST-VERIFICATION.md`和`docs/evidence/novelist/report.json`为准。
历史成功、失败、系统校时日志与检查点保留在本地归档，没有改写原始证据。
本交付未执行远端Maven发布。

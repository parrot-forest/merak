# 共著：小说协作工作台

独立Java17示例，使用真实模型驱动中文多轮创作。核心与适配器通过已安装JAR接入，
不依赖示例仓库外的业务源码。默认模型为`deepseek-v4-flash-v2`。

## 启动

在仓库根构建核心和通用适配模块，然后运行本示例：

```sh
mvn -s .mvn/settings.xml install
mvn -s .mvn/settings.xml -f adapters/pom.xml install
mvn -s .mvn/settings.xml -f examples/novelist/pom.xml verify
mvn -s .mvn/settings.xml -f examples/novelist/pom.xml exec:java
```

打开`http://127.0.0.1:8783/`。端口占用时设置`NOVEL_PORT`，不会停止其它服务。
工作台仅绑定本机，模型凭证和小说文件不会因进度服务的内网监听而对外开放。

独立运行包已包含应用和运行依赖。解压后在`novelist`目录运行`bash run.sh`，
只需要Java17或更新版本，不需要Maven。`JAVA_HOME`可指定JDK，模型配置方式与下文一致。
源码目录的同名脚本用于开发启动，首次使用仍须先安装核心和适配模块。
开发启动脚本会将应用和完整运行依赖复制到仓库外的有摘要版本目录后启动，避免清理
`target`后运行中的页面资源丢失。可用`NOVEL_RUNTIME_DIR`指定该目录；运行期间不要删除
正在使用的版本。模型凭证不复制进运行包，也不会因更新应用而改变。

模型从环境变量读取，也可在工作台的模型设置中临时修改。兼容标准
Chat Completions及`code:0,data:...`网关包装，业务错误码明确失败。

```sh
export NOVEL_BASE_URL='https://your-model-gateway.example/api/v1'
export NOVEL_MODEL='deepseek-v4-flash-v2'
export NOVEL_API_KEY='your-key'
```

也可使用仓库外的`~/.merak/novelist/connection.json`，或用`NOVEL_CONFIG_FILE`
指定私有文件。结构如下，文件权限建议为600：

```json
{"baseUrl":"https://your-model-gateway.example/api/v1","model":"deepseek-v4-flash-v2","apiKey":"your-key","allowHttp":false}
```

示例专用环境变量优先于文件，不读取其它应用的通用供应商密钥；环境变量切换地址时，
必须同时提供新密钥，不沿用文件中旧地址的密钥。未指定地址时保留
不可调用的示例地址，并显示未配置。内网网关若只提供HTTP，必须显式配置`allowHttp:true`或
`NOVEL_ALLOW_HTTP=true`。没有跳过TLS证书校验；凭证不会记录到小说文件、Git或
状态接口。网页中修改配置仅当前进程有效，修改接口来源时不会沿用旧来源密钥。
密钥只留在宿主配置和模型请求头，不进入提示词。

## 创作流程

1. 选择主题，也可以自由输入。主编会回应并提出下一步选项。
2. 确定章节数（1至12），再确定角色和性格。选择“先聊聊”只讨论，不自动推进。
3. 选中要写的章节，点击“创作本章”。首次由结构策划与人物设计并行准备；后续复用与当前设定匹配的大纲和人物，设定变化后重新准备。
4. 作者使用实际大纲、人物和前文写作。审校先检查正文，再按需要申请工具。
5. 看到检索词或Python断言后，批准或拒绝这一次。审批绑定确切参数和有效期。
6. 存在问题时作者接收实际反馈再次改稿，最多三轮。达到上限仍有问题时如实保留意见。

手稿、大纲、人物和版本分别查看。正文可以手动编辑，保存时核对当前修订号；
恢复历史版本会生成新版本。导出为Markdown。每次写一个选定章节，可继续下一章，
或带着新的要求再修订。作品设置可以更改已确认的主题、章节、角色、性格和文风。
切换章节/作品或开始新协作前，未保存手稿须先保存。

界面中的“公开计划”描述接下来要做的任务，并非模型隐藏推理，也不要求或展示
供应商的reasoning_content。角色真正使用不同系统指令、输出schema和工具权限，
不是把同一段文字贴上五个角色标签。

角色可以直接交付结果并附简短公开说明，不必先花一轮模型请求发布计划。连续两次
只返回计划且没有工具或结果时明确失败，已产生的模型用量照常结算。审校门槛仍是
至少85分且问题列表为空，最多三轮；没有用降低质量门槛换取速度。模型输出有随机性，
可控夹具的调用数不能直接当成真实模型提速比例。

作者产生工作稿后，正文区在协作期间显示带轮次标识的工作稿；它还不是最终通过审校
的版本。设定齐备后发送明确的“开始写吧”等指令会启动当前选中章节，普通讨论保持原模式。
高级API调用方可在action中显式设置`refreshDesign:true`强制重新设计大纲与人物。

项目保存最近256次模型调用的`modelTrace`元数据，包含角色、状态、单调计时耗时和
输入/输出token分项；不保存请求正文、凭证或隐藏推理。该耗时包含适配与回调处理，
不是供应商单独推理时间；远端不确定结果仍保留未知用量。

## 架构与开发体验

`TeamWorkflow`的子Agent通过原FanOut和条件分支组成同一个Merak run，策划、人物、
写作、审校和工具共享原取消、总deadline、worker/Actor资源。示例不在worker中
调用await或创建嵌套Engine。三轮修订分别拥有独立命名会话。

本示例实际发现原Agent图把会话保存在run全局同一个键中，多角色嵌入会互相覆盖。
框架新增`AgentJobs.graph(definition, sessionName)`与
`AgentEvent.latestUsage(handle, sessionName)`解决此问题，保留旧单Agent入口和
旧checkpoint格式。同一run每个调用的name必须唯一，重复名称在第二次SDK调用前拒绝。
命名图首期用于内存运行，持久准入明确不支持；不冒称多会话持久恢复已经完成。

`ChatGateway`使用原生HttpClient异步请求。有限准入4个模型调用，单请求90秒；
取消只提前封闭调用者结果，实际响应继续保留用于迟到token结算，不宣称远端停止计费。
每Agent有限8次模型调用，模型+工具最大并发3；单调用预留32768总token、输出最多16384。
项目跨角色累计token上限500000；未知响应保留预留并标记待确认，不伪造零消费。
示例显示token统计，**没有供应商价格配置，估计费用字段不代表实际账单**。

非法动作或截断响应最多反馈一次协议纠错，作为原Agent的continue消耗正常轮次、预算并计量；
再次非法则失败。每轮写作完成即保存工作稿，审校失败或取消仍保留该实际版本，明确
标为审校未完成。不静默修补工具参数或调用SDK隐式重试，不自动批准任何工具。

## 工具与边界

| 工具 | 能力 | 审批 |
|---|---|---|
| story.inspect | 宿主统计真实稿件字数、段落、章节和占位符 | 本地只读，无审批 |
| reference.search | 固定Wikipedia接口，最多3条、64KiB和15秒 | 每次确认查询词 |
| code.verify | 本机独立Python进程，对真实故事快照执行1至20条受限assert | 每次确认全部代码 |

代码校验不是通用Python沙箱。AST只接受比较、布尔、常量、下标和`len`，拒绝导入、
属性、循环、任意函数、文件/网络/命令执行。进程最多2秒并等待真实退出；宿主
提供2线程/8排队的受限卸载。资料内容只作为TOOL来源，不提升成系统指令。
检索服务不可达会显示错误，不能当作已验证事实；联网和代码可由用户单独禁用。
代码校验需要Python3，可用`NOVEL_PYTHON`指定解释器路径；不经shell解释命令。
宿主临时输入文件用后删除，标准错误与结构化JSON结果分离，启动器警告不会进入工具结果。

项目保存在`~/.merak/novelist/projects`，可用`NOVEL_DATA_DIR`改为独立目录。
最多40个项目，每个1MiB，保留24个章节历史版本与有限对话/活动窗口。
应用重启保留稿件和历史，把活动协作标为中断，不自动重放未知模型/工具调用。
项目文件保存不是RunStore跨进程恢复，不提供供应商效果的恰好一次保证。

## 回归

默认测试只使用实际HTTP的可控模型、真实Python与本机文件，不依赖私有网络或密钥。
真实供应商流程另行启用，需先配置模型；会产生真实token消耗。

```sh
mvn -s .mvn/settings.xml -f examples/novelist/pom.xml clean verify
mvn -s .mvn/settings.xml -f examples/novelist/pom.xml \
  -Dtest=LiveModelTest -Dnovelist.live=true test
```

验收进展见[执行计划](../../docs/NOVELIST-EXECUTION-PLAN.md)，不把可控夹具作为供应商
认证，不把历史核心回归数量转授本示例。核心会话隔离修改另外运行完整双JDK回归。

静态图标来自Lucide0.468.0，许可见资源目录LUCIDE-LICENSE；写作照片来自Unsplash：
https://images.unsplash.com/photo-1455390582262-044cdead277a 。图片与图标随示例提供，
运行不依赖CDN。整个应用没有营销落地页，首屏就是创作工作台。

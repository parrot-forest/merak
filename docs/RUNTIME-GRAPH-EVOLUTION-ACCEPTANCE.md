# 运行时动态图逐项验收

> 历史说明：本页只记录相应旧候选、日期和批次；旧类型、构造器、命令及当时未完成状态均不属于2.0现行用法。当前接入见[运行时指南](PLUGGABLE-RUNTIME-GUIDE.md)，当前资格见[最终验收](RUNTIME-FINAL-ACCEPTANCE.md)。

> 本文以下结果与命令属于历史候选，原始成功和失败原件单独本地归档。
> 当前可替换运行时尚未完成最终验收；现行命令见 [测试说明](../TESTING.md)、
> [运行时接入指南](PLUGGABLE-RUNTIME-GUIDE.md)及 [T18总计划](PLUGGABLE-RUNTIME-EXECUTION-PLAN.md)。
> 已归档的旧脚本不作为新候选入口，旧数据不参与新格式恢复。


本文按原任务范围核对实现和实际断言。需求映射见`docs/progress/evolution-acceptance.json`；
每次审计把映射和核验器原件复制到独立证据目录。源码、报告、测试方法和制品的摘要
核验只是完整性门禁，任务语义仍需逐条审查，不由测试数量自动推断。

最新正式验收为T13-22/C22：六条需求、1299原件及最终双JDK/覆盖率/AST/真实JAR
综合证明通过，149项中147项已验证。当前v7双JDK完整库各4494，305类1509方法
均出现；原build覆盖率行均96.37%、分支JDK17为80.14%/JDK21为80.10%，门槛保持85%/75%。
默认/宿主各330包含设计17串联12及混合组合8，三制品及sources逐Java字节一致。
详见`docs/progress/evolution-c22-review.md`及`evolution-c23-final-requirements-v7`原件。
当前v7正式成本及CPU复查、10000/2000后另计时3600.081秒真实长稳已综合验收，
T13-23退出；C24独立clean构建/默认宿主各330、727输入一致、来源扫描及交付审计
均通过，149项全部已验证。唯一最终制品与不可变保存点见最终交付清单，历史过程保持原件。

以下C20/C21及更早批次为历史裁定：当时149项中146项已验证。C20三处合同键序
和计划审批去重修复后，当前生产双JDK完整库各4491、默认/宿主真实JAR各310通过。
JDK21四测试源码差异由当前握手34/强杀272补精确来源；C20八条/1309原件及C21
七条/1295原件审计通过，只分别裁定这两项。详见`docs/progress/evolution-c20-review.md`
与`docs/progress/evolution-c21-review.md`。JDK17同build覆盖率行96.36%/分支80.11%
通过，305类1506JUnit方法无漏跑；C22完整串联流程及最终JDK21当前源码覆盖率、
C23正式成本/CPU回退/真实长稳和C24独立交付仍未完成，不能宣称整体资格通过。
本文件下方3192/2838等测试数、JAR数量及已退出条目都保留为各自批次的历史裁定，
不证明当前修改或整个目标已完成。

## T13-03 能力绑定及准入策略

2026-12-02裁定已验证，依赖T13-02已退出。原任务中“跨scope/region准入、统一拒绝
分类、父子策略收窄/验证预算竞争”已由后续实现和下列断言覆盖，剩余工作为0。

| 要求 | 实现边界 | 主要实际断言 |
|---|---|---|
| C03-01 确切绑定及冻结 | policy复制Task/GraphRegistry，manifest固定handler/schema/effect/recovery/组合摘要 | 后续注册不改变旧hash；错误版本、重复绑定、未知字段拒绝 |
| C03-02 纯数据编译 | 原GraphDocument/JsonGraphParser/TaskRegistry.bind | 工厂设置为抛AssertionError而编译仍成功；无版本、宿主对象、未知schema拒绝 |
| C03-03 递归权限及收窄 | 递归FanOut/Loop/宿主私有组合，继承策略hash一致 | 显式WRITE才能编译；耐久NONE拒绝；引用整图不能夹带更强子policy |
| C03-04 scope/region | 通道绑定原attempt，owner核来源，region核controller与token | 普通任务无权；其它controller不能领取/释放；兄弟同名region和操作键隔离 |
| C03-05 共享累计准入 | 原EvolutionBudget/RunResources，祖先深度加模板深度 | 工厂前拒绝超深；删除不退节点/字节；较小子policy及整数边界拒绝；后续Loop/FanOut仍受总额 |
| C03-06 竞争与临时容量 | 原owner顺序、候选版本及通道ticket | 同修订仅一个生效；同键共享一份生成scope；异类型参数冲突；关闭/发布拒绝不漏额度 |
| C03-07 分类及受限诊断 | 固定Reason，解析pointer受限，原准入deadline | 默认DISABLED、修订冲突、过期、配额分类；错误不带配置；队列等待不延长准入期限 |

精确方法名及已读实现文件逐条列在映射中。审计使用源码09fa9059候选的JDK17/21
全库各2838及host-versions真实JAR98：本次所有生产文件、根/消费者POM和被映射
测试源码与原候选完全一致，所列方法实际出现在成功XML；1093个原始归档摘要通过。
真实JAR断言包含运行中新结构、独立区域保护及宿主组合能力。未映射的新Owner/
混合树测试不冒称已经包含在旧2838中。审计器实际拒绝Owner局部报告和虚构测试方法。

证据：`docs/evidence/evolution-capability-exit-audit/report.json`。复跑命令：

```sh
python3 -B tools/audit_evolution_acceptance.py --root . \
  --criteria docs/evidence/evolution-capability-exit-audit/criteria.json \
  --library-batch evolution-recovery-handoff-full-jdk17 \
  --library-batch evolution-recovery-handoff-full-jdk21 \
  --jar-batch evolution-recovery-handoff-jar-host \
  --output target/evolution-capability-exit-audit-recheck
```

只退出能力绑定和准入策略。四模式控制、原子改图、派发停止、Agent、持久恢复及
最终覆盖率/性能/真实60分钟长稳/独立交付继续分别验收，完整目标仍未完成。

## T13-04 统一演进控制入口

2026-12-02裁定已验证，依赖T13-03已退出。按C04-01至04核对显式Context/Outcome
与旧构造器、控制互斥、流水线最后动作/完整生命周期，以及原owner/worker/续跑/
票据/幂等。原TaskOutcome构造器和静态格式/hash断言保持；不从业务Values猜测图动作。

新RuntimeEvolutionEntryLifecycleTest为同步/异步/策略三入口×八场景共24项：正常、
中途请求、execute失败、post失败、pre跳过、pre失败、post产生控制、取消后迟到。
单worker/单物化额度下，post成功才产生新工厂，中途请求不能先调用下一工厂，失败
和取消不产生演进账本，原生命周期次序/线程和清理额度均有实际断言。首次API误写
导致编译0测试原件保留，修正后JDK17的24项及JDK21相邻108全部通过。

真实host-versions完整消费者110通过，重建binary/sources/Javadoc。新增JAR12项为
三入口×四模式，每项按参数生成1/3/9节点，共36次正常执行；同时确认类从JAR加载、
post先于新工厂、原未来节点没有执行、同一引擎结果与资源释放正确。

1119个原始归档摘要、当前生产/POM和映射测试方法均核验通过。两份旧全库各2838
作为同生产候选基线，新增24项只由相应JDK补充批次证明；明确核对24和12的矩阵
数量，缺JDK17补充、重复批次以及要求25项的负向输入均被拒绝。只退出统一入口，
不裁定后续各模式完整语义、持久结构事务或最终资格。

证据：`docs/evidence/evolution-control-entry-exit-audit/report.json`。复跑命令：

```sh
python3 -B tools/audit_evolution_acceptance.py --root . \
  --criteria docs/evidence/evolution-control-entry-exit-audit/criteria.json \
  --library-batch evolution-recovery-handoff-full-jdk17 \
  --library-batch evolution-recovery-handoff-full-jdk21 \
  --supplementary-batch evolution-entry-lifecycle-matrix-v2 \
  --supplementary-batch evolution-entry-lifecycle-adjacent-jdk21 \
  --jar-batch evolution-entry-lifecycle-jar-host \
  --output target/evolution-control-entry-exit-audit-recheck
```

## T13-05 运行中新结构子图

2026-12-02按C05-01至08的实现及断言审查，当前双JDK完整候选和实际JAR原件核验
通过，裁定本项已验证。失败报告、主动结束的部分报告及成功专项分别保留，
未将同一批次中的失败换成后续局部通过后宣称原全量批次成功。

| 要求 | 已审查实现及主要断言 |
|---|---|
| C05-01 本次实际新结构 | 原解析器编译本次节点/依赖；同步、异步、策略和1/3/9结构通过原submit执行，允许宿主组合任务 |
| C05-02 同一运行时 | 原owner/childScope/worker/物化许可；单worker单物化实际完成子图，原run及静态计划保持 |
| C05-03 显式导入 | 冻结参数不随原容器变化，无父参数/祖先贡献；schema和全图必需parameter绑定在工厂与实例接纳前拒绝 |
| C05-04 输出合同 | 图级结果及各节点公开输出沿原绑定投影；父schema在子图成功后检查；回执与最终输出字节上限，错误不泄露部分子图结果 |
| C05-05 两种失败政策 | 普通执行错误可返回空私有结果的失败回执，预算/权限/输出限额/准入期限等硬错误不能变成成功；嵌套原因不丢失 |
| C05-06 共同准入 | 祖先scope/模板深度、累计操作及节点计量；双层RETURN_OUTCOME不吞LIMIT，内层新叶工厂零调用，成功或取消不退款 |
| C05-07 生命周期及停止 | post失败不接纳；已接纳异步图在两政策、三模式下取消/close/期限后拒绝晚到成功，原资源归零 |
| C05-08 公开持久恢复 | 两引擎的submitDurable/suspend/resume后保持等待UUID/attempt，旧owner事件拒绝；规划/等待不重跑、预算不重置；四类真实失败的数据库和查询一致 |

新增矩阵明确核49项子图合同、6项早期错误回执输出、12项父schema、4项嵌套深度/
累计节点、24项公开两引擎恢复失败政策；准入期限原5项现在核两政策都硬失败。
另有16项已接纳失败档案的连续两次JDBC owner往返，不能把它当作公开恢复24项。
公开恢复使用真实JdbcRunStore但在同一JVM切换引擎，不称为跨进程强杀。

子图操作COMPLETED表示该结构已实际执行完，不表示源节点已通过自己的输出合同。
父schema失败时源节点必须失败、成功后继不得运行，但原已完成回执继续留在去重
账本；显式处理源失败后再次请求相同操作，不能再执行一次子图。

真实JAR新增三模式×预算/权限/输出/普通错误12项，检查类来自安装JAR、具体失败
原因、普通空结果错误回执和全局资源释放。尾段边界、未来拓扑事务、停止确认、
Agent完整权限与全部持久强杀/归档及最终覆盖率/性能/60分钟长稳/独立交付仍由
后续任务分别退出，不由本项推断完整目标完成。

最终v3双JDK完整库各2997、host-versions实际JAR122均无失败/错误/跳过。审计核
1125原件、当前生产/POM、相应JDK的精确方法及49/6/12/4/24/5矩阵和三类制品，
并重验C03-01至07/C04-01至04。T13-04依赖已退出，本项剩余为0；全部21测试批次
2803原件/1380XML另核摘要和总数，所有失败原件保持。审计明确保留
full_objective_complete=false、final_qualification_passed=false。

证据：`docs/evidence/evolution-subgraph-exit-audit/report.json`。复跑命令：

```sh
python3 -B tools/audit_evolution_acceptance.py --root . \
  --criteria docs/evidence/evolution-subgraph-exit-audit/criteria.json \
  --library-batch evolution-subgraph-hard-failure-full-jdk17-v3 \
  --library-batch evolution-subgraph-hard-failure-full-jdk21-v3 \
  --jar-batch evolution-subgraph-hard-failure-jar-host \
  --output target/evolution-subgraph-exit-audit-recheck
```

## T13-06 新图段及自身重写

2026-12-02裁定已验证，依赖T13-05已退出。C06-01至08逐条实现/断言审查及当前
完整候选原件审计通过，剩余0；未用147专项或JAR136单独替代完整验收。

| 要求 | 已读实现及实际断言 |
|---|---|
| C06-01 新结构及原入口 | 两模式两政策0/1/7，含独立分支/汇合、源post先于工厂、原run/定义/后继；三模式三入口八场景72项 |
| C06-02 同一运行的新段 | 原owner消息推进、同run/句柄/资源；32段且maxDepth=1，累计段数硬限 |
| C06-03 自身组合重写 | 生命周期先退出再承接，递归三代、原下游回接及活动兄弟继续等待；不原地改写已运行方法 |
| C06-04 结束边界 | 原未来后继/活动兄弟拒绝；未结束旧SDK、失败重试历史与UNKNOWN不能被节点终态覆盖；完成WRITE允许、独立兄弟/新段自身SDK不误拦截 |
| C06-05 共同额度 | 内存精确2次/超出1次32项，公开持久12项在两段后换owner，操作/节点/文档/段数/重写保持，第三次仍LIMIT，两政策均硬失败 |
| C06-06 参数/结果及命名空间 | 显式冻结隔离、投影/schema；混合5、命名空间4、公开恢复6、JAR6，真实tail按原操作证明，业务/伪造回执不变控制；最终段整体导出不受旧节点名/声明序影响 |
| C06-07 失败及生命周期 | 普通失败显式回执，预算/权限硬失败；18项已接纳取消/close/期限与72项源生命周期，晚到不改终态/不漏资源 |
| C06-08 持久及真实强杀 | 公开1/3/9和累计额度/SDK/混合输出接管；四模式50真实进程死亡窗口包含tail/rewrite各13项，按pid/startInstant核对后强杀并恢复 |

混合导出红例3项全部失败，原实现把子图/自重写及普通graphEvolution业务值当作
tail；命名空间红例4中3失败，旧段同名值7按声明序覆盖新值42，或异名旧导出混入。
两条生产修复分别采用确切已完成操作来源和最终段整体导出，内存/公开JDBC恢复/
真实JAR均有对照。旧节点与attempt历史继续保留，不通过删除事实避免冲突。

UNKNOWN恢复变体经实际JDBC往返，双JDK Owner各307通过。内存48首轮4失败4错误
属于字节夹具与编译时快照等待问题，修正后复验；完整回归首两候选因新红例切换
而结束，各JDK分别只完成89/1335部分，退出143，报告保留且不称为完整成功。

全部后续T13-07至24、最终覆盖率/性能、真实60分钟动态图长稳及独立交付继续必需。

最终JDK17完整v3和JDK21完整v4各3192全部通过，当前host-versions完整JAR136通过。
JDK17全库使用旧Owner夹具，最新Owner307另批的源码/方法/矩阵补足；JDK21 v4
直接包含最新夹具。1161原件、当前生产/POM、精确方法和48/72/39/12/32/5/4/6/
307/50及JAR12/8/6矩阵、binary/sources/Javadoc摘要核验通过，重验C03/04/05。
本轮24批2441原件/1195XML另核分类和总数，没有把跨批次测试数相加为完成度。

证据：`docs/evidence/evolution-continuation-exit-audit/report.json`。复跑命令：

```sh
python3 -B tools/audit_evolution_acceptance.py --root . \
  --criteria docs/evidence/evolution-continuation-exit-audit/criteria.json \
  --library-batch evolution-continuation-full-jdk17-v3 \
  --library-batch evolution-continuation-full-jdk21-v4 \
  --supplementary-batch evolution-historical-sdk-fixture-jdk17 \
  --jar-batch evolution-continuation-jar-host-v3 \
  --output target/evolution-continuation-exit-audit-recheck
```

审计只裁定列明任务，`full_objective_complete=false`、`final_qualification_passed=false`。

## T13-07 版本化运行拓扑

2026-12-03已验证，依赖T13-06已退出。下列实现和断言逐条审查后，以当前冻结
完整双JDK各3729及同源码宿主JAR152审计，精确方法/矩阵和1219原件通过。
AST另核292类1480方法在双库均出现；同build覆盖率和实际成本来源已核验。
此前3292属于后续修复前候选，不用于当前裁定；失败历史全部保留。

| 要求 | 已读实现及实际断言 |
|---|---|
| C07-01 完整修订发布 | 原索引锁内提交源/图/边/ready；两个读取入口逐一观察25版本，核计划/活动/退役/UUID/声明序/源终态/最终READY，原定义及旧快照保持 |
| C07-02 实例及声明序 | 四次replace/remove/add/replace，修订0至4、generation0至3、四UUID、声明序11，retired保留0/1/2，无关实例不变 |
| C07-03 真实消息隔离 | 8身份维度乘11消息88项；新代际仍在飞时旧SDK成功/失败和元数据请求不改变它，无关旧修订可完成；QUEUED真实worker/Actor确认及5种活动状态接管围栏 |
| C07-04 持久可见性 | 每次APPLIED前阻塞JDBC提交，公开视图/累计计量仍旧；第三次提交前后异常恢复不重规划/重扣；较早捕获帧不受后续内存修改影响 |
| C07-05 初始和固定scope | 纯静态/已启用演进根图与已结束FanOut/Loop，跨两次公开接管保留UUID/节点代际/声明序/等待；旧格式缺失的UUID不伪称可恢复 |
| C07-06 资源与引用 | 四操作结构成本4、初始9加新代际3累计准入12，删除不退；纯身份记录共享但不持Node/工厂，句柄和退休快照保留时原/生成payload可回收 |
| C07-07 局部成本 | 当前候选同JDK、旧新各3JVM、两批各360原样本/统计及来源绑定；测量binary匹配当前实际消费者，配套328源码及生产/POM一致。128节点capable初始化CPU两批1.4684/1.5536，保留回退并纳入T13-23，不以完整性通过宣称性能无回退 |

两条实际生产反例分别是纯静态根UUID在接管后更换，以及普通已结束FanOut/Loop
拓扑接管后只剩根。修复在原owner保存revision0身份，对已物化子scope复用原
scopeHistory；NodeVersion改为纯身份数据共享，工厂留在原调度图中。没有额外引擎。

C07-07为开发机协调器初始化及首次查询成本，不是端到端、生产容量或最终长稳。
旧P9的generated是提交前固定图生成，不能用于本轮运行时动态图资格。T13-07退出
后，后续任务、最终真实性能/60分钟混合动态图长稳/独立交付仍必需。

## T13-08 未来区域原子修改

2026-12-03已验证，依赖T13-07已退出。C03至C08逐项审计以当前完整双JDK各3729、
同源码实际宿主JAR152核1219原件，报告为`evolution-patch-acceptance`。不跨批次
相加测试数作为完成度，也不把未来节点的执行失败改写成结构事务拒绝。

| 要求 | 实现与验收事实 |
|---|---|
| C08-01 七操作整体性 | 32正例及七操作组合；允许中间缺引用，统一校验最终图；后继实际消费新结构/输入，旧工厂0 |
| C08-02 状态边界 | 40真实运行/等待/重试/终态拒绝后原任务继续；READY hold及QUEUED逐个PostStop确认，原实例历史保留 |
| C08-03 绑定与分类 | 48非法事务、8输入合同、68 join/历史在飞失败/winner/schema/端口合同；12未来数据错误不补null/不发布失败贡献 |
| C08-04 竞争与取消 | 140四边界/两入口/两政策竞争；另7 QUEUED owner场景含真正CONFIRMED之后阻塞BEFORE_COMMIT授权，迟到允许不能推翻取消/期限 |
| C08-05 额度 | 24零边、48六类精确上限/超一次；删除不退款，原基图/结构成本/实际实例和attempt分别计量 |
| C08-06 持久原子性 | 四修订JDBC链6场景，20拒绝场景连续两次接管，回执/原因/UUID/期限/预算保留；四模式50真实子进程强杀及提交阻塞/未知提交恢复 |
| C08-07 独立与回归 | 实际JAR七操作4场景及准入竞争6场景含两个同名子scope隔离；全部152消费者与完整双库源码完全一致 |

JDK17行96.30%/分支80.02%，JDK21行96.31%/分支80.06%，原85%/75%门槛保持。
覆盖率取证前后class/exec/XML/源码摘要不变，只复用本次全库数据。T13-09至24的
停止、Agent、全部持久组合、观察、最终性能/长稳及独立交付仍保留原必需范围。

## T13-09 屏障、并发和操作幂等

2026-12-03已验证，依赖T13-08已退出。正式C09八条需求、源码及实际断言审查后，
`evolution-c09-acceptance`核1275原件通过。当前生产未修改，原双JDK完整各3729
加本批JDK17相邻225、JDK21扩大258及最新宿主JAR156作为分层证据；新48场景
不属于旧3729，不据此宣称当前新完整库或最终资格完成。

| 要求 | 实现与验收事实 |
|---|---|
| C09-01 入口屏障 | 12公开region场景及FanOut/Loop同名scope，首次派发前整体安装，领取保原TTL，普通/跳过/取消/过期释放，后续scope额度失败收尾 |
| C09-02 按需hold | 6公开流程与12组件，共用原事件容量/owner/调度器；只屏蔽成员，双时钟/累计额度不刷新，关闭通道失效和引用释放 |
| C09-03 并发准入 | 严格拓扑CAS、140四边界竞争及7 QUEUED owner场景，编译/授权/停止确认后重核来源/期限/hold，迟到允许不复活已取消候选 |
| C09-04 操作幂等 | 原12内存及5账本组件，完整typed proposal/策略hash；新增24公开两次接管，成功/拒绝回执复用、typed参数/策略冲突精确拒绝，原账本/1操作1验证保持 |
| C09-05 共享执行 | 并发同键共用一个生成scope，调用者各自贡献/输出合同；leader/follower单独超时、全局取消、父schema失败及真实Jdbc共享控制接管 |
| C09-06 scope权限 | 新24父子兄弟同名节点，普通/真实CONFIRMED租约，两入口/两政策；陌生释放和PATCH均FORBIDDEN，合法owner仍能一次换代 |
| C09-07 同事务恢复 | 四模式8状态共32档案往返，另20损坏/快照反例；公开hold/屏障确认前不可见，接管重绑token保原期限，已消费region及混合退休历史原件 |
| C09-08 独立消费者 | 新4实际JAR场景，1worker/1物化，普通/region及同步/异步；已消费旧token和旧revision0跨接管同键重送，复用revision1回执，新工厂1/原工厂0 |

RETURN_OUTCOME允许幂等冲突成为显式REJECTED回执，源节点SUCCEEDED不代表结构
已接纳。首两批各12项错误预期及首次3处attempt访问器编译错误保留，修正未改变
生产合同。T13-10至24及128节点capable初始化CPU回退分析仍属后续必需工作。

## T13-10 Worker派发租约

2026-12-03已验证，依赖T13-09已退出。C10八条合同及C03至C10审计核1342原件通过，
报告为`evolution-c10-acceptance`。本批生产未修改；旧完整双JDK各3729不包含本批
新方法或DispatchGateTest最新52场景，必须使用当前双JDK补充报告，不能将限定
435/457或各60称为当前完整库。

| 要求 | 实现与验收事实 |
|---|---|
| C10-01 执行门 | 每attempt签发，Pipeline在工厂/pre前claim；CLAIMED/FINISHED但NodeStarted未到的两个coordinator窗口整份拒绝，不能按QUEUED误判 |
| C10-02 整批围栏 | 原1000单租约竞争，新增40无效位置及三宽度各100整批竞争；失败无部分撤回/准入，资源拒绝不改变租约 |
| C10-03 工作登记 | 原WorkScope锁/phase/计数与单独取消/execute异常；新24首次/重试、两执行方式、取消/close/期限/PATCH，放行迟到worker后生命周期不增加 |
| C10-04 撤回确认 | 实际双目标逐个PostStop/许可确认，原预留/期限/owner竞态；旧attempt消耗和CANCELLED墓碑保留，新工厂只在合法确认后执行 |
| C10-05 重试与恢复 | 每次尝试独立租约；重试队列不是从未开始，普通PATCH精确TARGET_STARTED，原重试仍能成功；恢复READ/UNKNOWN WRITE及重授权边界保持 |
| C10-06 持久派发 | 首次/恢复PURE/READ/WRITE提交前ISSUED/效果/资源已保存而工厂不运行，14提交/取消/暂停/期限竞争及4真实派发强杀 |
| C10-07 跨owner撤回 | 原本地未退出事实与UNCLAIMED_REVOCATION分开保存，18档案/11预留组件拒绝伪造，4真实撤回强杀及14竞争保原候选/额度/epoch |
| C10-08 JAR与成本 | 新2静态排队消费者、全部宿主158；3独立JVM当前普通图12场景7200样本、分位数/45原件/328源码/当前制品来源核验，关闭Merak线程0 |

首批组件/队列74、JDK17相邻435及JDK21扩大457通过；最后两个消息窗口补入后，
最新Gate52与8协调器双JDK各60通过。借用池队列配置遗漏导致的首次2错误原件
保留，修正未改变公共启动校验或生产实现。

普通noop的合并P50约0.884ms/P99约2.147ms，跨fork分配估计中位数约53KB/run。
这是当前候选普通路径的成本记录，不能推断改造前后无回退或归因为Gate单个操作。
原benchmark的generated只在提交前生成固定图；不作为P10四模式、10000短运行/
2000取消/真实60分钟混合长稳证据。T13-11至24及CPU回退分析仍为必需范围。

## T13-11 排队撤回和运行后继改图

2026-12-03已验证，依赖T13-10已退出。正式C11八条合同经实现与断言审查，
`evolution-c11-acceptance`核1404原件通过。旧完整双JDK各3729加当前JDK17相邻
436/JDK21扩大838构成分层证据；新增180未在旧全库中执行。真实JAR新增8场景
双JDK通过，重建host-versions全部166通过，无生产修改。

| 要求 | 实现与验收事实 |
|---|---|
| C11-01 真实派发状态 | 首次ISSUED可整批撤回；CLAIMED/FINISHED及已执行过的重试拒绝，不依赖started消息是否到达 |
| C11-02 确认与重验 | 原逐项PostStop/许可归还、临时预留、attempt/job/hold期限及七owner竞争；确认后授权迟到不能越取消/期限 |
| C11-03 在飞实例 | 新108交叉六实际状态/三join/两入口/三scope；仅未来目标换代，在飞UUID/代际/attempt/冻结输入保持 |
| C11-04 join与数据 | 历史及随后输出正确接入，ANY winner/输入快照冻结，其它join不提前派发；绑定/schema/投影/失败合同保持 |
| C11-05 分支冻结 | 新72交叉go/skip/空选择、合法或非法修改、两分支/规划入口/三scope；原端口/输入保持，整份拒绝与SKIPPED零工厂 |
| C11-06 scope和拓扑恢复 | 根/FanOut/Loop隔离；原活动图、真实编译基线及冻结提案hash跨owner保持，两次恢复不重规划 |
| C11-07 撤回档案 | 10未确认/5已确认及冲突恢复，原预留/期限和未退出事实不伪造；C10四真实强杀及14竞争同生产原件复用 |
| C11-08 独立入口与成本 | 新8实际JAR两次公开接管保分支选择/期限/预算/UUID，旧epoch拒绝；完整166及同生产C10普通成本原件 |

失败原件保留：首次108项空usage夹具错误，第二批18匿名重试合同错误，修正后
当前双JDK均验证新增矩阵。C11只裁定安全撤回和在飞后继修改；T13-12至24全部
已启动效果停止、Agent/持久资格、最终性能/真实60分钟长稳与独立交付仍待退出。

## T13-12 停止确认与新代际替换（已验收）

依赖T13-11已退出。当前双JDK完整库各4187、重建全部宿主JAR186通过，C03至C12
精确审计核1257原件。以下八条需求已按实现及实际断言审查；成本另核当前普通
路径三独立JVM7200样本/329源码和实际制品，不将旧候选或局部通过替代本批证据。

| 要求 | 当前已核实现与断言 | 当前证据 |
|---|---|---|
| C12-01 真实停止证明 | AttemptStopProof分别核worker/Actor/pipeline/逐SDK；Future.cancel和额度废弃不是证明；原同步阻塞及executeAsync未返回测试保持旧栈 | 双JDK全库4187 |
| C12-02 效果与默认权限 | allowStopping默认关闭；UNKNOWN/匿名/无显式WRITE合同不停止，WRITE正常完成/早期已完成写不能变无效果取消；默认hash兼容 | 双JDK全库4187 |
| C12-03 控制树及历史 | 事件wait撤销、重试保FAILED/TIMED_OUT、FanOut/Loop/嵌套生成树逐后代确认，已关闭scope/先前attempt效果和共享leader-follower不遗漏 | 当前控制树及307 owner |
| C12-04 hold所有权 | 停旧控制节点先转交成员保护/继承较早TTL，关闭旧hold/region；跨父子兄弟同名scope不能释放或消费陌生租约 | 八控制源场景及hold/跨scope |
| C12-05 多目标竞争 | 新108双目标/READ与显式WRITE/两确认顺序/三scope，确认前后取消/close/CAS/TTL/撤权；零部分接纳、旧attempt/实例保持、迟到结果无效 | 双JDK各108 |
| C12-06 原拒绝原因 | 原12冲突及三通道红例证明ticket清理覆盖REVISION_CONFLICT；修复先发布原异常再抛出，6组件与108矩阵通过 | 全库及实际JAR4 |
| C12-07 持久确认与强杀 | 原确认前/后两次JDBC owner、未退出worker独立恢复合同、普通STOP意图/查询/确认事务、部分目标只重查未确认项、32提交竞争及16读写真实强杀 | 当前双JDK原件 |
| C12-08 独立入口与成本 | 新JAR4根/FanOut及读写原冲突原因；原ExecutionStopContractConsumerTest实际SDK已确认但方法仍阻塞时禁止替换 | 宿主JAR186及7200普通成本 |

覆盖率来自同build：JDK17行96.35%/分支80.04%，JDK21行96.34%/分支80.01%，
exec/class/源码均绑定。生成工具已完成批次4与在飞三事实12共16恢复也通过，但
其完整Agent验收仍由后续任务裁定。首次两批误设采集上限主动中断的1339局部
通过/退出143、首次映射误写14而实际32的审计拒绝均保留，不改写历史原件。

正式裁定见`evolution-c12-acceptance-final`；本批仅新增退出T13-12。最终四模式持久
负载/正式成本/真实60分钟长稳、CPU回退分析与独立交付仍分别验收，目标保持active。

## T13-13 Agent第六动作和协议（已验收）

依赖T13-12已退出。六条实现/断言核对后，`evolution-c13-acceptance`正式核1299原件
通过。生产无改动；原双JDK完整各4187加当前JDK17相邻166及边界4、JDK21相邻170
构成分层证据，旧4187不包含新增9场景，更新协议类只使用本次报告。重建binary/
sources/Javadoc后的全部host-versions消费者186通过，包含更新的HTTP兼容性断言。

| 条款 | 已核实现及实际断言 | 当前证据 |
|---|---|---|
| C13-01 六动作版本 | AgentActionCodec按type严格选择格式1/2；四模式JSON/schema往返，旧五动作在两套schema仍合法 | 当前双JDK协议18 |
| C13-02 纯数据边界 | 拒绝holdId/scope/factory/executor/宿主失败策略/期限/默认参数槽/混合正文、重复JSON字段/负数或浮点修订；PATCH不能注入参数 | 当前双JDK协议18 |
| C13-03 显式启用 | 旧Agent图hash/构造器/HTTP请求保持，禁用时GRAPH_PLANS_DISABLED；四模式ResponseContract核精确正文上限、超一字节及其它模式拒绝且零工厂 | 双JDK响应4及实际JAR |
| C13-04 能力与脱敏 | 固定任务/工具版本、schema/效果/限额/策略hash；Adapter映射固定且复制不可扩权，toString不输出正文 | 当前工具合同及真实HTTP |
| C13-05 业务恢复 | 原模型窗口/意图/预算和生成scope区分；私有工具父身份/组合/原轮次/invoke严格核对，坏帧不调用SDK/工厂 | 48来源帧/16窗口帧及JAR恢复16 |
| C13-06 独立入口 | HttpModelConsumerTest真实请求带能力/schema并返回新图；旧请求无两新字段，Consumer与生成工具恢复均来自公共JAR | 当前全部host-versions186 |

schema是动作信封描述，具体图的静态校验和能力验证仍由原编译器处理。首次选择
不存在的AgentResponseContractTest被采集器拒绝且0测试；失败原件保留，后续使用
实际类和新增边界类重跑。完整Agent执行、权限/审批与累计预算分别由T13-14至16
及后续持久任务逐条裁定，不能用协议通过代替运行时流程或最终资格。

## T13-14 Agent计划执行与反馈（已验收）

依赖T13-13已退出。七条实现与实际断言审查后，`evolution-c14-acceptance`正式核
1317原件通过。生产无改动，原双JDK完整各4187加当前双JDK相邻各32构成分层
证据，不将新增迟到8场景冒称包含在旧全库。新增独立JAR文件JDBC反馈8场景
分别在JDK17/21通过，重建全部host-versions消费者194通过。

| 要求 | 已核实现及实际断言 |
|---|---|
| C14-01 真实执行与固定源 | 固定宿主model绑定，四模式各1/3/9节点实际相加/反馈/原runId，单worker单物化许可；工具SDK真实参数结果进入下一轮 |
| C14-02 嵌套与隔离 | 四代实际再规划只问模型两次；三嵌套计划逐次原owner审批；删除外层agent.loop/未列任务被拒绝且零工厂 |
| C14-03 有限反馈与修正 | 超大输出显式outputOmitted；坏计划→修正沿用原token预算，连续错误耗尽repair；额度/权限/执行失败硬终止 |
| C14-04 反馈事务身份 | 真实after.plan key/hash/repair保存，JDBC重复幂等/冲突拒绝；封账后旧键可读、新键拒绝，业务预检核原轮次 |
| C14-05 固定源恢复与强杀 | 四模式生成scope两次JDBC owner恢复不重规划/重问；46真实强杀覆盖模型响应/冻结/接纳/合并/反馈/after.plan前后，原期限/费用/回执保持 |
| C14-06 迟到计划 | 新四模式乘取消/期限8场景：原费用真实结算、sealed/无预留未知费用，终态及nodes/topology/可选计量不变、零新操作/校验/工厂 |
| C14-07 独立恢复闭环 | 新文件H2四模式乘正确修正/再次错误8场景，两次公开接管保原反馈/repair额度/attempt/TTL/总期限，旧事件拒绝；新任务1或0、模型4或3且查询0 |

首轮迟到测试双JDK各8错误均来自夹具误将演进计量当必有；模型尚未给计划时隔离
scope未创建，计量为空合法，按原合同修正后通过，失败原件保留。未保存PURE叶
结果允许重放，不能把本批描述为任意任务exactly-once。T13-15至24全部权限/预算/
持久资格/观察/退休、CPU回退分析、最终性能/真实60分钟长稳与独立交付仍必需。

## T13-15 Agent权限审批及预算（已验收）

依赖T13-14已退出。七条源码/实际断言经审查，`evolution-c15-acceptance`核1319
原件通过。生产无改动，原双JDK完整各4187及C13/C14当前专项按精确测试源码
复用；新增24个消费者只属于本批JDK17专项及JDK21全部宿主218，不相加声称新全库。

| 要求 | 已核实现及实际断言 |
|---|---|
| C15-01 宿主能力和权限 | 确切task/tool版本及效果、实际schema与固定grant，继承/Agent两授权均须允许并取更小限额，慢策略不阻塞owner取消、异常脱敏 |
| C15-02 逐计划审批 | 原owner处理四模式及嵌套计划，绑定run/scope/轮次/代际、typed参数/mode/revision、策略/权限/expiry，跨轮或scope旧批准拒绝 |
| C15-03 实际参数审批 | 图批准后仍逐工具按真实绑定参数批准，五阶段及intent提交后SDK前再次授权/核期限，已证未调用退预留且不记未知效果 |
| C15-04 原同轮账本 | 原Invocation/AgentBudget/SessionState及类别/确切工具并发，多个组合节点和嵌套计划累计同轮调用；JDBC不清账，私有模板结构成本也计量 |
| C15-05 稳定键和未知效果 | 公共节点代际进SDK键，父重试不因私有新路径重发未知；取消后迟到只结算原费用，供应商COMPLETED/NOT_STARTED/UNKNOWN分别处理 |
| C15-06 原事务恢复 | 48真实来源帧/坏父attempt、代际、模型轮次/intent正反例；生成工具三事实16实际JAR恢复，Agent BEFORE_RECOVERY撤权在claim/全局准入前拒绝 |
| C15-07 独立审批闭环 | 新文件H2四模式乘六结局24：计划/两个工具等待共六次公开接管，原参数/hash/TTL/账本保持；40输出41必须新批准，旧hash/撤权/取消/过期不能第二写 |

本批不含新生产修复，也不把引擎公开接管称作进程强杀。审查发现生成工具审批及
SDK边界还缺专属真实强杀，已明确加入T13-20执行范围；现有AgentGraphCrashTest
覆盖模型计划与PURE叶/反馈，普通DurableAgentCrashTest工具路径不能替代新路径。
完整图资源、持久资格/强杀、CPU回退/正式成本、真实长稳和独立交付继续逐项验收。

## T13-16 图演进累计资源（已验收）

依赖T13-15已退出。八条源码与实际断言审查后，`evolution-c16-acceptance`核1321
原件通过。生产无改动，原双JDK完整各4187及现有专项按精确测试源码复用；新增
16个文件H2实际JAR场景在JDK17专项和JDK21全部host-versions234通过，不冒称新全库。

| 要求 | 已核实现及实际断言 |
|---|---|
| C16-01 统一累计 | 原run的proposal/validation/applied、定义节点边/正文/段/重写/深度代际与真实实例/attempt/临时预留区分；删除/失败/取消不退已耗预算，重复回执不重扣 |
| C16-02 递归成本 | 模板按声明递归而不乘潜在孩子，FanOut/Loop/私有组合/只改绑定都计成本；无工厂调用，整数与深度边界提前拒绝 |
| C16-03 精确上限 | PATCH六维48覆盖同步/异步与两策略；继续/重写递归精确及超一次、持久第二段恢复后第三段仍拒绝12 |
| C16-04 原全局预留 | 临时节点与原run/全局共享，成功只转累计一次，竞争/取消/CAS/撤权/关闭只退临时部分，sealed/旧epoch回调无效，原attempt与恢复记录分开 |
| C16-05 纯校验后准入 | 资源33/历史scope14及真实owner坏budget/cost/generation反例，先交叉档案/历史/候选再准入，失败回滚不发布半恢复计量 |
| C16-06 验证与hold来源 | 无效prepare/STOP跨两次JDBC接管耗尽原验证上限，确切attempt/policy/revision/kind及hold累计签发交叉核；旧静态格式1/空usage保持 |
| C16-07 确认计量 | 原CommittedRunView只发布已确认费用/结构，较早捕获帧不读后续状态；终态全局归零仍可查原累计，纯计数不持工厂 |
| C16-08 独立累计恢复 | 新四模式乘节点/边/正文/操作16：首图接纳后两次公开接管计量不变，首图结束后下一模型给第二份真实超限计划，applied保持1/生成2/预留0/无新工厂 |

首轮12失败来自过小单文档上限先触发既有结果字节合同，未进入第二计划；保留
失败原件，加入固定测试正文以留足正常回执额度后复验通过，不修改生产合同。
当前仅裁定统一资源及其原事务恢复。C17至24查询/全部持久资格/生成工具真实
强杀、正式成本/CPU回退、真实60分钟长稳和独立交付仍须逐项退出。

## T13-17 事件查询与诊断（已验收）

依赖T13-16已退出。八条源码/实际断言审查后，`evolution-c17-acceptance`核1347
原件通过。生产无改动，四个库测试和旧消费者加强实际字段脱敏，使用本批双JDK
各49证明当前断言，旧4187不代替。本批JDK17消费者16、JDK21全部宿主246通过。

| 要求 | 已核实现及实际断言 |
|---|---|
| C17-01 初始与有效图 | 初始plan不漂移，effectivePlan(scope)/按修订查询当前结构，四模式及旧句柄/静态路径，非法scope/revision/run游标拒绝 |
| C17-02 有界最新页 | 逻辑操作容量、更新序号分页、整页含游标包装字节，精确/少1/单条超限不推进；Unicode身份核实际UTF-8字节而非Java字符 |
| C17-03 实际数据脱敏 | 元数据精确白名单、结果仅引用、固定原因；asMap及独立ObjectMapper序列化整页/outbox核无配置/参数/结果/异常标记 |
| C17-04 事件与终态 | 原4事件环丢历史仍查最新，迟到不改终态；实际持久outbox页16无序号缺口/事件ID重复，恰四阶段且在run终态前 |
| C17-05 确认视图 | topology/usage/操作/事件同一已确认帧；较早capture不读后续内存，真实四修订JDBC提交阻塞及未知提交不提前发布候选 |
| C17-06 恢复与坏帧 | 七阶段两次JDBC保原序号，19坏phase/hash/source/owner/结果及账本错配拒绝；新公共JAR两次接管保原游标，恢复不重发旧事件 |
| C17-07 固定指标 | mode/phase/reason枚举，无run/hash/任务标签；重复回执不重计，恢复历史指标0，新终态只计1，已完成PATCH为0 |
| C17-08 独立持久查询 | 新四模式乘完成/失败/取消12：两次公开接管保UUID/hash/TTL/原序号，JSON精确页字节/字段白名单；PATCH结构完成不因未来失败/取消倒改，其余模式旧游标得到新终态 |

新流程全部使用公共JAR/API和文件H2，阶段事件从实际原outbox核对，不只靠最终
状态推断。此项不代替C18至24全部持久合同/复杂恢复/生成工具真正强杀/退休、
最终性能与真实长稳及独立交付，目标仍active。

## T13-18 持久格式与原子结构提交（已验收）

依赖T13-17已退出。九条源码/实际断言审查和`evolution-c18-acceptance`核1385
原件通过。两类格式测试加强实际内容断言，本批双JDK各266证明当前断言；新增
JDK17文件H2公共JAR事务16、JDK21全部host-versions262通过，生产无改动。

| 要求 | 已核实现及实际断言 |
|---|---|
| C18-01 请求与去重 | 四模式乘八状态JDBC两次接管，完整正文/参数数值默认槽/hold/原期限/回执及源身份保持；捕获不读后续变化，实际配置保存且异常不入档案 |
| C18-02 接纳档案 | manifest/hash/policy/递归及实例成本、scope前后修订与接纳次序冻结；42场景含失败/完成、坏档案和host变更，纯重编译零工厂 |
| C18-03 拓扑身份 | 49组件及6公共四修订链，保存实例/声明序/代际/墓碑与分支决定；捕获后改图/删除重建/旧消息及损坏原子拒绝 |
| C18-04 活动控制 | leader/follower、编译/授权/审批/执行及原时钟/暂存输出同Owner；审批消费再接管和公共真实Agent四模式不重问模型、不重扣预算 |
| C18-05 原资源与效果 | 原累计费用/恢复记录/临时预留区别，scope/控制/停止/效果交叉核；内部撤回/原TTL及未退出worker/SDK停止事实不被新epoch覆盖 |
| C18-06 原子提交 | Owner与不可变确认Frame同消息捕获，原StoreCommit一次保存checkpoint/received/outbox；QUEUED意图落盘后确认才调工厂，公开结构/费用/操作均为前一确认帧 |
| C18-07 故障竞争 | 四模式写前/后及提交中取消/暂停/期限零新派发，原派发queue/attempt期限矩阵；新JAR真实超时后仍写入，旧句柄不误发布，新owner按真实存储恢复 |
| C18-08 合同与收尾 | 持久编译核NONE/坏codec，生成任务和退役定义收尾在原存储执行面；终态阻塞保原业务状态，两次接管不重复收尾，坏区域上下文claim前拒绝 |
| C18-09 真进程与独立JAR | 既有四模式结构/派发/claim/结果50子JVM强杀原件；新增文件H2四模式乘确认/写前失败/写后丢回包/超时迟到写16，经两次公开接管保UUID/声明序/代际/原等待与费用，最终42且恰一个APPLIED |

首轮编译0测试和v2/v3/v4夹具失败全部保留，原因分别为错误API方法、误把排队
意图当执行、混用业务handler与内部checkpoint摘要域、缺少父回执显式结果合并。
修正测试后复验通过，未改变生产合同，不能将失败原件静默覆盖。

仅裁定持久格式与结构事务。C19复杂恢复/旧格式及旧hash兼容，C20生成ToolAdapter
审批/SDK意图/供应商效果但返回丢失/结果结算真实强杀，C21退休，以及最终性能/
CPU回退、四模式JDBC持续轮换、10000短运行/2000取消/真实3600秒长稳和独立交付
均仍必需；现阶段不冒称当前双JDK新全库或完整动态图已交付。

## T13-19 恢复及旧格式兼容（已验收）

依赖T13-18已退出。九条源码/实际断言审查后，`evolution-c19-acceptance`核C03至
C19的1423份原件，并重新执行真实P9来源辅助审计。本批双JDK各39，新JDK17实际
Agent四模式预检32、JDK21全部宿主294通过。生产未改，不相加称为新全库。

| 要求 | 已核实现及实际断言 |
|---|---|
| C19-01 原确切身份 | resume先核run/codec/GraphReference/hash/参数/状态和整数界，预检18场景0claim；根及动态孩子alias切新仍原确切版本 |
| C19-02 生成有效合同 | 活动scope/冻结候选/未执行递归模板按保存owner视图纯校验task/codec/manifest/成本及Agent会话，坏合同在全局资源及claim前拒绝，不误用PATCH旧定义 |
| C19-03 前后权限 | 原源scope/policy和冻结计划去重，BEFORE_RECOVERY在资源/claim前，claim后复核；已完成PATCH也查，新JAR四模式在claim内撤权保真实epoch+1，不伪造回滚 |
| C19-04 准备围栏 | 原worker/准备与原运行attempt预算、异常/队满/超时/取消/关闭/迟到允许与同runId后继准备；旧允许不claim或释放新资源，事件/SDK先过恢复授权 |
| C19-05 历史混合树 | FanOut两孩子各Loop两轮生成树、已关闭scope与退役父控制、原编译基线和多修订：原权限/操作/代际/费用不丢，允许/前撤权/claim内撤权均核 |
| C19-06 格式与时钟 | 旧无scopeHistory补完整来源，固定活动/结束四场景、capable与普通scope四场景、初始实例两场景均两次接管；原TTL/预算消耗停机，诊断从原确认业务状态重建 |
| C19-07 真旧交付 | 原P9 SHA核验的binary单独编译夹具与原codec桥，子JVM断言无演进API，static/FanOut活动结束/Loop活动结束/Agent六种实际事务及outbox；当前双JDK各两次公开接管保原hash/事件/全部scope/原等待且已保存工作不重跑 |
| C19-08 模型与效果 | 已保存模型/图不重问，完成工具不重发；按原键及COMPLETED/NOT_STARTED/UNKNOWN真实事实恢复，未知保费用停止；原审批/预算/TTL不刷新 |
| C19-09 独立预检 | 新JAR文件H2四模式乘八条件32：坏manifest/task合同/请求正文版本、缺codec/缺图、前后撤权；拒绝后清除注入，原帧两次接管沿旧v1，COMPLETED反馈后42、两模型10tokens、applied1 |

历史帧来源独立由`evolution-c19-historical-proof`核原binary/原报告/源/原类型编码
资源及两份当前测试输入，主审计实际重做，避免只核方法名。六种资源和失败原件
均保留：等待上限不匹配、非0修订直接create、普通JSON丢Long类型、诊断缺journal、
FanOut未收敛/Agent scope假设及错误注入路径均属夹具问题，未放宽生产校验。

C20生成ToolAdapter审批/SDK意图/供应商效果但返回丢失/结算真正子JVM强杀，C21
退休、C22完整组合消费者、最终性能与CPU回退解释、四模式JDBC持续轮换、10000
短运行/2000取消/真实3600秒混合长稳和独立交付继续，完整目标仍active。

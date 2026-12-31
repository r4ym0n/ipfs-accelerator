# 实验入口

命令从项目根运行。普通脚本使用 .venv/bin/python，驱动浏览器的子进程使用 .browser-env/bin/python。最新实验结果和限制见 [研究总报告](../../docs/REPORT.md)。此目录保留原路径以兼容脚本间的导入和历史命令。

| 研究问题 | 采集或验证脚本 | 复算脚本 |
|---|---|---|
| R203–206 事件预热与 10 分钟对照 | research/rounds/r206/live.py、reuse.py、burst.py | research/rounds/r206/stats.py、chart.py、docs/rounds/R206.md |
| R200–202 Pinata 与 Kubo 竞速 | services/field/logo.py、research/rounds/r201/live.py | research/rounds/r201/stats.py、docs/rounds/R201.md、docs/rounds/R202.md |
| R186–190 过载、退避、补块、候选版 | internal/engine 测试、research/rounds/r190/pair.py | research/rounds/r190/stats.py |
| R183–185 实时 Flap、多块、并发 | research/rounds/r183/live_pair.py、research/rounds/r184/bench.go、internal/engine/burst_test.go | research/rounds/r183/report.py、research/rounds/r184/report.py |
| R180–182 共享读取和 Compose | internal/engine/fallback_test.go、research/rounds/r181/pair.py、research/rounds/r182/compose.sh | research/rounds/r181/stats.py |
| R177–179 首次 499 | research/rounds/r177 下的 ipni.py、single.go、pair.py、match.py、raw.py、fallback.py、race.py | stats.py、table.py |
| R175–176 长尾无图和同机兜底 | research/rounds/r175/fixture.py、replay.py | research/rounds/r175/tail.py、size.py、analyze.py |
| 用户按链上事件首访 | ws_user.py、pump_chain.py | ws_metrics.py、p0_metrics.py |
| 在途复用与二次访问 | overlap.py | overlap_metrics.py |
| 来源领先与 HTTPS 合并 | source_probe.py、http_overlap.py | source_metrics.py、http_metrics.py |
| WS 提前调度 | ws_user.py、hint_loop.py | hint_metrics.py |
| 图片根直接发现 | logo_sources.py、logo_page.py | logo_metrics.py |
| 公开页面消息 | nats_page.py、nats_match.py | stream_metrics.py |
| 多平台同窗对照 | platform_round.py、bsc_round.py、public_pages.py | page_metrics.py |
| 列表数据核验 | check_list.py | list_metrics.py |
| Raydium 成对取图 | ray_live.py | ray_metrics.py |

## 只读复算示例

以下命令只读取已有数据，不启动新节点或订阅。

```sh
.venv/bin/python research/experiments/overlap_metrics.py runs/overlap-4_y3hicj/events.jsonl
.venv/bin/python research/experiments/ray_metrics.py runs/ray-live-gjourm_u/events.jsonl
```

[原 Linux 单机说明](README-linux.md) 对应早期独立发布目录。当前项目的构建流程以 [根 README](../../README.md) 为准。

### GMGN 公开市场观察

在测试 VM 并行运行 `.browser-env/bin/python research/experiments/gmgn_observe.py` 与 `.venv/bin/python research/experiments/logo_sources.py 51`。前者在独立临时 Firefox 中打开 Solana 首页并选择 Trenches，只汇总公开页面可见的行情和图片。后者建立独立的事件和 Kubo 基准。用 `python3 research/experiments/gmgn_compare.py <浏览器结果目录> <链上结果目录>` 复算。当前版本对应 R25，早期轮次有不同的观测时长和字段。DOM 表示页面上有布局的代币链接，不能据此断言来自 New 列。仅匹配 pump 后缀样本，缺少同对象字段的结果不用于确定图片归属。

### New 列直接观察

R26 使用 .browser-env/bin/python research/experiments/market_view.py 测量公开页面布局和状态。R27、R28 并行运行 .browser-env/bin/python research/experiments/new_column.py 与 .venv/bin/python research/experiments/logo_sources.py 78，按各自打印的目录运行 python3 research/experiments/column_compare.py <列观察目录> <链上目录>。时差输出依次为分母、负值个数、P50、P95，单位毫秒。exact 基于完整地址摘要，short 仅供检查。R27 没有细分来源和图片响应摘要，相关字段仅 R28 有效。页面布局与 R26 不一致时须重新核对采样位置。

### PumpDev 单源受控实验与 GMGN 行更新观察

R29、R31 用 LAB_P0=1 LAB_HINT=1 .venv/bin/python research/experiments/ws_user.py 95 --pumpdev-only --demand-control。加 --swap 反向启动。--demand-control 保留同版按需加速器，跳过 base 的预热队列。仅限隔离实验，两个新增参数默认关闭。不要并行开启多份实时订阅。结束后运行 python3 research/experiments/pump_ab.py <实验目录>，再运行 python3 research/experiments/ws_metrics.py <实验目录>/events.jsonl 检查完整性。

R32 在 R31 启动 12 秒后运行 .browser-env/bin/python research/experiments/new_column.py --render。python3 research/experiments/render_metrics.py <列观察目录> <实验目录> 用相同链上窗口复算。仅计一次请求、一个链接地址摘要、可取得响应体的图片路径，排除窗口外事件。ready 为完整地址与图片响应体同时可用的最早观测时刻，负值表示浏览器更早。

R34 运行 .venv/bin/python research/experiments/nats_match.py，复算 python3 research/experiments/nats_compare.py <stream-match 目录> runs/logo-keep-y15qlokn。仅观察页面默认订阅。

### 已知图片根的并发取图实验 R43–R50

R43 由 explore_live.py 在默认公开页面记录增量候选，只在单一地址和单一根时输出候选。访问受限立即结束。历史候选数据在 runs/projected-r44/public.jsonl，脱敏后没有 HAR 原帧、请求参数或会话。丢弃了重复记录，不能当作请求频率统计。

- .venv/bin/python research/experiments/image_ab.py 用 49 个历史样本实际读取，--reverse 交换两个节点的启动顺序和逐对角色。仅适合隔离测试环境。
- .venv/bin/python research/experiments/ray_demand.py 在 VM 用当前页面真实图片请求触发双根读取，--queue 让最多 3 对同时读取，--reverse 反向分组。全程计入排队时延。启动后等待程序自动关闭临时节点。
- python3 research/experiments/image_metrics.py runs/某轮目录 统计单轮。行 1 为顺序，行 2 为分配并行策略的全部请求，包含未取得预热名额的请求。
- python3 research/experiments/verify_image_runs.py runs/第一轮目录 runs/第二轮目录 核验 T0、请求配对和完整性。配对时差为并行减顺序。只在两个用户均成功时比较摘要和时差，所有用户保留在时限分母。

## R51–R60 隔离研究

在 VM 项目根目录操作。下面实验依赖原始运行目录，复算前先核对 runs/logs/r编号.log 首行路径。重新采集使用独立日志，保留原始路径以复核当轮结果。

- trace51/build.sh 构建附加计时二进制。profile51.py 回放，research_metrics.py 汇总分段和供块节点。
- cohort52.py 采集独立 processed 创建事件。cohort_metrics.py 统计累计 mint、完整读图和重复图片。
- http55.py 比较连接复用。before56.py 和 nats_page.py 的 --match-mint 需要与 cohort52.py 同窗。add56.py 验证本地重新 add。signal_metrics.py 复算。
- reserve58.py 回放并发压力。final60.py 运行前确保 R52 采集仍在写入，检查 T0 覆盖。pair_metrics.py 以对照在前、实验在后输出，差值为实验减对照，单位毫秒。
- region59.py 的 prepare 仅生成一次固定清单。按 R59 文档运行，跨地域复测保留两份独立结果。

diagnose60.py 复算 R60 覆盖、阶段差、在途年龄与双根首次子集。需完整的 R52 与 R60 事件文件。

## 图片直取

- R61 的 greeting61.py 只读匿名 WebSocket 问候，sources61.py 使用 .browser-env，公开浏览器观察与 logo_sources.py 120 同窗。bindings61.py 在本轮完成后增加忽略查询和片段内嵌路径的限制。direct61.py 运行 67 组历史实读，模拟图片根可用时间。复算 python3 research/experiments/direct_metrics.py runs/direct61-htdbsaw_。
- index61.py 在新一轮独立订阅前固定 R52 映射，只对命中者分流取图。direct_metrics.py 接收完整运行目录，输出对照、直接、配对差及冲突。两项实验都只在隔离环境运行。

R63 的 race63.py live / replay 分别做实时与历史提示对照，pipe63.py 核验独立进程重启，metrics63.py 按运行目录复算。运行条件与路径见 docs/rounds/R63.md。

## R64–R65 与研究树

R64 用 .venv/bin/python research/experiments/relay64.py 启动独立提示观测，python3 research/experiments/metrics64.py 复算。R65 依赖 R51 计时构建，再用 sh research/experiments/window65/build.sh 构建独立窗口实验版，.venv/bin/python research/experiments/window65/run.py 交换角色复测，python3 research/experiments/window65/metrics.py 汇总。原始数据目录与运行日志见两轮报告。

维护 research/experiments/research_tree.py 中的分支和证据后，执行 python3 research/experiments/research_tree.py 生成 docs/RESEARCH_TREE.md 与 docs/research-tree.html，执行 .browser-env/bin/python research/experiments/check_tree.py 检查交互与链接。

## R66–R68 旁路与同窗压力对照

- R66 使用 .venv/bin/python research/experiments/relay66.py，复算 python3 research/experiments/metrics66.py。发现与用户节点独立，两组的初始索引均源自 R52。
- R67、R68 共享一次三组试验，不重复计样本。先构建 R51、R65，再执行 sh research/experiments/mixed68/build.sh 生成实验版。用 .venv/bin/python research/experiments/mixed68/run.py 运行两轮，首行和第二行分别为两轮目录。原始日志 runs/logs/r67-68.log。复算 python3 research/experiments/mixed68/metrics.py 和 python3 research/experiments/mixed68/audit.py。仅在两轮均结束后汇总，切勿覆盖原始日志。实验程序需要历史清单与原始数据。

## R59 双出口复现

VM 项目根与香港独立目录各自需要 bin/checknode、bin/acceleratord、runs、Python 3.10 以上、OpenSSL 3 和同一个公开样本清单。香港目录下的 input.json 对应 docs/results/r59-input.json。两侧确认二进制与清单 SHA-256、系统时钟。使用同一个未来 Unix 秒 T，在各自目录运行 python3 research/experiments/portable59.py T，若脚本放在目录根则用 python3 portable59.py T。每 12 秒一组，首轮后自动退出。节点只绑定回环和私有 Unix socket。结果合并时只需取回 events.jsonl，运行 python3 research/experiments/paired59_metrics.py VM结果目录 香港结果目录 配对.csv。历史单端预检使用的是 region59.py，不能混入同步结果。

R69 使用 sh research/experiments/admission69/build.sh 生成实验二进制，.venv/bin/python research/experiments/admission69/run.py 做混合回放，python3 research/experiments/admission69/metrics.py 汇总。R70 完整预热服务和同机对照见 research/rounds/r70/README.md，用户基准依赖独立 processed 订阅。

R75 见 [无浏览器客户端与公开源](../../docs/rounds/R75.md)，入口 direct75.py、public75.py 与 mode75.py。

- [R76](../../docs/rounds/R76.md) 使用 research/rounds/r76/paired.py 和 stats.py 对比受控提前量下的 metadata 竞速。
- [R77](../../docs/rounds/R77.md) 使用 stream77.py、board77.py、match77.py 验证公开新币流。
- [R78](../../docs/rounds/R78.md) 使用 assist78.py、reader78.py 对照真实首访，stats78.py 统计，view78.py 和 check78.py 生成并验证离线报告。

- [R79](../../docs/rounds/R79.md) 真实提前量和按需对照见 research/rounds/r79。
- [R80](../../docs/rounds/R80.md) 用 timing80.py 在原件所在地计算公开交易消息与图片流时间差。

- [R81](../../docs/rounds/R81.md) 用 har81.py 离线解析用户 HAR，live81.py 和 stats81.py 做前瞻绑定验证。

- [R82](../../docs/rounds/R82.md) research/rounds/r82/combo.py 做三组前瞻验证，stats.py、combined.py、view.py 与 check.py 负责统计及可视化。
- [R83](../../docs/rounds/R83.md) early83.py 在本地复查更早图根。[R84](../../docs/rounds/R84.md) research/rounds/r82/retry84.py 定向复核香港超时样本。
- [R85](../../docs/rounds/R85.md) 和 [R86](../../docs/rounds/R86.md) 使用 research/rounds/r85/build.sh 单独编译实验旁路，trial.py 的 ab 与 join 分别测短间隔重试和在途复用。stats.py 与 detail.py 读取每个窗口目录。
- [R87](../../docs/rounds/R87.md) research/rounds/r87/build.sh 与 run.py 负责独立编译和进度触发。[R88](../../docs/rounds/R88.md) cross.py 生成互换实验，stats.py 和 audit.py 核对用户结果与块时序。[R89](../../docs/rounds/R89.md)、[R90](../../docs/rounds/R90.md) 用 network.py 复算两个对端的实际回复和阶段耗时。[R91](../../docs/rounds/R91.md) 为 live 实时窗口。

- [R92](../../docs/rounds/R92.md) research/rounds/r92/build.sh 建独立连接，stats.py 做连接关联。[R93](../../docs/rounds/R93.md) research/rounds/r93/build.sh 增加小块探测。[R94](../../docs/rounds/R94.md) 与 [R95](../../docs/rounds/R95.md) 用 run3.py 和 summary.py 比较三路。
- [R96](../../docs/rounds/R96.md) research/rounds/r96/race.py 实现分阶段请求，loop.py 记录连续窗口，summary.py 与 audit.py 区分完整度、启动邻居及探测重叠。
- [R97](../../docs/rounds/R97.md) research/rounds/r97/run.py、third.sh、stats.py、late.py 负责 Filebase 实时对照和晚到匹配。[R98](../../docs/rounds/R98.md) discover.py 与 index_stats.py 反查 IPNI。[R99](../../docs/rounds/R99.md) transport.py 与 transport_stats.py 对照三种传输。

- [R100](../../docs/rounds/R100.md) research/rounds/r100/bounded.py、build.sh、discover.py、watch.py 实现 DHT 采集。[R101](../../docs/rounds/R101.md) profile.py 与 [R102](../../docs/rounds/R102.md) pinpath.py 复算历史数据。[R103](../../docs/rounds/R103.md) shortlist.py、verify.py、stats.py 验证留出根。[R104](../../docs/rounds/R104.md) select_peer.py 生成实验入口。[R105](../../docs/rounds/R105.md) research/rounds/r105/compare.py、inspect_win.py 核对第三路。

- [R106](../../docs/rounds/R106.md) research/rounds/r106/quic.sh、compare.py、pairs.py 核对两种传输。[R107](../../docs/rounds/R107.md) research/rounds/r107/build.sh 生成独立 HTTP 竞速版本，test.sh 验证 CID 校验和限流。[R108](../../docs/rounds/R108.md) research/rounds/r108/build.py 和 build.sh 并行观测 DHT。[R109](../../docs/rounds/R109.md) research/rounds/r109/build.py、cost.py、view.py、check.py 与 repeat.py 管理实时对照和复测。

- [R110](../../docs/rounds/R110.md) research/rounds/r110/check.py、complete.py 单 CID 诊断。[R111](../../docs/rounds/R111.md) research/rounds/r111/goal.py、export.py、test_goal.py 核对完整加载。[R112](../../docs/rounds/R112.md) research/rounds/r112/build.py、gaps.py 区分 URI 覆盖与两阶段等待。

- [R113](../../docs/rounds/R113.md) research/rounds/r113/classify.py 分类。[R114](../../docs/rounds/R114.md) research/rounds/r114/accept.py 将失败计入分位数，httpsleg.py 复用 HTTPS 连接。

- [R115](../../docs/rounds/R115.md) research/rounds/r115/report.py、tail.py 和 test_report.py 导出并验证全量分位数、首次图片与失败分类。

- [R116](../../docs/rounds/R116.md) research/rounds/r116/stages.py 计算两阶段预算。[R117](../../docs/rounds/R117.md) research/rounds/r117/launch.sh 启动一次独立预热服务。[R118](../../docs/rounds/R118.md) research/rounds/r118/push.py、measure.py、report.py 分析相同取块程序下的预取。

- [R119](../../docs/rounds/R119.md) research/rounds/r119/slotwatch.py、analyze.py、report.py 核对时间与全量结果。[R120](../../docs/rounds/R120.md) research/rounds/r120/path.py 复算赢家分组。[R121](../../docs/rounds/R121.md) research/rounds/r121/build.py、paired.py、test_tls.py 核验 TLS 提前建连。

- [R122](../../docs/rounds/R122.md) research/rounds/r122/pair.py 和 stats.py 核对根块握手耗时。[R123](../../docs/rounds/R123.md) research/rounds/r123/lookup.py 核对公开 mint 接口。

- [R124](../../docs/rounds/R124.md) research/rounds/r124/watch.py 与 stats.py 追踪广告。[R125](../../docs/rounds/R125.md) research/rounds/r125/join.py 关联同窗事件。[R126](../../docs/rounds/R126.md) research/rounds/r126/publish.py、lag.py、report.py 比对发布端时间并生成报告。

- [R127](../../docs/rounds/R127.md) research/rounds/r127/position.py 回放位置过滤。[R128](../../docs/rounds/R128.md) research/rounds/r128/build.py 独立验证。[R129](../../docs/rounds/R129.md) research/rounds/r129/probe.py、small.py 受限抽样。[R130](../../docs/rounds/R130.md) research/rounds/r130/known.py 正样本核验。[R131](../../docs/rounds/R131.md) research/rounds/r131/live.py、outcome.py、report.py、check.py 独立预取、关联与离线报表。

- [R132](../../docs/rounds/R132.md) research/rounds/r132/follow.py 与 check.py 核对窗口后到达的 PumpDev 提示、真实原图和链上创建事件。

- [R133](../../docs/rounds/R133.md) [分时运行](../rounds/r133/README.md)，research/rounds/r133/loop.py 和 summarize.py 采样及延迟匹配。
- [R134](../../docs/rounds/R134.md) 广告页长与预过滤，共用 ad_replay.py。
- [R135](../../docs/rounds/R135.md) Pinata 广告批次与顺序，共用 ad_replay.py。
- [R136](../../docs/rounds/R136.md) 原图哈希与 metadata 时间关联，共用 ad_replay.py。
- [R137](../../docs/rounds/R137.md)、[R138](../../docs/rounds/R138.md)、[R139](../../docs/rounds/R139.md) [广告预热与独立节点验收循环](../rounds/r137/README.md)。
- [R140](../../docs/rounds/R140.md) [抽样位置留窗复核](../rounds/r137/holdout.py)。
- R141–R147 覆盖广告、HTTPS 与现场验证，见 [发布说明](../../deploy/production/README.md) 及 [R147](../../docs/rounds/R147.md)。
- [R148](../../docs/rounds/R148.md) 外接 Kubo、日志与 SQLite 交替回放。
- [R149](../../docs/rounds/R149.md) Compose 首次启动及模板一致性。
- [R150](../../docs/rounds/R150.md) 外部 Kubo 引导节点追加与去重。
- [R151](../../docs/rounds/R151.md) 加速器自主预连及三源供块统计。
- [R152](../../docs/rounds/R152.md) 外接 Kubo 同事件对照，research/rounds/r152/pilot.sh 和 report.py。
- [R153](../../docs/rounds/R153.md) 第三路供块及完整请求复算，research/experiments/r153_peer.py。
- [R154](../../docs/rounds/R154.md) 在线及离线在途读取，research/rounds/r154/check.py 和 stats.py。
- [R155](../../docs/rounds/R155.md) BSC Flap 与双链接入，services/field/bsc.py 和 check.py。
- [R156](../../docs/rounds/R156.md) 可选只读入口真实对照，research/rounds/r156/pilot.sh 与 report.py。
- [R157](../../docs/rounds/R157.md) 在途请求失败恢复，research/rounds/r157/replay.py 与 report.py。
- [R158](../../docs/rounds/R158.md) 香港双链空仓入口测试，research/rounds/r158/。
- [R159](../../docs/rounds/R159.md) 同源连接复测及分链摘要，research/rounds/r159/。
- [R160](../../docs/rounds/R160.md) 异常 CID 双出口根块核验，research/rounds/r160/。
- [R161](../../docs/rounds/R161.md) 首包超时和目录路径回放，research/rounds/r160/directory.py 和 research/rounds/r161/。
- [R162](../../docs/rounds/R162.md) 合约与原图核验，research/rounds/r162/resolve.py、dag.py、cold.py、routes.py。
- [R163](../../docs/rounds/R163.md) 大图限额串行复测，research/rounds/r162/lab8.sh、serial.py、stats.py。
- [R164](../../docs/rounds/R164.md) 页面小图路径，research/experiments/logo_har.py。
- [R165](../../docs/rounds/R165.md) 目录路径回放 research/rounds/r165/。
- [R166](../../docs/rounds/R166.md) 直图和 Range 同源对照 research/rounds/r166/。
- [R167](../../docs/rounds/R167.md) 渐进 JPEG、原始块验证和双尺寸服务 research/rounds/r167/。
- [R168](../../docs/rounds/R168.md) BSC 实时双平台，research/rounds/r168/。
- [R169](../../docs/rounds/R169.md) 连接共享与双源，research/rounds/r168/pooled.py、stats.py。
- [R170](../../docs/rounds/R170.md) 缩略图实现对照，research/rounds/r170/。
- [R171](../../docs/rounds/R171.md) 创建事件和浏览器同步观测，research/rounds/r171/browser.py、watch.py、revisit.py。
- [R172](../../docs/rounds/R172.md) requestId 预取与核对，research/rounds/r171/watch.py、audit.py、report.py、replay.py。
- [R173](../../docs/rounds/R173.md) 隔离预取服务 research/rounds/r173/pilot.py。
- [R174](../../docs/rounds/R174.md) 两小时实测 research/rounds/r173/report.py。

R192–193 · research/experiments/r193.py 仅在隔离 VM 运行，需要 runs/r193 下的 seeded、acceleratord 与 R162 样本索引，使用 30501、30880、28080。见 docs/rounds/R193.md。

R194 · services/field/ab.py，启动和指标见 deploy/production/README.md 的同源 A/B 测速。

R195–197 · 读写分离测试见 internal/engine/writeback_test.go，双节点实测见 services/field/isolated.py 和 docs/rounds/R197.md。

R198 · 已有旁路升级和 ab 复测，见 deploy/production/README.md 和 docs/rounds/R198.md。

R199 · VM runs/r199/check.py 和 live.py，监听测试和原 ab 路径统计见 docs/rounds/R199.md。

- [R207 DAG-PB 批量取块和原图校验](../../docs/rounds/R207.md) · internal/engine/dagfast_test.go

- [R208 历史根回放](../../docs/rounds/R208.md) · research/rounds/r208，原始输入及响应仅保留在 VM。

- [R209 · 单端口与自动分流功能验证](../../docs/rounds/R209.md) · research/rounds/r209

- [R210 · 香港统一入口，事件立即请求](../../docs/rounds/R210.md) · research/rounds/r209

- [R211 · 香港历史慢图直接访问](../../docs/rounds/R211.md) · research/rounds/r209

- [R212 · 大图识别与二次请求](../../docs/rounds/R212.md) · research/rounds/r209

- [R213 香港 10 分钟对照](../../docs/rounds/R213.md) · research/rounds/r209/live.py

- [R214 原路径离线预热验证](../../docs/rounds/R214.md)

- [R215 配置分组与生效检查](../../docs/rounds/R215.md) · tests/field/test_features.py

- [R216 部署配置迁移](../../docs/rounds/R216.md) · tests/field/test_features.py

- [R217 配置默认值](../../docs/rounds/R217.md) · tests/field/test_features.py

- [R218 · 热点 Provider 地址分型](../../docs/rounds/R218.md) · research/rounds/r218

- [R219 · 双出口定向连接](../../docs/rounds/R219.md) · research/rounds/r218

- [R220 · 单 Peer 取齐能力](../../docs/rounds/R220.md) · research/rounds/r218

- [R221 · V3 HTTP 与 Bitswap](../../docs/rounds/R221.md) · research/rounds/r218

- [R222 · 双源、三源、五源回放](../../docs/rounds/R222.md) · research/rounds/r218

- [R223 · 批量调度与热点来源](../../docs/rounds/R223.md) · research/rounds/r218

- [R224 · 原图预热的整文件补块](../../docs/rounds/R224.md) · research/rounds/r218

- [R225 · 增强入口目录图片](../../docs/rounds/R225.md) · research/rounds/r218

- [R227 · 长尾缺口复核](../../docs/rounds/R227.md) · research/rounds/r218

- [R228 · 香港 RC.6 新币 A/B](../../docs/rounds/R228.md) · research/rounds/r218

- [R229 任务分级与接管](../../docs/rounds/R229.md) · internal/engine/task_test.go
- [R230 真实 CID 接管回放](../../docs/rounds/R230.md) · research/rounds/r229/

- [R231](../../docs/rounds/R231.md) 与 [R232](../../docs/rounds/R232.md) 使用 [replay.py](../rounds/r231/replay.py) 和 [summary.py](../rounds/r231/summary.py) 复测慢 CID、隔离双节点解码、广播接入。

- [R233](../../docs/rounds/R233.md) 使用 research/rounds/r231/replay.py 的 LAB_ROUND、LAB_SECONDS 和 LAB_REPEAT 开关。[R234](../../docs/rounds/R234.md) 与 [R235](../../docs/rounds/R235.md) 为香港 Pinata 原图对照，[R236](../../docs/rounds/R236.md) 为两地原图重读回归。

- [R237](../../docs/rounds/R237.md) 复算 R233、R235 的分段延迟与 Peer 采样。

- [R238](../../docs/rounds/R238.md) 和 [R239](../../docs/rounds/R239.md) 使用 [单实例分时测试](../rounds/r238/run.sh)，Kubo 常驻且只切换预热器。

- [R240](../../docs/rounds/R240.md) 使用 research/rounds/r240/tail.py 与 report.py 复算 R239 超时和新节点回放。

- [R241](../../docs/rounds/R241.md) 使用 [图片提示回归](../../tests/field/test_image_hints.py) 验证双字段和跨来源去重。

- [R242](../../docs/rounds/R242.md) 多 Kubo 竞速独立原型补录；脚本保留在 research/rounds/r194，构建和复算入口为 build.sh、live.py、feed.py、feed_report.py。

- [R258](../../docs/rounds/R258.md) 当前 main 下载层 Kubo/加速器完整 A/B；核心 harness 在 research/rounds/r258。
- [R259](../../docs/rounds/R259.md) 竞速输家取消与 per-flight 传输记账；复用 research/rounds/r258 harness。
- [R260](../../docs/rounds/R260.md) metadata 派生图片继承关键路径优先级；复用 research/rounds/r258 harness。
- [R261](../../docs/rounds/R261.md) confirmed metadata→image 预热容量对齐；入口为 research/rounds/r261/bench_confirmed.py。
- [R264](../../docs/rounds/R264.md) exact-want 动态 provider 延迟激活实时原型；入口为 research/rounds/r264/live_dynamic.py 和 analyze.py。
- [R265](../../docs/rounds/R265.md) warm HTTP readd 本地 UnixFS importer benchmark，research/rounds/r265/bench_readd.py；依赖 LAB_PREHEAT_RPC=1 的隔离 embedded Kubo。
- [R266](../../docs/rounds/R266.md) verified writeback 有界并行 benchmark，复用 research/rounds/r265/bench_readd.py 的 `--body-file` 大 DAG 对照。
- [R267](../../docs/rounds/R267.md) depth-1 UnixFS leaf 并行构造 benchmark，复用 research/rounds/r265/bench_readd.py 与 R266 大 DAG 对照。
- [R268](../../docs/rounds/R268.md) 流式 CAR 验证与写回重叠 benchmark，入口为 research/rounds/r268/bench_stream_car.py。
- [R269](../../docs/rounds/R269.md) readd 流式 leaf 构造与 speculative 写回 benchmark，入口为 research/rounds/r269/bench_stream_readd.py。
- [R270](../../docs/rounds/R270.md) demand 冷读 trustless HTTP 竞速 benchmark，入口为 research/rounds/r270/bench_demand_race.py。
- [R271](../../docs/rounds/R271.md) warm HTTP production-shaped 对照与 HTTP lane 流量记账；实时 harness 复用 research/rounds/r264/live_dynamic.py，分析入口为 research/rounds/r271/analyze_warm.py。
- [R272](../../docs/rounds/R272.md) 生产形 IPNI entries fresh-first shadow 实时测量；入口为 research/rounds/r272/production_shadow.py 和 analyze_intake_lead.py。
- [R273](../../docs/rounds/R273.md) gateway 旧 Filebase fallback 硬切收口；验证入口为 internal/engine gateway/trustless 测试与 tests/field 配置测试。
- [R274](../../docs/rounds/R274.md) 大 DAG Bitswap sliding window benchmark，入口为 research/rounds/r274/bench_dag_concurrent.py；顺序调试入口为 bench_dag_sliding.py。
- [R275](../../docs/rounds/R275.md) Solana pre-execution intake 竞速与 image CID 领先量；入口为 research/rounds/r275/observe_image_lead.py、analyze_image_lead.py、analyze_source_race.py。
- [R276](../../docs/rounds/R276.md) IPNI 可见性到链上交易时间差拆解；入口为 research/rounds/r276/observe_upload_gap.py 和 analyze_upload_gap.py。
- [R277](../../docs/rounds/R277.md) IPNI+链侧 union 同窗实测与 image CID 协议拆解；入口为 research/rounds/r277/observe_union_lead.py、analyze_union_lead.py、observe_board_new.py、analyze_board_new.py。
- [R278](../../docs/rounds/R278.md) trustless transport union 下载实测；入口为 research/rounds/r278/live_transport_union.py、analyze_transport_union.py、bench_transport_union.py。
- [R279](../../docs/rounds/R279.md) 创建流程插件可预计算 image CID 的上传格式复核；入口为 research/rounds/r279/verify_prehash.py 和 hash_unixfs.go。
- [R280](../../docs/rounds/R280.md) 普通 Solana logsSubscribe baseline 的 passive union 复测与未命中分解；入口为 research/rounds/r277/observe_union_lead.py、analyze_union_lead.py。
- [R281](../../docs/rounds/R281.md) fallback 普通文件响应本地 readd；入口为 research/rounds/r281/probe_metadata_gateways.py、analyze_metadata_gateways.py，并复用 research/rounds/r278/live_transport_union.py、analyze_transport_union.py、bench_transport_union.py。
- [R282](../../docs/rounds/R282.md) P2P 被动通道探测：Amino DHT provider 覆盖与 Bitswap wantlist 嗅探；入口为 research/rounds/r282-p2p/dhtprobe 和 research/rounds/r282-p2p/wantsniff。
- [R283](../../docs/rounds/R283.md) metadata fallback plain+CAR 小负载竞速；入口为 research/rounds/r283/probe_metadata_fallbacks.py、analyze_metadata_fallbacks.py、analyze_metadata_race.py，并复用 research/rounds/r278/live_transport_union.py。
- [R284](../../docs/rounds/R284.md) legacy CIDv0 readd 流式叶块与裸 image CID 关键路径；入口为 research/rounds/r284/bench_bare_image_lead.py，并复用 research/rounds/r269/bench_stream_readd.py。
- [R285](../../docs/rounds/R285.md) wantlist 嗅探 intake 生产形态同窗实测；入口为 research/rounds/r277/observe_union_lead.py 的 --want-feed 与 cmd/wantsniff。
- [R286](../../docs/rounds/R286.md) 本地 Kubo 离线仓库竞速；入口为 research/rounds/r286/bench_local_lane.py 和 probe_public_pinata.py，并复用 research/rounds/r269/bench_stream_readd.py 做冷 miss 开销对照。
- [R287](../../docs/rounds/R287.md) 分类库因果命中、want 网格稳定性与 DHT 时延同窗测量；入口为 research/rounds/r287/dhtpoll、analyze_r287_extra.py，复用 research/rounds/r277/observe_union_lead.py。
- [R289](../../docs/rounds/R289.md) hot-peer fleet 同窗正式测量：want 覆盖 63.7%、sighting ≥500ms 达标 46.2%、转化瓶颈分解；入口为 research/rounds/r277/obs_r289.py（observer patch：fleet 行原始时间戳）与 analyze 扩展，复用 analyze_union_lead.py。
- [R291](../../docs/rounds/R291.md) 主动重试转化复测：sighted→validated 转化率口径确立、分钟级复制滞后定位；入口复用 R289 工具链。
- [R288](../../docs/rounds/R288.md) 在线 Kubo 网络竞速与 4MiB+ copycat 覆盖；入口为 research/rounds/r288/live_kubo_network.py、analyze_kubo_network.py，并复用 research/rounds/r286/bench_local_lane.py 与 research/rounds/r269/bench_stream_readd.py。
- [R290](../../docs/rounds/R290.md) 额外 trustless 网络 lane 与静态 WPt peer 反证；入口为 research/rounds/r290/live_extra_gateway.py 和 analyze_extra_gateway.py。
- [R292](../../docs/rounds/R292.md) wantsniff loopback cache 的 engine 边际收益反证；入口为 research/rounds/r292/live_wantsniff_loopback.py 和 analyze_wantsniff_loopback.py。
- [R294](../../docs/rounds/R294.md) RC.6 生产形 30 分钟原生对照；入口为 research/rounds/r294/live_rc_native.py 和 analyze_live_rc_native.py。
- [R293](../../docs/rounds/R293.md) 转化缺口分解：dag-pb 形状分类失败是全部瓶颈（v0 0/148 vs raw 65/72），复制滞后假设死亡；入口 research/rounds/r293/conversion.py。
- [R295](../../docs/rounds/R295.md) dag-pb 修复验证（转化率 80%）与 pinata 限流覆盖塌陷分解；入口 research/rounds/r295/northstar.py。
- [R296](../../docs/rounds/R296.md) 大型 raw-leaf DAG 逆序 Bitswap 叶块调度负结果；入口为 research/rounds/r296/reverse_large_dag_probe.py 和 analyze_reverse_large_dag.py。
- [R298](../../docs/rounds/R298.md) 大型 image DAG leaf/range HTTP 专项负结果；入口为 research/rounds/r298/live_leaf_http.py 和 analyze_leaf_http.py。
- [R300](../../docs/rounds/R300.md) metadata CID handoff→hash-verified 原图 ready ≤5s 北极星多窗审计；入口为 research/rounds/r300/northstar_audit.py 和 analyze_northstar_audit.py。

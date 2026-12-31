"""Render both research indexes from one reviewed outline. Fail on missing or duplicate rounds."""
import html,re
from pathlib import Path
from collections import Counter
DOC=Path(__file__).resolve().parents[2]/'docs'
base=[
('能否把原 CID 主动送入节点？','lab/REPORT.md','隔离容器导入 CAR 后，按原 CID 离线读回并比较字节。Boxo 无请求收块 6/6 到达、0/6 保存，主动请求后 6/6 可复读。受控推送采用校验后导入。'),
('能否从 P2P 获知未知新币？','lab/REPORT.md','IPNI 广告中 93 个事后关联图片根有 20 个匹配，4 个早于事件。缺少 mint 绑定。DHT 和广告保留作路由研究。'),
('已知 CID 应向谁请求？','lab/REPORT.md','早期索引选点后的 55/55 根均指向同一 Pinata Bitswap 对端。保留定向连接，跨窗口验证见 R54。'),
('如何区分写入、就绪与用户首访？','WS_BENCHMARK.md','合并前的双文件离线确认、合并后的 Processor 就绪以及用户真实 GET 终点不同。后续以独立通知为 T0，计入解析、排队和超时。')]
tree=[
('发现新币','什么时候能知道该取哪张图？',[
('链上与平台事件',[1,29,31,56],'保留','R56 中 PumpDev 匹配 63 个，58 个比 processed 先到。要分开测通知提前量与图片可用时间。'),
('HTTP 与图片代理',[2,3,4,5,17],'低优先','R05 中匹配的 17 个页面根仅 1 个早于用户发起取图。页面能给根，但常常来不及。'),
('NATS 与 Advanced',[6,7,8,30,33,34,35,57,73,74,75,80,81],'待验证','R57 详情页 homeFeedNew 仅匹配 2/55，均晚到。香港详情页收到 24 条 homeFeedNew，同期新币匹配 0/44。R81 新 HAR 15 个 IPFS 样本均先有图片再订阅交易。'),
('Pump.fun 新币流',[9,36,37,43,61,77,78,83],'已实测','香港纯脚本 62 个提示匹配，但仅 3 个赶在 metadata 前，500 ms 两组均完成 54 个。')]),
('筛选平台','哪些网站真的给出了可验证的原图？',[
('GMGN 新币列和热搜',[10,20,21,22,23,24,25,26,27,28,32,41],'预览可用','R28 的 22 对 WebP 与原图摘要均不同。可独立评估预览，不能当作原 CID 的字节。'),
('Axiom、Padre 和 DEX Screener',[11,12,13,42],'待验证','Axiom 访问受限，Padre 未验证新币列更新。缺失观测不能按零命中处理。'),
('BSC 现场版',[155],'v0.1.7','Flap WS 10/10、RPC 11/12，成功的 21 条均已复读。'),
('Four.meme 与 Flap',[14,15,38,40],'待验证','Four.meme 列表含图片路径，Flap 榜单有图片根。历史榜单不足以证明领先创建通知。'),
('Raydium 双根来源',[16,18,19,39],'限制预热','LaunchLab 历史 265 个 mint 中 102 个有双根。R18–19 全量预热未改善 10 秒完成率。')]),
('验证直接取图','哪一步可以安全地省掉？',[
('已知图片根的历史对照',[44,45],'保留','同一批根交换角色，检验跳过串行等待的机会。历史已知答案不代表真实来源命中率。'),
('页面触发的并行下载',[46,47,48,49,50],'限制预热','低并发首秒出现收益，排队与并发会影响结果。R48 记录读取失败，T0 为页面请求。'),
('重复图片与可信映射',[52,53,62],'保留','累计 1069 个 mint。R62 事先固定 192 个映射，实时命中 7/56，配对中位节省 261 ms。'),
('独立生成图片提示',[64,66],'保留','R64 观察到提示中位提前 247 ms。R66 同机实时投递，65 对中 47 对更快，配对中位节省 105 ms，10 秒内完成数持平。'),
('Logo 与 metadata 竞速',[200,201,202,204,205],'香港/VM','metadata 1 秒覆盖 18 → 35，原图本地转码单例 442 ms；付费预算和连接复用只作受控验证。'),
('事件预热与统一增强入口',[203,206,209,210,211,212,213],'双出口','香港 102 对中用户等待 P95 3063 → 888 ms；统一入口 35 个事件 1 秒 14 → 34，慢图 5 秒 32 → 45。'),
('目录图片与原路径预热',[214,225],'VM','真实图片路径离线重启后可读，增强入口按文件名解析并拒绝路径遍历。')]),
('缩短网络等待','怎样更快拿齐可验证的块？',[
('筛选机会与发布时序',[141,142,143],'已复算','90 次漏选中 75 次在同页选错。理想 head 时间仅再增加 3 个机会。'),
('实时事件源与直连竞速',[244,245,250,254,279],'VM','PumpDev 对 104 个唯一 metadata 全部先到，PumpPortal 滞后 P50 171.87 ms；早触发加三路竞速使 32/47 在 PumpPortal 前解析 image CID。R245 更正 IPNI 口径：DHT 36/36 首次查询有 provider，Pinata delegated routing 34/36 百毫秒级可见，公开 entries 覆盖/时效均不足以作主触发。R249 主动感知确认 PumpDev 领先 direct chain P50 232.73 ms，BSC pending 成本高不建议；entries/head 主要慢在广告链引用/可见前。R250 现场版双链 WS 使首次 seed 后 copycat exact metadata 命中 P50 降至 9–10 ms。R254 发现 Flap wrapper calldata 的交替 XOR 编码，IPFS 创建 50/50 可提取并 exact match；公共 RPC 全块扫描中位反而晚 44 ms 且成本约 3.5 Mbps，只有私有/近端 fullnode 或 txpool 源端过滤值得继续。R251 表明 DAG batch 只应自适应启用：Pinata root 尾部 mean 805.6→623.0 ms，但 WN6 root 反而 105.5→118.5 ms；额外 Filebase Bitswap peer 0/18 成为 root winner。R279 复核 200/200 真实 image CID 可由标准 UnixFS importer exact 预计算，创建流程插件因此可在上传前/上传中产出 speculative hint。'),
('HTTPS 与尾延迟',[144,145],'原型','提前获取依赖可信信号。按真实请求跟踪常驻就绪率。'),
('DAG-PB 批量与文件兜底',[207,208,224,251,265,266,267,268,269,274,281,284,286],'可选','批消息减少真实往返，42 个历史根 5 秒 13 → 24；整文件补块 8/8 字节一致。R251 表明 batch 只应自适应启用：Pinata root 尾部 mean 805.6→623.0 ms，但 WN6 root 反而 105.5→118.5 ms；额外 Filebase Bitswap peer 0/18 成为 root winner。R284 把流式 readd 扩展到 legacy CIDv0 DAG-PB leaves，4MiB/17-block 对照 8/8 更快，wall median 179.62→146.825ms；裸 CID metadata image 引用也纳入内部派生。R286 对 copycat miss 但本地 Kubo 已有 verified blocks 的重复内容并发 offline 本地仓库 lane，4MiB legacy CIDv0 重启复取 6/6 更快，wall median 142.9→22.285ms。'),
('热点 Provider 与 HTTP 补充',[218,219,220,221,222,223,227,252,253,258,264,270,271,273,278,283,288,290,292,296,298],'双出口','V3 覆盖 48/50，追加来源未扩大 5 秒覆盖；两个长期缺口仍需额外来源或更早采集。R252 inbound want 控制窗证明 WAA/WN6 wantlist 约 80% 精确指向当窗 meme CID，任一热点 peer metadata want 最早 P50 +13 ms；WPt reverse block 86.4%。R253 进一步证明静态扩容无中位速度收益且噪声高，但 WPt exact-want 后 winner 26.4% vs 7.2%，per-CID 动态激活 oracle 以 0.676 个平均新增 peer 捕获 66.7% metadata 额外 winner。R288 让同机 Kubo 的在线 Bitswap/provider discovery 成为独立竞速 lane，600 秒 173 个 fresh race 中严格救回 baseline 2/2 个 metadata_failed，另有一个双 ok 长尾快约 1.8 秒；同时修复 4MiB+ copycat encoded-size 硬拒绝。R290 反证额外 trustless gateway 与静态 WPt outbound peer：前者 166 个 fresh race 0 winner/0 rescue，后者 181 个 race 0 rescue、仅 1 次 direct winner，均不采纳。R292 反证 fast-intake 后 engine loopback wantsniff：211 个 fresh race 0 winner、0 rescue、0 sniffer transfer，且单 sniffer 成本接近 256MiB cache/597MiB RSS。 R296 逆序 leaf 调度只稳定降重复流量、不能稳定降 wall latency，不采纳；R298 raw leaf/byte-range HTTP 在 fresh 大图 0 个 hash-verified leaf contributor，证明 gateway 冷复制缺失而非本地 leaf 并行度不足。'),
('v0.4 共享任务与图片提示',[229,230,231,232,233,238,239,240,241,259,260,261],'VM','共享准入、接管、广播预热和长窗分时均完成回归；性能收益尚未证实，图片提示阻塞已修复。'),
('HTTP 原图竞速与复用',[234,235,236,237],'双出口','Pinata 原图和多块补救完成对照，修复重复读取和短期复用；口径偏差已单列。'),
('增强展示长尾',[228],'香港','28 个事件 1 秒 23 → 28，图片字节显著下降；样本小，不能证明线上 499 下降。'),
('候选版稳定性',[191],'进行中','rc.1 独立窗口，不计入 rc.2 的验收。'),
('只读入口与路径统计',[199],'VM','跨容器验证只读网关监听开关，分阶段记录 Bitswap 状态。'),
('共享入口升级',[198],'VM','rc.2 原地替换 rc.3，沿用 ab profile。'),
('独立节点与异步写回',[195,196,197],'双出口','香港 14 对均成功，配对中位节省 309 ms。VM 两轮分别额外完成 6 个和 1 个。'),
('同源网关测速',[194],'VM','单订阅同时访问两个入口，分开记录完整交付和配对胜负。'),
('网关大文件处理',[192,193],'VM','加速阈值 1–16 MiB。超限回退 Kubo，六路并发核对通过。金羊冷读仍有超时。'),
('候选版与过载恢复',[186,187,188,189,190],'双出口','同图及不同图短突发均完成 100 个，香港 50/50，VM 48/50。'),
('多 Kubo 竞速原型',[242],'补录原型','37 个首次图片均在 5 秒内完成，未证明 5 秒无图净增；成功 P95 3185.06 → 2096.94 ms，Bitswap ingress 2.64 倍。'),
('实时事件与并发读取',[183,184,185],'双出口','香港 Flap 5 秒 33/39 到 39/39。同图并发 100 个读取仅一次回源。'),
('v0.3 共享读取与兜底',[180,181,182],'双出口','香港历史样本 5 秒 50/50，VM 41/50。Compose 复读三项均由 Kubo 返回。'),
('首次 499 与来源覆盖',[177,178,179],'双出口','48 个根有 Pinata 索引，香港延迟兜底另轮从 49 到 50。'),
('长尾无图与同机兜底',[175,176],'双出口','香港历史慢图 3 秒内完成从 5/8 到 8/8，实时收益待测。'),
('双平台长窗',[173,174],'双出口','香港 Four 386 个合约确认，Flap 双源停用后 0/245。'),
('创建事件与页面',[171,172],'香港','Four.meme 10/10 提前取得路径，4/10 候选结果低于 200 ms。'),
('实时首图',[168,169,170],'双出口','香港 28 个 Flap 合约完整读图 P50 333 ms，首次 CID 568 ms。Four.meme 静态图单独 22 ms。'),
('Logo 预览',[165,166,167],'双出口','完整路径两地各 5/5，渐进 JPEG 64 KiB 可预览，非交错 PNG 不能照搬。'),
('Logo 长尾',[160,161,162,163,164],'双出口','5 个目录关联全部 237 个 504，4 个裸根复现约 30 秒首包超时。8 MiB 实验入口恢复金羊，冷读 12 对更快。Flap 64 宽图中位 1364 B。'),
('香港入口复核',[158,159],'短窗','双侧连接双源后，Solana 26/33 对更快，BSC 11/24 对更快，BSC 全量 P95 上升。'),
('Go 请求入口',[156,157],'VM 试点','关闭预热 P50 856 → 413 ms，入口加预热 614 → 336 ms，离线回放 12/12。'),
('外接 Kubo 在途复用',[154],'回放','在线直读 24/24，串行等预热无增益。断网时等预热读回 12/12。'),
('候选源增量',[153],'历史复算','香港第三路仅供 1 个块，双源已完成 139/139 个支持请求。'),
('外接版现场配对',[152],'VM 实测','同一 processed 事件分别请求两个独立 Kubo，失败与未覆盖事件保留。'),
('加速器自主连接',[151],'v0.1.4','77 个获胜块中 WN6 62、Pinata 15、Filebase 0。'),
('外接节点引导配置',[150],'v0.1.3','启动可选连接，显式持久化新增两条，重复启动新增零条。'),
('一键启动与配置一致性',[149],'v0.1.2','默认配置自动构建并连接外部测试节点。验证 .env.example 与 Compose 渲染结果一致。'),
('外接 Kubo 与 Python 调度',[148],'v0.1.1','78 条回放的 SQLite 入队完整调用中位 29.511 → 5.183 ms。外接 VM 全量 P50 445.82 ms。'),
('现场试点与独立节点',[146,147],'v0.1.0','离线启动与重启通过。VM 63/74 完成，全量 P50 420.76 ms。'),
('广告预热与全量验收',[137,138,139,140],'循环已启动','纯广告 97 个事件无提前复用。混合链路 40 个事件复用 2 个，19 个低于 200 ms，无新增跨线命中。'),
('广告预过滤与时间关联',[134,135,136],'前六窗回放','小页保留 6/8 提前样本。56 份中有 18 份原图哈希在此前 5 秒出现，尚需验证预测成本。'),
('分时盲抽与延迟关联',[133],'采样完成','香港已采 8 个窗口，分组统计页前段、后段与小页候选。未计入用户延迟。'),
('未知 mint 时能否先读完原图？',[127,128,129,130,131,132,243,246,247,248,249,272,275,276,277,280,282,285,287,289,291,293,295,297,299,301,302,303,304,307,309],'低覆盖补充','180 个盲选哈希读完 4 张原图，1 张在用户窗口结束后获创建交易验证。R246 多链 entries 下 56/363 事件提前可见，随机 shadow 复现 1 张图片比 blockTime 早 152.97 秒读完。R247 全量 probe 将首次使用预命中提高到 33/216，33/33 链上复核且早于 blockTime；成本 275 probe/命中，copycat 使重复事件 113/119 到达即命中。R248 高并发 hybrid probe 全部清空队列，scan-before 热态转化 30/31，首次预命中 33/190 且 33/33 链上复核；scan 覆盖热态仍只有 21.83%。R249 证明公开 /head 加回补可等价替代 scan-status，扫描本身 P50 342 ms，瓶颈在广告链引用前；热态 scan-before 16/152、理想零延迟上限 32/152，BSC pending 百毫秒级且成本过高。R272 生产形 /head shadow 在 warm 217 个唯一 metadata 中 42 个事件前验证 image CID，命中 P50 领先 112.95 秒且链上绑定复核通过；96.87% probe 为噪声，16/s 不能清空 22.33/s 输入队列。R280 按普通 Solana logsSubscribe baseline 复测：slack 分布窗口间波动极大（P50 365ms vs 2218ms），严格 hit 43.0% vs 75.4% 不可跨窗归因；同窗因果深回补边际 +2.2%。未命中分解确认 35% 为老上传/copycat 资产（cid.contact 16/16 有记录但窗内不可见），30% 为临链上传受 Pinata 批量发布延迟约束；下一步为持久化 entries 分类库。R282 探测 P2P 协议面：pump image CID 74% 有 Amino DHT provider 记录且 pin 完成即发布（早于 IPNI 批量窗口，但拦截网格成本高列二期）；Bitswap wantlist 被动嗅探在 17% 覆盖子集上领先普通 logsSubscribe P50 2833ms/P90 6371ms，为 trust=hint speculative prewarm 的主要新通道。R275 拆解 Solana pre-execution intake 竞速与 image CID 领先量；R276 量化 IPNI 可见性到链上交易的时间差。R285 生产形态实测：中速窗口 union before public 51.7%，被动侧对链臂增量 +24；want 验证率 2.6 倍于 entries，hint 级先行 prewarm 为下一优化。R289 hot-peer fleet 同窗：want sighting 覆盖 mint metadata 64.9%、≥500ms 早于 public 44.8%（p50 1282ms），image CID sighting 覆盖 51.9%/≥500ms 40.7%；转化瓶颈定位——69% sighted mint 从未 validated 系负缓存被动过期从不重试（bot 只 want 一次），已修主动有界重试；分类库因果命中 35.8%。R291 转化复测：12s×4 重试仅 +2pt（30.8%→32.8%），8/8 未转化样本 25 分钟后 32-538ms 可取——复制滞后分钟级，重试包络拉伸至 7.5 分钟待 R293 验证；确立 sighted→validated 转化率为跨窗主指标。R293 转化缺口完全分解：拉伸包络无效（154/155 全视界后仍不转化，复制滞后假设死亡），按 CID 形式分裂——v1-raw 转化 65/72(90%) vs v0/dag-pb 0/148(0%)；根因是严格 json.Unmarshal 拒绝 dag-pb 信封尾部字节致全部 v0 metadata 分类失败，抓取一直在成功；json.Decoder 修复后 v17 fleet 部署。R295 验证：转化率 29.5%→80.0% 确认修复，但成功自伤——验证触发 image 预取+dag-pb 扇出使单 IP pinata 请求量翻倍，单实例 40 分钟 1589 次 429，fast-serve 失能致 bot 广播集剔除、want 体量塌 3 倍（22695→7578）；另测得 want 通道结构性领先预算 p50 仅 125ms、>5s 仅 11.4%，被动通道无法独立支撑北极星，upload-hint 为唯一结构路径。R297 覆盖恢复验证：429 退避+冷分区+strikes 衰减使 pinata 429 单实例 1589→29、want 体量 67234 行（超 R293）、转化率 89.4%，但北极星 intake 上界仍仅 12.4%——sighting 领先 p50 1.4s vs 验证 lag p50 20s（复制滞后），pre-T0 validated 算术上不可能，upload-hint 成唯一主战线。R299 决定性实验：372 mints 中 want 早于最早链可见仅 0.3%，hot bot 实为链同步抓取器，预链可订阅源证伪；链侧快速源覆盖 100%、CID 获取领先公共 finalized WS p50 2633ms、≥500ms 占 81.9%，链侧 intake 升级成唯一正确工程动作，want fleet 边际价值归零。R301 多窗稳定性：78 分钟 1396 mints 三个完整子窗 ≥500ms 占比 82.6-91.5%、全窗 85.0%、覆盖 100% 零负例；pump/非 pump 分母无差（84.7%/85.5%）；image 口径直接测量 p50 2326ms/78.8%，生产 smoke 确认 helius 端点端到端链路工作、落地纯配置。R302 fleet 衰减取证：初判 bot 降权被同日 goroutine dump 推翻：3808/5209 goroutine 永久阻塞在 fetcher lane 信号量同步获取+retry 雪崩，stats/want/验证三管线 1 分钟内同步死亡而 conn churn 持续——真根因为本地 semaphore 反压级联，重启恢复系清空本地状态而非换身份；非阻塞 admission 等修复合并，v23 fleet 部署验证。R303 DHT 实证：463/463 mint 的 provider 记录在链事件后 p50 433ms 即可查到、零超时，因 PUT 传播需数秒，证明 Pinata 在链前上传时刻即发布——被动预链 CID 载体唯一实证；拦截网格 500 节点约 18% 覆盖（全网规模未实测），列二期候选暂不投入。R304 soak 验证通过：修复版 fleet 连续 2 小时 16/16 无衰减（v22 对照 20-25 分钟必死），keyed/purelisten 对照确认楔死源在 fetch/serve 路径且纯索取 peer 反而长寿——降权假设二次证伪。 R307 网格 PoC：Amino 全网实测仅 ~2.3-2.5k 节点（R303 成本高估 10-20 倍），被动拦截机制成立；整夜数据翻转初判——32 条正 lead（image p50 分钟级、max 4.3h）实证预链通道成立，负 lead 全在链后 60s 内证明 Pinata 上传即发布，上传-上链间隔连续谱，覆盖率 0.06%→0.78% 爬升中；物理上限为秒级 bot 发射不可正 lead，价值集中手动/批量发射；96 节点+hintfeed 闭环原型就位。R309 IPNI 预算收缩：rc.8 生产日志实证 speculative pin 96% 无引用、占 pin 容量大头且失败各烧 60s，overlap 仅 3.87% 且多为链上先到——角色为 backfill/corroboration；新增 INTAKE_UNBOUND_SOURCE_RATES 按 source:trust 桶限速，ipni:speculative 收缩至 0.5/s（16 倍），保留低速 corroboration 价值。'),
('Pinata 广告能否提前发现原图？',[124,125,126],'已实测','56 个不同原图根匹配 14 个，只有 2 个早于 PumpDev。广告对象时间中位晚 6.85 秒。'),
('Pinata 连接与新上传提示',[122,123],'已实测','复用连接中位节省 11.36 ms，两组各 15/32 根在 200 ms 内完成。Pump 查询样本 4 个均 404。'),
('香港 slot 校准和图片路径',[119,120,121],'已实测','110 个事件全量 P50 175.55 ms，PumpDev 领先中位数 156.21 ms。WN6 双阶段 4/17 达标。TLS 预连接仅 1/3 匹配，暂不推广。'),
('VM 冷请求与主动预取',[116,117,118],'已实测','空仓 48 个首次根中 40 个及时取得 metadata，仅 1 个及时读完原图。R118 提示提前 11.36 秒，链上消息后等 11.39 ms，提示至就绪仍需 392.88 ms。'),
('全量验收与 HTTPS 覆盖',[113,114,115],'已实测','R115 全量 P50 175.99 ms，完成 69/78，成功 P95 773.12 ms。HTTPS 仅完成 8/17。'),
('IPFS Check 与完整原图验收',[110,111,112],'已实测','香港三窗 95 对全部完成，P50 342.2 → 52.1 ms，首次图片根 169 ms。全量 139 个含未支持事件 P50 339.1 ms。'),
('首字节与本地写入',[51],'已定位','历史图片首字节中位 823 ms，首块写入约 8.5 ms。优先看网络和剩余块。'),
('HTTP 原始块与传输选择',[106,107,108,109],'复测中','QUIC 未增加 200 ms 完成数。HTTP 原始块赢 93 次，叠加常驻后两窗 56 次中的 37 次在 200 ms 内读完。首次图片根成功样本 P50 36.9 ms。'),
('DHT 候选与前瞻供块',[100,101,102,103,104,105],'维持双路','两批 70 个 Peer，4 个新增候选在 12 个留出根上均未快过原双路。香港实时第三路 160 次块竞争只赢 1 次。'),
('直连对端与连接复用',[54,55,85,89,90,92,93,94,97,98,99],'保留','短期赢家跨窗口失效。Filebase 长连接在 16 对历史 metadata 上全胜，不能外推新图可用率。R85 香港 66 对仅两根重试，未见整条链路收益。R90 后续开流发送中位 0.056 ms，等块 163 ms。R94 实时 80 个事件，连接池与按需均只有 23 个在 200 ms 内完成。R97 增加 Filebase，168 次块请求未抢先。'),
('多块图片批次',[65,67,68,88,91],'待验证','R65 单张大图 8 块胜 37/38。R67–68 混合负载 10 秒完成为 4 块 75、8 块 79、自适应 85，分母均为 108。85 次超时中 77 次伴随根任务满载且缺少直连完成记录。R88 滚动快 19 轮共 38 轮，R91 实时未触发。')]),
('交付与部署','用户是否真正受益？',[
('前台容量',[58,69],'限制预热','后台并发 4 降为 2，前台 busy 从 16 降至 0，代价是少试一半候选。R69 排队使 10 秒完成 95 → 102，首秒 39 → 33。'),
('独立节点实时对照',[60,63,86,87],'保留','R60 有 41 次接入在途 metadata。R63 实时双方均完成 43/44，回放正确提示省 361 ms，错误提示多花 258 ms。R86 后发用户 14 次加入图片任务，其中 1 次已有约 1 MiB 写入。R87 历史大图 17 次按进度触发均接入。'),
('香港按需与预热拆分',[72,76,79,82,84,95,96],'已实测','有邻居的 112 个事件中，500 ms 原生 18、按需 75、预连接 80。R82 香港按需、轻量、叠加图片 500 ms 完成 29、27、27。共同超时根稍后可读。R95 常驻预热 P50 243 ms。R96 有邻居 40 对竞速 P50 154 ms，零邻居窗 338 ms。'),
('完整预热服务',[70],'已实测','香港常驻预热运行中。109 对中首半秒完成 63 → 49，10 秒完成 101 → 104。优先排查 metadata 阶段退化。'),
('统一入口部署与配置',[215,216,217],'Compose','三种模式、旧配置兼容、示例默认值和启动摘要已核对，109 项测试通过。'),
('香港第二出口',[59],'保留','同步读取 20 个历史样本，两端均正确。香港 20 次用时更短，配对中位节省 375 ms。实时新币见 R70。'),
('生产候选整链对照',[294,300],'VM','RC.6 30 分钟 536 个 fresh race 中 1 秒 ready 68.47→92.91%，ready P95 3998.21→1121.74 ms；成本显著但速度优先成立。R300 按 metadata CID handoff→hash-verified 原图 ready ≤5s 做三窗滚动审计：1781/1784=99.8318%，Wilson 95% 下界 99.5067% 刚好达标；T0+30 分钟双路径审计后才允许剔除 nonexistent，formal3 因 VM 睡眠整窗隔离。')])]

def render():
    files={int(p.stem[1:]):p for p in (DOC/'rounds').glob('R[0-9][0-9]*.md')}
    ids=[n for _,_,branches in tree for _,ns,_,_ in branches for n in ns]
    assert Counter(ids)==Counter(files.keys()) and set(ids)==(set(range(1,max(ids)+1))-{71,226,255,256,257,262,263,305,306,308}), 'round coverage'
    assert all((DOC/link).exists() for _,link,_ in base)
    titles={n:re.sub(r'^# R\d+ · ','',p.read_text().splitlines()[0]) for n,p in files.items()}
    goal='从新币通知到完整、可核验的原图'
    desc='以本机收到独立用户通知为起点。优先看 0.5、1、3、10 秒完成数，再看共同成功的配对差与摘要冲突。'
    md=['# IPFS Accelerator 研究树','[可搜索的交互版](research-tree.html) · [按时间读报告](REPORT.md) · [实验入口](../research/experiments/README.md)','## '+goal,desc,'## 协议基础与早期验证']
    cards=[]
    for label,link,note in base:
        md.append(f'- [{label}]({link})　{note}')
        cards.append(f'<article><a href="{link}">{label}</a><p>{note}</p></article>')
    md.append('## 路线图')
    flow=['```mermaid','flowchart TD','G["完整原图更早到达"]']
    nav=[]; sections=[]
    for i,(theme,question,branches) in enumerate(tree,1):
        flow.append(f'G --> B{i}["{theme}"]')
        nav.append(f'<a href="#b{i}">0{i}　{theme}</a>')
        for j,(title,ns,state,note) in enumerate(branches):
            flow.append(f'B{i} --> N{i}_{j}["{title} · {state}"]')
    md.append('\n'.join(flow+['```']))
    for i,(theme,question,branches) in enumerate(tree,1):
        md.extend([f'## 0{i}　{theme}',question])
        section=[f'<section id="b{i}"><h2><small>0{i}</small>{theme}</h2><p>{question}</p>']
        for title,ns,state,note in branches:
            md.extend([f'### {title} · {state}',note,' · '.join(f'[R{n:02d}](rounds/R{n:02d}.md)' for n in ns)])
            links=''.join(f'<a href="rounds/R{n:02d}.md"><b>R{n:02d}</b>{html.escape(titles[n])}</a>' for n in ns)
            tone='pending' if state.startswith('待') else 'good' if state=='保留' else ''
            section.append(f'<details><summary><span class="{tone}">{state}</span>{title}<em>{len(ns)} 轮</em><p>{note}</p></summary><div>{links}</div></details>')
        sections.append(''.join(section)+'</section>')
    md.extend(['## 跨分支依赖','R36 → R37 → R43 → R61 → R63 从历史绑定走到错误提示对照。R52 → R53 → R62 → R63 → R64 → R66 检验从已验证映射生成提示的覆盖。R51 → R60 → R65 → R67 / R68 → R69 追查根已到但原图仍慢的原因。R59 香港本地读取已配对，R70 同机预热与首次读取效果已分开验证。','新增轮次后更新 research/experiments/research_tree.py 的分组与证据，重新运行 python3 research/experiments/research_tree.py。编号缺失或重复会停止生成。'])
    routes = [
        ('图片提示从哪来', [36,37,43,61,63], '区分历史同帧、唯一绑定、已验证交付。'),
        ('自己生成提示', [52,53,62,63,64,66], '已验证同机提示收益，香港完整预热的收益不同，见 R70。'),
        ('多块取图', [51,60,65,67,68,69], '检查图片发起时仍占用的根任务名额。'),
        ('香港单机部署', [55,59,70,72], '香港按需本身较快，实时预热的首半秒完成数下降。')]
    paths=[]
    for label,nums,note in routes:
        chain=' → '.join(f'<a href="rounds/R{n:02d}.md">R{n:02d}</a>' for n in nums)
        paths.append(f'<article><b>{label}</b><div>{chain}</div><p>{note}</p></article>')
    tmpl=Path(__file__).with_name('tree_template.html').read_text()
    for k,v in dict(goal=goal,desc=desc,paths=''.join(paths),nav=''.join(nav),base=''.join(cards),sections=''.join(sections),count=str(len(ids))).items():
        tmpl=tmpl.replace('@@'+k+'@@',v)
    assert '@@' not in tmpl and '_RESULT' not in tmpl
    (DOC/'RESEARCH_TREE.md').write_text('\n\n'.join(md)+'\n')
    (DOC/'research-tree.html').write_text(tmpl)
    print(len(ids),'rounds',len(sections),'themes')
if __name__=='__main__':render()

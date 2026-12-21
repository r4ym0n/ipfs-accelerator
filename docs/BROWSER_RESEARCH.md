# 浏览器选型与研究暂停记录

2026-12-20 · VM 211 · /home/rms/ipfs-accelerator

香港与本地对照见 [R74](rounds/R74.md)。早期选型记录保留当时的观察，最新结果见 [研究总报告](REPORT.md)。

## 选型决定

保留 Playwright 1.66.1 和两套已在 VM 验证可启动的浏览器，Chromium 161.0.8219.4 与 Firefox 162.0.1。浏览器依赖位于 .browser-env 和 .browser-cache。浏览器负责观察公开或获授权的数据，Go 旁路负责按 CID 取块和写入 Kubo。

[Camoufox](https://github.com/daijro/camoufox) 是基于 Firefox 的浏览器。[Camofox Browser](https://github.com/jo-inc/camofox-browser) 在其上提供自动化服务。REST 接口可能便于多会话调度。项目尚未安装或测试 Camofox，无法判断它能否改善消息覆盖、发现延迟、运行成本或稳定性。现有 403 记录没有确定拦截原因，不能用来推断更换浏览器的效果。

若恢复选型对照，使用同一获授权页面、同一事件窗口，分别记录导航状态、可观测消息、可核对的 mint 和原始图片 CID、首次出现时间、CPU 与内存。只保留必要的公开字段，不保存认证信息或完整帧。关于跨设备会话限制见 [Cloudflare 说明](https://developers.cloudflare.com/cloudflare-challenges/concepts/clearance/)。

## 当前判断

- **用用户请求校验发现时机。** 用独立链上事件触发用户 GET metadata，再解析 image 并完整读图。用用户图片 GET 开始时刻减去候选图片 CID 出现时刻，正值表示有预热窗口。另行核对图片根与成功读取的内容。
- **Pump.fun** 的详情页连接曾返回当前 mint 及两个匹配的 CID。R09 同时段其他新币匹配为 0/14，尚未证实存在可用的新币直推渠道。
- **Raydium** 的同页数据中，30 张可配对图片的 CID 中位提前 2790.9 ms 出现。此时差不代表相对区块创建的提前量。R18、R19 两轮中，列表预热组 10 秒内均比按需组少完成图片，暂不启用全量预热。
- **恢复时优先核对** 其他研究是否给出能稳定关联 mint 与图片根的增量信息。若有，先测真实领先量，再测限制预热并发、保留用户容量后的配对成功率和 P95。

## 实验索引

下表路径相对项目根目录。共享同一采样窗口的 Round 复用一份数据，详细口径以各轮报告为准。

| Round | 实验 | 主要记录 |
|---|---|---|
| [R01](rounds/R01.md) | 创建事件是否直接携带图片 CID | `runs/logo-ws-820rut_i` |
| [R02](rounds/R02.md) | Pump.fun HTTP 查询是否可用 | `runs/logo-http-check.jsonl` |
| [R03](rounds/R03.md) | 图片 CDN 能否从 mint 反查 CID | `runs/logo-cdn.jsonl` |
| [R04](rounds/R04.md) | 公开代币页能否抢在用户取图前提供 CID | `runs/logo-page-dyq95i9e` |
| [R05](rounds/R05.md) | 提早触发并复用 HTTPS 连接 | `runs/logo-keep-y15qlokn` |
| [R06](rounds/R06.md) | 历史 NATS 地址与脚本兼容性 | `runs/nats-info.jsonl` |
| [R07](rounds/R07.md) | Advanced 公共入口的实际连接 | `runs/nats-page-ur6pmbvj`、`runs/nats-page-ymq4a6q2`、`runs/nats-page-8j6ox9i1`、`runs/nats-page-bas8yc45` |
| [R08](rounds/R08.md) | 公开代币详情页的实际 NATS 消息 | `runs/nats-page-3re8lh7w`、`runs/nats-page-ha6t8uro` |
| [R09](rounds/R09.md) | stream-web 图片绑定与同期新币对照 | `runs/stream-match-fxt8_dbo`、`runs/nats-page-31u23gj4` |
| [R10](rounds/R10.md) | GMGN 公开页面 | `runs/platform-2kawnp5x` |
| [R11](rounds/R11.md) | Axiom Pulse | `runs/platform-2kawnp5x` |
| [R12](rounds/R12.md) | Padre 与同期链上用户 | `runs/platform-2kawnp5x` |
| [R13](rounds/R13.md) | DEX Screener 新交易对页面 | `runs/platform-2kawnp5x` |
| [R14](rounds/R14.md) | Four.meme | `runs/bsc-pages-r28fpd6a` |
| [R15](rounds/R15.md) | Flap 与 BSC 创建事件 | `runs/bsc-pages-r28fpd6a`、`runs/public-list-iJPzPzgG` |
| [R16](rounds/R16.md) | Raydium LaunchLab 页面数据与独立取图 | `runs/public-list-iJPzPzgG`、`runs/list-check-x1cpvd50` |
| [R17](rounds/R17.md) | Pump.fun 详情页 Firefox 复测 | `runs/public-list-iJPzPzgG`、`runs/list-check-ggltn4n9` |
| [R18](rounds/R18.md) | Raydium 页面实时预热对照 | `runs/ray-live-dtex006z` |
| [R19](rounds/R19.md) | Raydium 批量预热的本地忙碌重试 | `runs/ray-live-gjourm_u` |

2026-12-20 [R21](rounds/R21.md) 至 [R25](rounds/R25.md) 补充 GMGN 临时 Firefox 公开行情。热搜订阅与同对象图片核验见 [R23](rounds/R23.md)，HTTP 与 WS 时序见 [R24](rounds/R24.md)。尚未定位 New 列完整来源。

[R26](rounds/R26.md) Axiom Pulse HTTP 403。GMGN New 列布局修正与地址、WebP 字节对照见 [R27](rounds/R27.md)、[R28](rounds/R28.md)。历史热搜命中率不代表 New 列。

[R30](rounds/R30.md) 复查 Pump.fun 公开 NATS 消息。[R32](rounds/R32.md) 核对 GMGN 渲染变化与预览可用时刻。

[R33](rounds/R33.md) 至 [R35](rounds/R35.md) 复核 Pump.fun 历史入口、嵌套字段与页面迁移。

[R36](rounds/R36.md) Explore HAR 离线对照，原始文件留在用户本地。

[R37](rounds/R37.md) 平台入口与解析漏报复查。重测前先确认新币行连续更新，首屏与增量分开。
R38–R42 离线对照记录见 docs/REPORT.md 和 runs/har-r38-42/docs/REPORT.md。

[R43](rounds/R43.md) 至 [R50](rounds/R50.md) 对照包括历史根、真实页面触发和排队失败，按 REPORT.md 的不同口径解读。

[2026-12-20 R57](rounds/R57.md) 详情页 homeFeedNew 的嵌套 mint 仅与 2/55 个同期链上事件重合，均晚到，未发现图片根。历史 Advanced 主题状态仍未知。

[R61](rounds/R61.md) 新币页面与公开 WS 同窗，数据 runs/sources61-_m1jm7ix 与 runs/logo-ws-5hgirvl5。历史 stream-web 回放只保留唯一绑定。Advanced NATS 未完成握手。

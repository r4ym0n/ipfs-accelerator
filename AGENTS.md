# ipfs-accelerator 协作指南

项目根目录为 /home/rms/ipfs-accelerator。在 VM 上编辑、构建、测试和记录研究。本地工作区的 ./warp 可直接进入这里，也可用 ./warp git status --short 从本地执行单条命令。

## 接手顺序

1. 阅读 [README](README.md)、[研究总报告](docs/REPORT.md) 末尾和最近的 [Round](docs/rounds/)。需要复算时查 [实验入口](research/experiments/README.md) 和 [浏览器索引](docs/BROWSER_RESEARCH.md)。
2. 先核对工作目录和 git status --short。仓库初始化后已有大量未跟踪源码和研究资料，不能当作临时文件清理。保留用户改动。
3. 当前已完成 R01–R70 和 R72–R132，香港 ipfs-preheat70 在隔离测试机常驻并完成多轮同机对照。R133 香港分时采样已启动，先查其进度；R134–R136 已完成前六窗并行回放，R137–R139 已完成试跑，连接香港先看 ipfs-lab137-loop 和 /opt/lab137/REPORT.md，R140 已完成留窗复核，R141–147 研究和 v0.1.0 VM 试点已记录，R148 外接 Kubo 试点已完成，R149 已验证一键启动，R150 已验证 Bootstrap，R151 已验证自主预连，R152–R154 已记录，先看 VM ipfs-r152-series 和 runs/r152/seriesVFmPzq，R155 已验证 BSC Flap，R156–R159 已完成 VM 和香港入口测试，R160–R161 已核验长尾样本及目录路径，R162–R163 已复测大图限额和串行读取，R164 已复核页面小图，见 docs/LOGO_P0.md，R165–167 已验证目录和预览，R168–170 已验证实时首图与转码，R171–172 已核验创建事件和浏览器，R173–174 两小时长窗已结束，R175–176 已切换长尾目标并完成双机回放，R177–179 已验证 50 个历史 499 的来源与兜底，R180–182 完成 v0.3.0-dev 共享读取、双出口回放和 Compose 验证，R183–185 完成实时 Flap、分块调度和同图并发验证，R186–190 已完成短队列、退避、补块和候选版回归，R191 为独立稳定性窗口，R192–193 已验证可配阈值和大文件回退，R194 已验证同源 A/B 测速工具，R195–197 已验证异步写回及独立双节点测速，R198 已验证 rc.3 原地升级和原版 ab，R199 已验证只读监听和路径统计，R200–R241 详见 docs/rounds 与 docs/REPORT.md，R242 补录多 Kubo 竞速独立原型，下一编号 R243。R71 跨地域主动推送已取消，保留该编号，优先优化香港单机节点与同机旁路。恢复实验前核对报告现有编号，不覆盖旧轮次。整理文件、读报告、跑单元测试无需启动采集。

## 目标与现状

目标是降低新币从用户收到区块或 WebSocket 事件，到解析 metadata 并完整加载图片的耗时和失败率。提前发现、在途合并、已验证块写入是三个可独立测量的环节。单块未校验前不能交付部分内容，多块文件不能仅凭根存在判定完整。

当前首要目标是减少长尾无图。按平台、出口和冷热分组，以收到的全部独立有效事件为分母，从 WebSocket 收到事件到首张经绑定校验且可解码的正确头像就绪，优先看 5 秒仍无图比例，兼报 3 秒、10 秒和最终失败率。失败和未处理按无穷计，另报漏收、误绑、完整原图覆盖和 P50/P95/P99。原图 P50 < 200 ms 降为参考。预览与原图分列，不把候选图或占位图算作成功。

R18、R19 的列表全量预热均未改善 10 秒成功率。尚未验证持续领先链上的新币图片广播。若继续，优先检查有效候选比例、按需任务保留容量和排队时延。不要把列表领先页面请求的时间当成领先链上事件的时间。

## 工作边界

- 只使用隔离的测试节点和新建实验目录。不要改生产 Kubo、服务、路由或现有节点参数。管理接口限私有 Unix socket 或回环地址。默认不要启动 deploy/start.sh。
- 仅在公开或已授权的范围内采样，遇到访问限制如实记录。保留核验必需的公开 CID、时间与摘要，不保存认证信息、会话或原始浏览器帧。
- 保留 .tools、.venv、.browser-env、.browser-cache、bin 与 runs。特别注意 .tools 链接旧项目构建缓存，bin/pre-p0 是旧基线，构建脚本不会重建它。不要提交生成物、节点仓库或运行数据。

## 测试和实验记录

- 业务入口为 cmd/accelerator、internal/engine、services/fetchd/src。按变更范围运行 ./deploy/build.sh 或 .venv/bin/python -m pytest -q services/fetchd/tests research/experiments/test_p0.py research/experiments/test_nats.py。仅文档改动可检查链接与引用路径。
- 一个独立实验对应一个 Round。新结果放 runs 下的独立目录。启动日志放 runs/logs，生成的报告附件放 docs/results。新增 docs/rounds/R编号.md，同时更新 docs/REPORT.md 和相关索引。每轮写明日期、环境、假设、对照条件、命令、数据路径、分母、结果、异常与决定。无匹配、超时与受限情况也记录。
- 以独立用户事件为 T0，顺序请求 metadata、解析 image、读取并核验原图。预热组和对照组使用独立仓库与相同事件。报告 0.5、1、3、10 秒内成功数、成功样本 P50/P95、配对差值和摘要冲突。超时保留在分母。历史回放和实时结果分开，测试夹具不能当作实测数据。

更新研究树时，在 research/experiments/research_tree.py 的对应分支登记新编号及关键证据，执行 python3 research/experiments/research_tree.py 和 .browser-env/bin/python research/experiments/check_tree.py。研究树的两份输出均由脚本生成。

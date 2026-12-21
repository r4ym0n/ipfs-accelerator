# IPFS 旁路加速研究

从 [完整研究报告](REPORT.md) 开始。以下为已完成实验的归档，统计口径和限制见各报告。

| 内容 | 文档 |
|---|---|
| 主机 211 首轮实测 | [报告](host211-check/REPORT.md) · [逐图对照](host211-check/comparison.html) · [指标](host211-check/metrics.txt) |
| 本机双 Kubo 首访测试 | [三种写入方式](ab-comparison.html) · [独立进程与 LevelDB](disk-comparison.html) |
| 方案与协议 | [设计](DESIGN.md) · [发现信号](signals/README.md) · [P0 会话](P0_SESSIONS.md) |
| 元数据与图片交付 | [拆分实验](SPLIT_REPORT.md) · [流水线实验](PIPELINE_REPORT.md) |

一小时扩样的[独立运行目录](../release.bsL7yD4B/runs/20261219T155815Z.e7f3V0gg/)保留原始记录。该轮完成后生成 metrics.txt 与 comparison.html，未计入首轮数据。

[源码与构建说明](../src/README.md)

另见 [memecoin-image-fetchd 源码对照与集成建议](FETCHD_COMPARISON.md)。

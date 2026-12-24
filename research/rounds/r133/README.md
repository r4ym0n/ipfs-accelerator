# R133 分时广告筛选

VM 根目录运行 `python3 research/rounds/r133/build.py`，由 R131 的 live.py 生成本轮运行脚本。用 `PYTHONPATH=research/rounds/r70 .venv/bin/python research/rounds/r133/test_stats.py` 检查首次提示判定。

香港 /opt/lab133 包含 loop.py、live.py、summarize.py。probe.py 和 race.py 链接 /opt/lab131 下的对应程序。依赖 /opt/lab128/watch.py、/opt/lab119/pool、/opt/ipfs-preheat70 及其 venv，常驻服务数据库以只读方式打开。每个实验窗口创建全新的 wNN 目录，禁止覆盖已有数据。

本轮运行命令仅用于新目录。

    systemd-run --unit=ipfs-lab133 --working-directory=/opt/lab133 --setenv=PYTHONPATH=/opt/ipfs-preheat70 --property=RuntimeMaxSec=7500 --property=MemoryMax=1200M --property=Nice=10 --property=UMask=0077 --property=NoNewPrivileges=yes --property=PrivateTmp=yes /opt/ipfs-preheat70/venv/bin/python -B /opt/lab133/loop.py

用 `systemctl status ipfs-lab133` 看运行状态。latest.json 是最近一次统计，history.jsonl 和 REPORT.md 是历史快照。每个窗口约 250 秒，按每 15 分钟一次、共 8 次运行，窗口结束后在下一个时间点前复核。遇到访问限制、子进程异常或剩余磁盘不足 10 GiB 终止。要提前停用仅创建 /opt/lab133/STOP 标记，程序在检查后退出。不会操作常驻服务。

front 与 rest 是至少 20 条的大页中，从前 10 条和后段分别随机挑选的候选，提交次序随机化，并发不足时会漏采。small 为小页随机 1 条。累计按第一次检测到的 multihash 去重。matched 为常驻库中 metadata 和图片哈希均相同，early 还要求图片完整下载早于最早匹配的 PumpDev 提示。这些记录没有自动做独立交易核验。最早样本追踪期更长，跨组比较时需统一观察时长。

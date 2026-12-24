# R137–139 香港广告预热循环

在 VM 根目录测试。香港依赖 R70 service、R96 race、R119 pool 和 HTTPS、R128 chain128 和 watch、R129 probe（由 R133 链接）。复制本目录 trial.py、loop.py、score.py、coverage133.py 到独立的 /opt/lab137，禁止覆盖在跑的试验录像或仓库。pre_filter.py 保存试跑旧抽样逻辑，正式运行使用 trial.py。

    (cd research/rounds/r137 && PYTHONPATH=../r70:../r128:../r129:../r96:../r119 ../../.venv/bin/python -B -m pytest -q test_trial.py)

香港工作目录为 /opt/lab137，已启动的瞬时服务无需重复创建。执行命令如下。

    systemd-run --unit=ipfs-lab137-loop --working-directory=/opt/lab137 --setenv=PYTHONPATH=/opt/ipfs-preheat70:/opt/lab133:/opt/lab128 --property=MemoryMax=1450M --property=Nice=8 --property=UMask=0077 --property=NoNewPrivileges=yes --property=PrivateTmp=yes --property=CPUQuota=135% /opt/ipfs-preheat70/venv/bin/python -B /opt/lab137/loop.py
    systemctl is-active ipfs-lab137-loop
    tail -20 REPORT.md
    PYTHONPATH=/opt/ipfs-preheat70:/opt/lab133:/opt/lab128 /opt/ipfs-preheat70/venv/bin/python -B coverage133.py
    python3 score.py pilot
    python3 score.py blended

等待 R133 第八窗广告、下载结束且 pilot 收尾后，每窗 35 秒预热，900 秒用户事件，收尾后休息 30 秒。每窗新建两套相同二进制、独立存储的网关。pure 仅实验端预取，blended 在两组的两个 IPFS 请求步骤都增加相同常驻实验网关竞速，存在共享上游和共享常驻缓存干扰。按 1 个 pure 加 3 个 blended 循环，各自交替均匀与偏重页边界抽样。每页最多一条、间隔至少 650 ms，3 个后台任务，前台每组 8 个工作线程。每次最多读 4096 字节探测，完整块校验通过才进一步预热。禁止将 CID 出现当作完整命中。

每窗结果 cycle-NNNNN/result.json，独立累计 cumulative-pure.json、cumulative-blended.json。latest.json 含中途统计，未返回暂计失败。候选目标是全量至少 100 个独立 mint，最近秩 P50 严格小于 200 ms，快请求数及 P50 优于未接广告组，覆盖不下降，无摘要冲突，至少 3 个有摘要与本地复用证据的跨线样本且核验配对节省中位数为正。累计和最近两个同类型独立窗口均通过才停止供复查。尾延迟单列，不允许仅凭单窗认定达标。

创建 /opt/lab137/STOP 请求退出。磁盘低于 10 GiB、广告/探测/节点访问限制、窗口故障、摘要冲突也会终止。瞬时服务不依赖 SSH，重启不自动恢复。故障目录留存，需检查原因再恢复。当前实现保留各窗数据，不能保证无限期运行。目录中不含生产配置。

在香港目录使用同一解释器和模块路径运行补充诊断。

    PYTHONPATH=/opt/ipfs-preheat70:/opt/lab133:/opt/lab128 /opt/ipfs-preheat70/venv/bin/python -B lag.py
    PYTHONPATH=/opt/ipfs-preheat70:/opt/lab133:/opt/lab128 /opt/ipfs-preheat70/venv/bin/python -B opportunity.py pilot

lag.py 关联同一轮抓取 head、广告和页，按 R133 窗口裁边。opportunity.py 只是假设把提前可见目标或图片未解析的 IPFS 样本都算作快请求，不能用作实测延迟。首轮纯广告用旧版预热器，混合试跑采用均匀策略。常驻实验网关与两组共享，只要常驻网关同时命中，就不能推断此事件非广告不可。

正式循环为每个节点单独创建临时 LevelDB 目录，节点退出后释放当窗临时块。遇到已有块仓立即拒绝覆盖。保留事件、广告观测、对端记录与统计。手动试跑的 pilot、blended 目录未做此调整。

# Linux 单机验证

从 rms 的发布目录运行。此目录已安装项目内 Go 1.26.12 与 Python websockets 13.1，使用系统 Python 3.12 与 OpenSSL 3。无需 Docker 权限。只使用私有目录，运行用户为 rms。

```sh
# 重建并重新生成校验清单
sh build-linux.sh
# 启动一次 95 秒采集，准备节点与清理时间另计
sh run-linux.sh 95
```

默认每轮使用新的 runs 子目录。events.jsonl 是原始事件与 A/B 记录，metrics.txt 是成功率和延迟分布，comparison.html 可离线查看。stderr.log 记录运行错误。实际运行结束后保留两个 LevelDB 目录用于复核，每次新开实验前检查可用磁盘。原始结果中包含公开发币地址、CID 和交易 ID。不要把工作目录作为静态网站对外开放。

两台 Kubo 在线核心监听动态回环端口，地址记录在 events.jsonl 的 node 行中。B 节点只通过当前运行目录中的 lab-put.sock 接受独立 sidecar 的 block/put。运行结束后两端都退出。未设置开机启动，未修改现有生产节点。

每轮只直接订阅 PumpDev。没有额外的实时事件写入者时，gateway-events.jsonl 保持空白。本机未接入香港生产流量，首次加载耗时来自每个进程内部的 HTTP 客户端。不得视为跨地域数据。

如需运行一小时的隔离采集，在发布目录中执行下列命令。它创建限时用户任务，由用户级 systemd 管理。用户会话退出时可能提前停止，未启用 linger。若此名称已有任务在运行，请勿重复启动。

```sh
systemd-run --user --collect --unit=relaylab-211-sample --property=MemoryMax=2600M --property=CPUQuota=250% --working-directory="$PWD" /bin/sh ./run-linux.sh 3600
systemctl --user status relaylab-211-sample
```

需提前停止时执行 `systemctl --user stop relaylab-211-sample`。提前停止只保留已落盘日志，未完成的请求不进入最终统计，不能视作完整轮次。

主机 211 未启用 linger，实测仅使用用户任务会在最后一次 SSH 会话结束后退出。若需断开 SSH 后继续采集，可由管理员从发布目录创建以下临时任务。程序以 rms 身份运行，最多采集 3600 秒，65 分钟硬上限。结束后自动回收服务，不开机自启。

```sh
sudo systemd-run --uid=rms --collect --unit=relaylab-211-hour --property=RuntimeMaxSec=3900 --property=MemoryMax=2600M --property=CPUQuota=250% --property=NoNewPrivileges=yes --property=PrivateTmp=yes --property=ProtectSystem=strict --property=ReadWritePaths="$PWD" --working-directory="$PWD" /bin/sh ./run-linux.sh 3600
systemctl status relaylab-211-hour
```

提前结束使用 `sudo systemctl stop relaylab-211-hour`。不同轮次保持独立，只统计包含 end 记录的完整窗口。

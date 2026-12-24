# R72 香港同机对照

在 VM 项目根目录执行以下命令。build.py 从 R70 生成临时脚本和 Go overlay，只改实验构建。再次执行前检查 runs/r72 路径，避免覆盖已有实验。使用已有工具链。

    mkdir -p runs/r72
    python3 research/rounds/r72/build.py
    export PATH="$PWD/.tools/go/bin:$PATH" GOPATH="$PWD/.tools/gopath" GOCACHE="$PWD/.tools/cache" GOTOOLCHAIN=local CGO_ENABLED=0
    go test -overlay=runs/r72/overlay.json ./internal/engine
    go build -overlay=runs/r72/overlay.json -o runs/r72/connect72 ./cmd/accelerator

香港实验目录 /opt/lab72 下放 runs/r72 的 lab72.py、test72.py 和 research/rounds/r72/fresh.py，bin/connect72 使用上述独立构建，bin/checknode 和 bin/acceleratord 指向 R70。ready.json 是常驻服务同名文件的就绪快照，运行前核对相同。实验的工作目录要足够短以容纳 Unix socket。A 用动态用户，C 在独立实验目录中用以下命令。B 用 fresh.py 替换 test72.py 和参数，启动额外空仓预热服务，实际遇到订阅异常，不建议并开第二订阅。

    export PYTHONPATH=/opt/ipfs-preheat70
    /opt/ipfs-preheat70/venv/bin/python -B /opt/lab72/test72.py /opt/lab72 150

将每次独立 test-*/events.jsonl 存入 VM 的 runs/hk72-a、runs/hk72-b、runs/hk72-c。复算命令如下。

    for k in a b c; do python3 research/rounds/r72/stats.py runs/hk72-$k/events.jsonl > docs/results/r72-$k.txt; done
    python3 research/rounds/r72/stages.py runs/hk70-1 runs/hk70-2 runs/hk72-a runs/hk72-c
    python3 research/rounds/r72/view.py runs/hk72-{a,b,c}/events.jsonl > docs/results/r72.html
    .browser-env/bin/python research/rounds/r72/check.py

stats 的配对差为后组减前组，负数代表后组更快。first meta 只去除窗口内重复根。first and cold warm meta 受预热处理影响，不能用来估算全部事件收益。

汇总执行 python3 research/rounds/r72/pairs.py。B、C 估算原生对按需和按需对预连接，A、C 比较常驻和按需，最后附 R70 加 A、C 的描述性汇总。不同窗口不视为相同实验条件。

A 使用 systemd-run --unit=lab72a --property=DynamicUser=yes --property=StateDirectory=lab72 --property=WorkingDirectory=/var/lib/lab72 --property=MemoryMax=1750M --property=RuntimeMaxSec=300 --property=Environment=PYTHONPATH=/opt/ipfs-preheat70 /opt/ipfs-preheat70/venv/bin/python -B /opt/lab72/test72.py /opt/lab72 150。B、C 由管理员在香港独立目录内运行，未改变系统用户配置。

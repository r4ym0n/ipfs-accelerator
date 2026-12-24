set -eu
mkdir -p runs/r163
sed 's/const maxBytes = 4 << 20/const maxBytes = 8 << 20/' internal/engine/inject.go >runs/r163/inject.go.txt
printf '{"Replace":{"%s/internal/engine/inject.go":"%s/runs/r163/inject.go.txt"}}\n' "$PWD" "$PWD" >runs/r163/overlay.json
go build -mod=readonly -overlay=runs/r163/overlay.json -o runs/r163/acceleratord ./cmd/accelerator
cd runs/r163
ln -sf ../r160/seeded seeded
GOMAXPROCS=2 GOMEMLIMIT=360MiB PYTHONPATH=../../research/rounds/r160:../../research/rounds/r162 python3 ../../research/rounds/r162/serial.py >serial.jsonl
grep '"case"' serial.jsonl

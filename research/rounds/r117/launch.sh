set -eu
root="$PWD"
cd runs/r117
PYTHONPATH="$root/research/rounds/r70:$root/research/rounds/r96" "$root/.venv/bin/python" -B "$root/research/rounds/r117/local.py"

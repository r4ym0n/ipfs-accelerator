set -eu
root="$PWD"
cd runs/r117
PYTHONPATH="$root/deploy/r70:$root/deploy/r96" "$root/.venv/bin/python" -B "$root/deploy/r117/local.py"

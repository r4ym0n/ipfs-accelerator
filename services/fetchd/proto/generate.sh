#!/bin/sh
# Regenerate the checked-in wire-compatible client bindings.
# Requires: python -m pip install grpcio-tools==1.86.1
set -eu
cd "$(dirname "$0")"
${PYTHON:-python3} -m grpc_tools.protoc -I. --python_out=../src --grpc_python_out=../src geyser.proto solana-storage.proto
rm -f ../src/solana_storage_pb2_grpc.py

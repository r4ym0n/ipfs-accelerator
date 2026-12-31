import importlib.util
import json
from pathlib import Path


def load_module(name, filename):
    path = Path(__file__).with_name(filename)
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


obs = load_module("r256_obs", "observe_solana_latency.py")
analyzer = load_module("r256_analyzer", "analyze_solana_latency.py")


def shortvec(value):
    out = bytearray()
    while True:
        byte = value & 0x7f
        value >>= 7
        if value:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            return bytes(out)


def b58decode(text):
    alphabet = obs.B58
    value = 0
    for char in text:
        value = value * 58 + alphabet.index(char)
    raw = value.to_bytes((value.bit_length() + 7) // 8, "big") if value else b""
    return b"\0" * (len(text) - len(text.lstrip("1"))) + raw


def create_data(name="name", symbol="SYM", uri="ipfs://bafkreibi4qdb4btsyyw3avl37pwycodexcr4tegsap5atvcy6weo3ydjrq"):
    out = bytearray(obs.CREATE_V2_DISCRIMINATOR)
    for value in (name, symbol, uri):
        raw = value.encode()
        out.extend(len(raw).to_bytes(4, "little"))
        out.extend(raw)
    out.extend(b"c" * 32)
    out.extend(b"\0")
    return bytes(out)


def wire_tx(program=None, mint=None, data=None, version="legacy"):
    program = program or b58decode(obs.PUMP_PROGRAM)
    mint = mint or b"m" * 32
    payer = b"p" * 32
    keys = [mint, payer, program]
    data = data if data is not None else create_data()
    sigs = shortvec(1) + b"s" * 64
    prefix = b"\x80" if version == 0 else b""
    header = b"\x02\x00\x01"
    message = bytearray(prefix + header + shortvec(len(keys)) + b"".join(keys) + b"b" * 32)
    ix_data = bytes([2]) + shortvec(2) + bytes([0, 1]) + shortvec(len(data)) + data
    message.extend(shortvec(1) + ix_data)
    if version == 0:
        message.extend(shortvec(0))
    return sigs + bytes(message)


def test_b58_roundtrip():
    raw = b"\0\0abc"
    assert obs.b58decode(obs.b58encode(raw)) == raw


def test_parse_create_v2_instruction_data():
    row = obs.parse_create_instruction_data(create_data("Token", "TOK", "ipfs://cid"))
    assert row["name"] == "Token"
    assert row["symbol"] == "TOK"
    assert row["uri"] == "ipfs://cid"
    assert row["instruction"] == "create_v2"


def test_extract_create_from_legacy_wire_tx():
    mint = b"m" * 32
    events = obs.extract_pump_creates_from_wire_tx(wire_tx(mint=mint, version="legacy"))
    assert len(events) == 1
    assert events[0]["mint"] == obs.b58encode(mint)
    assert events[0]["signature"] == obs.b58encode(b"s" * 64)
    assert events[0]["tx_version"] == "legacy"


def test_extract_create_from_v0_wire_tx():
    events = obs.extract_pump_creates_from_wire_tx(wire_tx(version=0))
    assert len(events) == 1
    assert events[0]["tx_version"] == 0


def test_instruction_filters_match_create_and_create_v2():
    filters = obs.create_instruction_filters()
    assert len(filters) == 2
    assert {x["memcmp"][0]["bytes"] for x in filters} == {
        obs.CREATE_DISCRIMINATOR.hex(), obs.CREATE_V2_DISCRIMINATOR.hex()
    }


def test_preconf_budget_models_slot_minimum():
    budget = obs.PreconfBudget()
    assert budget.charge(10) is False
    assert budget.estimated_credits == 300
    assert budget.charge(10) is False
    assert budget.estimated_credits == 300
    for _ in range(29):
        budget.charge(10)
    assert budget.estimated_credits == 310


def test_analyzer_pairwise_lead_and_cost(tmp_path):
    rows = [
        {"type": "observation", "source": "helius-preconf", "key": "sig:mint", "mint": "mint",
         "signature": "sig", "mono_ns": 1_000_000_000, "time_ms": 1, "extraction": "wire"},
        {"type": "observation", "source": "pumpdev", "key": "sig:mint", "mint": "mint",
         "signature": "sig", "mono_ns": 1_200_000_000, "time_ms": 1, "extraction": "json"},
        {"type": "observation", "source": "helius-tx-processed", "key": "sig:mint", "mint": "mint",
         "signature": "sig", "mono_ns": 1_100_000_000, "time_ms": 1, "extraction": "logs"},
        {"type": "frame", "source": "helius-preconf", "slot": 9, "signature": "sig", "tx_bytes": 10,
         "parse_status": "ok"},
        {"type": "frame", "source": "helius-preprocessed", "slot": 9, "signature": "sig2", "tx_bytes": 10,
         "parse_status": "ok"},
    ]
    inp = tmp_path / "rows.jsonl"
    inp.write_text("".join(json.dumps(row) + "\n" for row in rows))
    result = analyzer.analyze(str(inp))
    pair = result["pairwise"]["helius-preconf_vs_pumpdev"]
    assert pair["p50"] == 200
    assert pair["left_first"] == 1
    assert result["estimated_costs"]["helius-preconf"]["estimated_credits"] == 300
    assert result["estimated_costs"]["helius-preprocessed"]["estimated_credits"] == 0.1
    assert result["coverage"]["pumpdev"]["reference_covered"] == 1


def test_parse_v1_wire_transaction():
    mint = bytes([3]) * 32
    payer = bytes([4]) * 32
    keys = [mint, payer, b58decode(obs.PUMP_PROGRAM)]
    create = create_data(uri="ipfs://v1cid")
    headers = bytes([2, 2]) + len(create).to_bytes(2, "little")
    payload = bytes([0, 1]) + create
    message = bytearray([0x81, 2, 0, 1])
    message += (0).to_bytes(4, "little")
    message += bytes([9]) * 32
    message += bytes([1, len(keys)])
    message += b"".join(keys)
    message += headers + payload
    sig = bytes([8]) * 64
    tx = bytes(message) + sig + bytes([7]) * 64

    tx_row = obs.parse_solana_wire_transaction(tx)
    assert tx_row["signature"] == obs.b58encode(sig)
    assert tx_row["keys"] == keys
    ix = tx_row["instructions"][0]
    assert ix["program_idx"] == 2
    assert ix["accounts"] == [0, 1]
    assert obs.parse_create_instruction_data(ix["data"])["uri"] == "ipfs://v1cid"

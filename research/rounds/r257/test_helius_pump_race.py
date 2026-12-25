import json
import struct

import helius_pump_race as race


def test_b58encode_known_values():
    assert race.b58encode(b"\0") == "1"
    assert race.b58encode(b"\0\0\1") == "112"
    assert race.b58encode(bytes(32)) == "11111111111111111111111111111111"


def test_create_v2_discriminator_is_supported():
    assert bytes.fromhex("d6904cec5f8b31b4") in race.CREATE_VARIANTS
    assert race.CREATE_VARIANTS[bytes.fromhex("d6904cec5f8b31b4")] == ("create_v2", 5)


def test_decode_create_instruction_prefix_fields():
    def string(value):
        raw = value.encode()
        return struct.pack("<I", len(raw)) + raw

    data = bytes.fromhex("d6904cec5f8b31b4") + string("Name") + string("SYM") + string("ipfs://cid") + bytes(32)
    keys = [bytes([i + 1]) * 32 for i in range(8)]
    accounts = bytes(range(8))
    row = race.decode_create_instruction(data, keys, accounts, user_index=5)
    assert row["name"] == "Name"
    assert row["symbol"] == "SYM"
    assert row["uri"] == "ipfs://cid"
    assert row["mint"] == race.b58encode(keys[0])
    assert row["user"] == race.b58encode(keys[5])


def test_analyze_pairs_by_first_signature(tmp_path):
    rows = [
        {"type": "source_state", "source": "helius_grpc", "state": "connected", "mono": 10.0},
        {"type": "source_state", "source": "pumpdev", "state": "connected", "mono": 11.0},
        {"type": "create", "source": "helius_grpc", "signature": "sig", "mono": 13.100, "ts": 100.1,
         "mint": "mint", "uri": "uri", "grpc_created_at_ms": 100050},
        {"type": "create", "source": "pumpdev", "signature": "sig", "mono": 13.150, "ts": 100.15,
         "mint": "mint", "uri": "uri"},
        {"type": "create", "source": "helius_grpc", "signature": "sig", "mono": 13.200, "ts": 100.2,
         "mint": "mint", "uri": "uri"},
    ]
    path = tmp_path / "events.ndjson"
    path.write_text("".join(json.dumps(r) + "\n" for r in rows))
    result = race.analyze(path, warmup=1.0)
    assert result["paired_signatures"] == 1
    delta = result["paired_delta_ms_grpc_minus_pumpdev"]
    assert delta["count"] == 1
    assert round(delta["p50"], 3) == -50.0
    assert result["paired_mint_exact_match"] == 1
    assert result["paired_uri_exact_match"] == 1

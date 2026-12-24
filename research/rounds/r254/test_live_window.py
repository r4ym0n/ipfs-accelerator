import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

import live_window


DIRECT_CID = "bafkreiefevysjoiwmjb4ltpqqttfbec2xrfed5db6fwdlzq7j2bpupszo4"
WRAPPER_CID = "bafkreibic6wndbfuuwoxazwe7q5hpgfofrn2q7qjew2qqwl3ghlrqaxezi"
WRAPPER_TO = "0x4ec87b66f2a1543f5b3b3de6e21894ee52906666"


def encode_wrapper(text, key_hex):
    data = bytearray(text.encode())
    key = bytes.fromhex(key_hex.removeprefix("0x"))
    for chunk in range(8, len(data), 32):
        size = min(20, len(data) - chunk)
        for idx in range(size):
            data[chunk + idx] ^= key[idx]
    return bytes(data)


def test_direct_abi_string_extracts_cid():
    body = len(DIRECT_CID).to_bytes(32, "big") + DIRECT_CID.encode()
    input_hex = "0x12345678" + body.hex()
    got = live_window.extract_meta_cid(input_hex)
    assert got["meta_cid"] == DIRECT_CID
    assert got["extractor"] == "abi-string-scan"


def test_xor_wrapper_extracts_cid():
    encoded = encode_wrapper(WRAPPER_CID, WRAPPER_TO)
    input_hex = "0xf752ef6c" + (b"x" * 100 + bytes([len(WRAPPER_CID)]) + encoded).hex()
    got = live_window.extract_meta_cid(input_hex, WRAPPER_TO)
    assert got["meta_cid"] == WRAPPER_CID
    assert got["extractor"] == "xor-address-scan"


def test_xor_wrapper_requires_target_key():
    encoded = encode_wrapper(WRAPPER_CID, WRAPPER_TO)
    input_hex = "0xf752ef6c" + (bytes([len(WRAPPER_CID)]) + encoded).hex()
    assert live_window.extract_meta_cid(input_hex, "0x" + "00" * 20) is None

"""Minimal Solana wire-transaction parser for pump.fun create intake."""
if __package__:
    from .fetchd_core import PUMP_PROGRAM, b58encode
else:
    from fetchd_core import PUMP_PROGRAM, b58encode

PUMP_CREATE_INSTRUCTION_DISCRIMINATOR = bytes([24, 30, 200, 40, 5, 28, 7, 119])
PUMP_CREATE_V2_INSTRUCTION_DISCRIMINATOR = bytes([214, 144, 76, 236, 95, 139, 49, 180])


class TxParseError(ValueError):
    pass


class UnsupportedTxVersion(TxParseError):
    pass


def read_shortvec(buf, pos):
    value = shift = 0
    while True:
        if pos >= len(buf) or shift > 28:
            raise TxParseError("shortvec")
        byte = buf[pos]
        pos += 1
        value |= (byte & 0x7f) << shift
        if byte < 128:
            return value, pos
        shift += 7


def parse_create_instruction_data(data):
    """Decode pump create/create_v2 instruction args needed for intake."""
    if data[:8] not in (PUMP_CREATE_INSTRUCTION_DISCRIMINATOR, PUMP_CREATE_V2_INSTRUCTION_DISCRIMINATOR):
        return None
    pos = 8
    fields = []
    for _ in range(3):
        if pos + 4 > len(data):
            raise TxParseError("create_string_len")
        size = int.from_bytes(data[pos:pos + 4], "little")
        pos += 4
        if size > 4096 or pos + size > len(data):
            raise TxParseError("create_string")
        fields.append(data[pos:pos + size])
        pos += size
    if pos + 32 > len(data):
        raise TxParseError("create_creator")
    try:
        name, symbol, uri = [x.decode("utf-8") for x in fields]
    except UnicodeDecodeError as exc:
        raise TxParseError("create_utf8") from exc
    return {
        "name": name,
        "symbol": symbol,
        "uri": uri,
        "creator": b58encode(data[pos:pos + 32]),
        "instruction": "create_v2" if data[:8] == PUMP_CREATE_V2_INSTRUCTION_DISCRIMINATOR else "create",
    }


def parse_solana_wire_transaction(raw):
    """Parse legacy/v0 signatures-first and SIMD-0385 v1 wire transactions."""
    if raw and raw[0] == 0x81:
        return parse_solana_v1_wire_transaction(raw)
    pos = 0
    sig_count, pos = read_shortvec(raw, pos)
    if sig_count == 0 or sig_count > 32 or pos + sig_count * 64 > len(raw):
        raise TxParseError("signatures")
    first_sig = raw[pos:pos + 64]
    pos += sig_count * 64
    if pos >= len(raw):
        raise TxParseError("message")
    if raw[pos] & 0x80:
        version = raw[pos] & 0x7f
        pos += 1
        if version != 0:
            raise UnsupportedTxVersion("v" + str(version))
    else:
        version = "legacy"
    if pos + 3 > len(raw):
        raise TxParseError("header")
    pos += 3
    key_count, pos = read_shortvec(raw, pos)
    if key_count > 256 or pos + key_count * 32 > len(raw):
        raise TxParseError("account_keys")
    keys = [raw[pos + i * 32:pos + (i + 1) * 32] for i in range(key_count)]
    pos += key_count * 32
    if pos + 32 > len(raw):
        raise TxParseError("blockhash")
    pos += 32
    ix_count, pos = read_shortvec(raw, pos)
    instructions = []
    for _ in range(ix_count):
        if pos >= len(raw):
            raise TxParseError("instruction")
        program_idx = raw[pos]
        pos += 1
        account_count, pos = read_shortvec(raw, pos)
        if account_count > 256 or pos + account_count > len(raw):
            raise TxParseError("instruction_accounts")
        accounts = list(raw[pos:pos + account_count])
        pos += account_count
        data_len, pos = read_shortvec(raw, pos)
        if data_len > 4096 or pos + data_len > len(raw):
            raise TxParseError("instruction_data")
        data = raw[pos:pos + data_len]
        pos += data_len
        instructions.append({"program_idx": program_idx, "accounts": accounts, "data": data})
    return {
        "version": version,
        "signature": b58encode(first_sig),
        "keys": keys,
        "instructions": instructions,
    }


def parse_solana_v1_wire_transaction(raw):
    """Parse SIMD-0385 v1: message first, fixed signatures at the tail."""
    pos = 1
    if pos + 3 + 4 + 32 + 2 > len(raw):
        raise TxParseError("v1_header")
    num_signers = raw[pos]
    pos += 3
    config_mask = int.from_bytes(raw[pos:pos + 4], "little")
    pos += 4 + 32
    ix_count = raw[pos]
    key_count = raw[pos + 1]
    pos += 2
    if ix_count > 64 or key_count > 96 or pos + key_count * 32 > len(raw):
        raise TxParseError("account_keys")
    keys = [raw[pos + i * 32:pos + (i + 1) * 32] for i in range(key_count)]
    pos += key_count * 32
    config_len = bin(config_mask).count("1") * 4
    if pos + config_len + ix_count * 4 > len(raw):
        raise TxParseError("v1_config")
    pos += config_len
    headers = []
    for _ in range(ix_count):
        program_idx, account_count = raw[pos], raw[pos + 1]
        data_len = int.from_bytes(raw[pos + 2:pos + 4], "little")
        headers.append((program_idx, account_count, data_len))
        pos += 4
    instructions = []
    for program_idx, account_count, data_len in headers:
        if pos + account_count + data_len > len(raw):
            raise TxParseError("instruction_data")
        accounts = list(raw[pos:pos + account_count])
        pos += account_count
        data = raw[pos:pos + data_len]
        pos += data_len
        instructions.append({"program_idx": program_idx, "accounts": accounts, "data": data})
    if num_signers == 0 or num_signers > 64 or pos + num_signers * 64 > len(raw):
        raise TxParseError("signatures")
    first_sig = raw[pos:pos + 64]
    return {
        "version": 1,
        "signature": b58encode(first_sig),
        "keys": keys,
        "instructions": instructions,
    }


def extract_pump_creates_from_wire_tx(raw):
    tx = parse_solana_wire_transaction(raw)
    encoded_keys = [b58encode(x) for x in tx["keys"]]
    out = []
    for ix in tx["instructions"]:
        program_idx = ix["program_idx"]
        if program_idx >= len(encoded_keys) or encoded_keys[program_idx] != PUMP_PROGRAM:
            continue
        try:
            decoded = parse_create_instruction_data(ix["data"])
        except TxParseError:
            continue
        if not decoded:
            continue
        mint = ""
        if ix["accounts"] and ix["accounts"][0] < len(encoded_keys):
            mint = encoded_keys[ix["accounts"][0]]
        row = dict(decoded)
        row.update({"mint": mint, "signature": tx["signature"], "tx_version": tx["version"]})
        out.append(row)
    return out


def create_instruction_filters():
    filters = []
    for discriminator in (PUMP_CREATE_INSTRUCTION_DISCRIMINATOR, PUMP_CREATE_V2_INSTRUCTION_DISCRIMINATOR):
        filters.append({
            "programId": PUMP_PROGRAM,
            "memcmp": [{"offset": 0, "bytes": discriminator.hex(), "encoding": "hex"}],
        })
    return filters

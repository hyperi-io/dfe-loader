#!/usr/bin/env python3
# Project:   dfe-loader
# File:      benches/instr/fixtures/expected.py
# Purpose:   Writes the W2 messages and records and every arm's expected bytes and digest
# Language:  Python
#
# License:   BUSL-1.1
# Copyright: (c) 2026 HYPERI PTY LIMITED

"""Write the W2 messages and each workload's `expected.json`.

Run it from any directory: `python3 expected.py`. It reads `w1/events.ndjson`
and `columns.tsv`, and shares no code with the loader. A row's columns follow
the loader's documented extraction rules, and a row's bytes follow the
ClickHouse RowBinary format. A digest is FNV-1a 64 over each record as its
length (8 bytes, little endian) then its bytes.
"""

import json
import struct
from datetime import UTC, datetime, timedelta
from pathlib import Path

HERE = Path(__file__).resolve().parent
BATCH = 100
DATABASE = "dfe"
DEFAULT_TABLE = "main"
DEFAULT_ORG = "default"
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
FNV_OFFSET = 0xCBF29CE484222325
FNV_PRIME = 0x100000001B3
MASK = 0xFFFFFFFFFFFFFFFF

type Columns = list[tuple[str, str]]
type Values = dict[str, str | int]


def fnv(records: list[bytes]) -> int:
    """Return the digest of `records` in order."""
    state = FNV_OFFSET
    for record in records:
        for byte in struct.pack("<Q", len(record)) + record:
            state = ((state ^ byte) * FNV_PRIME) & MASK
    return state


def instant(text: str) -> datetime:
    """Return the UTC instant an ISO 8601 text names."""
    return datetime.fromisoformat(text).astimezone(UTC)


def utc_ms(text: str) -> int:
    """Return the milliseconds since the epoch of the instant `text` names."""
    return (instant(text) - EPOCH) // timedelta(milliseconds=1)


def utc_text(text: str) -> str:
    """Return the instant as `YYYY-MM-DDTHH:MM:SS.fffZ`."""
    when = instant(text)
    return when.strftime("%Y-%m-%dT%H:%M:%S.") + f"{when.microsecond // 1000:03d}Z"


def varint(number: int) -> bytes:
    """Return the LEB128 form RowBinary gives a length."""
    out = bytearray()
    while True:
        low = number & 0x7F
        number >>= 7
        out.append(low | (0x80 if number else 0))
        if not number:
            return bytes(out)


def string(text: str) -> bytes:
    """Return a RowBinary String."""
    raw = text.encode("utf-8")
    return varint(len(raw)) + raw


def read_columns() -> Columns:
    """Return the table's columns, in order."""
    rows = (HERE / "columns.tsv").read_text().splitlines()
    return [(name, kind) for name, kind in (row.split("\t") for row in rows)]


def promoted(record: dict, columns: Columns) -> tuple[str, Values]:
    """Return the table a record lands in and the values its columns take.

    A column no rule fills is left out. `_json` is the payload, never a value.
    """
    source = record.get("_source")
    table = f"{DATABASE}.{source or DEFAULT_TABLE}"
    values: Values = {}
    for name, _ in columns:
        if name == "_json":
            continue
        if name == "_timestamp":
            values[name] = utc_text(record["timestamp"])
        elif name == "_timestamp_received":
            values[name] = utc_text(record[name])
        elif name == "_org_id":
            values[name] = record.get(name) or DEFAULT_ORG
        elif name == "_source":
            if source:
                values[name] = source
        elif name in record:
            values[name] = record[name]
    return table, values


def canonical(table: str, values: Values) -> bytes:
    """Return the text a processed message is digested as."""
    out = table + "\n"
    for name, value in values.items():
        text = json.dumps(value, separators=(",", ":"), ensure_ascii=False)
        out += f"{name}={text}\n"
    return out.encode("utf-8")


def rowbinary(values: Values, payload: bytes, columns: Columns) -> bytes:
    """Return one row as RowBinary, with the payload as the `_json` column."""
    out = bytearray()
    for name, kind in columns:
        if name == "_json":
            out += varint(len(payload)) + payload
        elif kind == "DateTime64(3)":
            out += struct.pack("<q", utc_ms(str(values[name])))
        elif kind in ("String", "LowCardinality(String)"):
            out += string(str(values.get(name, "")))
        elif kind == "Int32":
            out += struct.pack("<i", int(values.get(name, 0)))
        elif kind == "UInt64":
            out += struct.pack("<Q", int(values.get(name, 0)))
        else:
            raise SystemExit(f"no RowBinary writer for {kind}")
    return bytes(out)


def entry(records: list[bytes]) -> dict[str, int | str]:
    """Return what an arm's step must make from `records`."""
    return {
        "records": len(records),
        "bytes": sum(len(record) for record in records),
        "digest": f"{fnv(records):016x}",
    }


def write(path: Path, document: dict) -> None:
    """Write `document` as JSON with a final newline."""
    path.write_text(json.dumps(document, indent=2) + "\n")


def w1(columns: Columns) -> list[bytes]:
    """Write W1's expected file and return the events."""
    lines = (HERE / "w1/events.ndjson").read_text().splitlines()
    events = [line.encode() for line in lines]
    batch = [events[i % len(events)] for i in range(BATCH)]
    texts: list[bytes] = []
    rows: list[bytes] = []
    for payload in batch:
        table, values = promoted(json.loads(payload), columns)
        texts.append(canonical(table, values))
        rows.append(rowbinary(values, payload, columns))
    # A processed message's bytes are the payload it carries, not its text.
    processed = entry(texts) | {"bytes": sum(len(payload) for payload in batch)}
    write(
        HERE / "w1/expected.json",
        {
            "control_copy_batch_b100": entry(batch),
            "fan_out_batch_b100": entry(batch),
            "process_batch_b100": processed,
            "encode_batch_b100": entry(rows),
            "sink_batch_b100": entry(rows),
            "sink_only_batch_b100": entry(rows),
        },
    )
    return events


def w2(events: list[bytes]) -> None:
    """Write W2's four messages, the records they split into, and its expected file."""
    messages = [
        ("m0_array.json", "array", 0, 5),
        ("m1_ndjson.ndjson", "ndjson", 5, 10),
        ("m2_array.json", "array", 2, 7),
        ("m3_ndjson.ndjson", "ndjson", 7, 12),
    ]
    split: list[bytes] = []
    for name, kind, start, end in messages:
        records = [events[i % len(events)] for i in range(start, end)]
        if kind == "array":
            body = b"[" + b",".join(records) + b"]"
        else:
            body = b"\n".join(records) + b"\n"
        (HERE / "w2" / name).write_bytes(body)
        split.extend(records)
    (HERE / "w2/records.ndjson").write_bytes(b"\n".join(split) + b"\n")
    done = entry(split * (BATCH // len(split)))
    write(
        HERE / "w2/expected.json",
        {
            "control_copy_batch_b100": done,
            "split_batch_b100": done,
            "fan_out_batch_b100": done,
        },
    )


if __name__ == "__main__":
    w2(w1(read_columns()))

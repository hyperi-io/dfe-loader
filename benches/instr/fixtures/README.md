# benches/instr fixtures

The records the `instr` bench feeds the loader, and what each arm must make from them.

| File | What it holds |
|---|---|
| `columns.tsv` | The 10 columns every table in the bench has, as name and ClickHouse type, tab separated. `_json` is the raw payload column. |
| `w1/events.ndjson` | 8 records for W1: Cisco IOS, Cylance and no source, two orgs and none, one offset timestamp, one timestamp with no fraction, one record each missing `bytes_out` and `action`, and nested fields only `_json` stores. Every record carries `timestamp` and `_timestamp_received`, because an absent one falls to the clock and the result would change with it. |
| `w2/m0_array.json`, `w2/m2_array.json` | Messages holding 5 records as a JSON array, taken from W1's events. |
| `w2/m1_ndjson.ndjson`, `w2/m3_ndjson.ndjson` | Messages holding 5 records as newline-separated lines, taken from W1's events. |
| `w2/records.ndjson` | The 20 records the four W2 messages split into, in order. |
| `w1/expected.json`, `w2/expected.json` | For each arm, the records, bytes and digest one step must make. |

`expected.py` writes the `w2` files and both `expected.json` files from `w1/events.ndjson` and `columns.tsv` alone, with the standard library, and shares no code with the loader. Run it with `python3 expected.py` from any directory.

The expected files come from the loader's documented rules, written out in `expected.py`: a table is `dfe.<_source>` or `dfe.main`, `_org_id` defaults to `default`, a timestamp becomes UTC milliseconds, and a column no field fills takes its type's default. A row's bytes follow the ClickHouse RowBinary format. They never come from a bench run, so a change that alters a result fails teardown instead of resetting what it is checked against.

A digest is FNV-1a 64 over each record as its length (8 bytes, little endian) then its bytes. A step is one batch of B = 100 records, so the digest covers one iteration's output and N never changes it.

| Arm | What the digest covers |
|---|---|
| W1 `control_copy`, `fan_out` | The 100 payloads. |
| W1 `process` | The 100 processed messages as text: the table, then each column as `name=value` with the value as compact JSON, in column order. |
| W1 `encode`, `sink`, `sink_only` | The 100 RowBinary rows. |
| W2 `control_copy`, `split`, `fan_out` | The 100 records the 20 messages split into. |

<!--
  Project:      dfe-loader
  File:         docs/clickhouse/schema-cache.md
  Purpose:      Schema reflection, the TTL cache, and mismatch recovery
  Language:     Markdown

  License:      BUSL-1.1
  Copyright:    (c) 2026 HYPERI PTY LIMITED
-->

# Schema reflection and caching

The dynamic insert path needs to know a table's columns and their types before it can encode a row. dfe-loader holds no compile-time schema -- it reflects the live table from `system.columns` and caches the result with a TTL.

A row is encoded against the cached schema until it expires, and with `schema.refresh_on_error` on, the default, a drift error drops the entry so the next attempt reads the table again.

```mermaid
---
config:
  theme: base
  look: neo
  fontFamily: Inter, -apple-system, Segoe UI, Roboto, Helvetica, Arial, sans-serif
  flowchart:
    curve: linear
    nodeSpacing: 40
    rankSpacing: 64
    padding: 18
    wrappingWidth: 280
    htmlLabels: true
  elk:
    preset: modelOrder
    nodePlacementStrategy: BRANDES_KOEPF
    nodePlacementAlignment: BALANCED
  themeVariables:
    fontSize: 15px
    lineColor: "#64748B"
    primaryTextColor: "#0F172A"
    nodeBorder: "#334155"
    clusterBorder: "#0072B2"
    edgeLabelBackground: "#FFFFFF"
  themeCSS: >-
    p{margin:0}
    .node[data-look] rect,.node[data-look] path,.node[data-look] polygon,.node[data-look] .outer-path{filter:drop-shadow(0 1px 2px rgba(15,23,42,.10)) drop-shadow(0 6px 14px rgba(15,23,42,.10))}
    .node rect{rx:10px;ry:10px}
    .cluster rect{rx:16px;ry:16px}
    .node .label div{min-width:150px}
    .node.decision .label div{min-width:0}
    .cluster[data-look] rect{filter:none}
    .nodeLabel{line-height:1.35}
    .nodeLabel b{font-weight:600;font-size:15px;letter-spacing:-0.01em}
    .nodeLabel span{font-size:12.5px;font-weight:400;color:#334155}
    .cluster-label span.nodeLabel{display:inline-block;background:#FFFFFF;color:#0B2A3F;border:1.5px solid #0072B2;border-radius:999px;padding:2px 12px;font-size:11.5px;font-weight:700;letter-spacing:.09em;text-transform:uppercase}
    .flowchart-link{stroke-width:1.75px}
    .labelBkg{background:transparent!important}
    span.edgeLabel{display:inline-block;background:#FFFFFF!important;color:#1E293B;border:1px solid #94A3B8;border-radius:999px;padding:2px 10px;font-size:12px;font-weight:500}
    span.edgeLabel p{background:transparent!important}
    span.edgeLabel:empty{display:none}
    .label-icon{width:20px;height:20px;vertical-align:-4px;margin-right:6px}
    .icon-shape path[stroke-width="0"][fill="none"]{fill:#FFFFFF;stroke:#FFFFFF;stroke-width:12px;stroke-linejoin:round}
    .icon-shape p{background:transparent!important;color:#0F172A}
    .ingest .label-icon{color:#0E8A7D}
    .xform .label-icon{color:#7B4FB0}
    .load .label-icon{color:#0072B2}
    .bus .label-icon{color:#A8517F}
    .store .label-icon{color:#00785A}
    .ui .label-icon{color:#D9480F}
    .ext .label-icon{color:#64748B}
---
flowchart TB
    accTitle: L4 Detail -- Schema cache read and recovery
    accDescr: An insert uses the cached schema when it is fresh, else reads system.columns. The rows are encoded and inserted. A drift error invalidates the table's entry so the retry reads the schema again, and any other answer ends the attempt.
    subgraph R1["1 Schema"]
        direction LR
        fresh{"<b>Cached and<br/>fresh?</b>"}
        cached("<b>Cached schema</b>")
        fetch("<b>Read columns</b>")
        fresh -->|yes| cached
        fresh -->|no| fetch
    end
    subgraph R2["2 Insert"]
        direction LR
        insert("<b>Encode, insert</b>")
        drift{"<b>Drift<br/>error?</b>"}
        done(["<b>Attempt ends</b>"])
        invalidate(["<b>Invalidate</b>"])
        insert --> drift
        drift -->|no| done
        drift -->|yes| invalidate
    end
    R1 --> R2
  class fresh,drift decision
  class cached store
  class fetch,insert,done,invalidate part
    %% merrow:begin
    classDef ingest fill:#FFFFFF,stroke:#0E8A7D,stroke-width:3px,color:#0F172A
    classDef xform fill:#FFFFFF,stroke:#7B4FB0,stroke-width:3px,color:#0F172A
    classDef load fill:#FFFFFF,stroke:#0072B2,stroke-width:3px,color:#0F172A
    classDef bus fill:#FFFFFF,stroke:#A8517F,stroke-width:3px,color:#0F172A
    classDef store fill:#FFFFFF,stroke:#00785A,stroke-width:3px,color:#0F172A
    classDef ui fill:#FFFFFF,stroke:#D9480F,stroke-width:3px,color:#0F172A
    classDef ext fill:#F4F6F8,stroke:#94A3B8,stroke-width:1.5px,stroke-dasharray:5 4,color:#0F172A
    classDef decision fill:#FFFFFF,stroke:#9A6700,stroke-width:3px,color:#0F172A
    classDef error fill:#FFFFFF,stroke:#C2410C,stroke-width:3px,color:#0F172A
    classDef control fill:#FFFFFF,stroke:#334155,stroke-width:3px,color:#0F172A
    classDef part fill:#FFFFFF,stroke:#94A3B8,stroke-width:1.5px,color:#0F172A
    style R1 fill:none,stroke:#0072B2,stroke-width:1.5px,stroke-dasharray:6 4
    style R2 fill:none,stroke:#0072B2,stroke-width:1.5px,stroke-dasharray:6 4
    %% merrow:end
```

*Figure 1. L4 Detail -- Schema cache read and recovery, with `schema.refresh_on_error` on.* Up: [ClickHouse insert layer](README.md).

## Reflection

`fetch_dynamic_schema` queries `system.columns` for one table and builds a
`DynamicSchema`: the columns in declaration (position) order, each parsed into a
structured `ParsedType` (Nullable, LowCardinality, Array, Map, DateTime64,
Decimal, Enum, ...) that drives encoding. It records, per column, whether
the column has a server-side default -- that is what lets the encoder omit an
absent-but-defaulted column (`_uuid`, `_timestamp_load`) and include every
required one. See [types.md](types.md).

## The cache

`DynamicSchemaCache` is a TTL map keyed by `database.table`, shared across
insert tasks behind an `Arc`. It is lazy, not background-refreshed:

- `get` returns the schema only if it was fetched within the TTL, so an expired
  entry reads as a miss.
- A miss triggers a fetch, and the result is inserted under the key.
- `invalidate(table)` drops one entry, and `invalidate_all` clears the map.

Lazy TTL keeps the steady state cheap (no timer threads, no work for idle
tables) and bounds how long a stale schema can persist after a benign
`ALTER`. The TTL is set once when the cache is constructed, from
`schema.cache_ttl_secs` (default 300 s).

The loader keeps a second cache of the same read, `SchemaCache` in `src/clickhouse/schema.rs`, which decides the fields the header extractor promotes. Its entries live for `schema.cache_ttl_secs` as well, and every 60 s a background task hands each entry within 30 s of expiry to the schema resolver, which re-reads its columns and comments together.

With `routing.table_schema_versions` present, the loader fills `SchemaCache` from one bulk read before its first receive and on a reload ([routing](../pipeline/routing.md#a-routing-edit-applies-without-a-restart)). It waits up to 5 s for that read, then receives without it. The default table and a `source_to_table` target it missed are retried in the background for `schema.pre_warm_retry_secs`. Any other is read when a record first names it.

## Mismatch recovery

A TTL doesn't cover a schema change that happens mid-batch so the insert path recovers on error as well. `dfe-clickhouse` reports a code that says the table changed, such as `NO_SUCH_COLUMN_IN_TABLE`, as `SchemaMismatch`. It reports `INCORRECT_DATA` that way only when the server names a column type in the RowBinary header. The table's cache entry is invalidated and the retry re-fetches from `system.columns` and re-encodes against the current schema. A non-drift error (network, auth, server down) is returned unchanged so an outage is not mistaken for schema drift.

A column dropped or retyped by an out-of-band `ALTER` fails one attempt. An added column fails nothing, since the INSERT names its columns and it fills once the cached schema refreshes.

`schema.refresh_on_error` (default `true`) switches this recovery. With `false` a drift error leaves both the encoder's entry and the loader's cached schema in place until they expire so the retries run against the stale schema. A schema fetch that failed is still discarded either way. A row the encoder refuses against a table that has changed is held until then too.

## Which codes hold a batch

The loader reads the server's code and not the message, because the message echoes the row.

`dfe-clickhouse` lists the codes that hold the batch for another attempt, and the loader asks it through `retries` in `src/clickhouse/error.rs`. They're a busy or overloaded server, the network, replication, Keeper, the OS, an object store, a part or replica, a quota, a restart and faults an operator fixes, such as a missing table or a rejected login. A batch over the partition limit isn't held either (252 with that message), since it lands once salvage splits it.

A code about a row's value, from the insert or a view, dead-letters that row. A server bug (`LOGICAL_ERROR`, `STD_EXCEPTION`) can dead-letter good rows that way and [this is what to do then](../operations.md#dead-letters-piling-up-under-one-code). A server short of time, memory or disk (159, 173, 241, 243, 74 to 76) holds its batches, because dead-lettering through an overload would empty the queue into the DLQ. [A table that stays held](../operations.md#a-table-that-stays-held) has what to do.

The code is in the dead letter's reason, the error log and the `code` label of `dfe_loader_permanent_reject_total` so a code a new server release brings shows up. With `allow_custom_error_code_in_throwif` on, keep a view's `throwIf` to codes that dead-letter the row.

Any other code on a RowBinary insert re-reads `system.columns`. A table unchanged since the rows were encoded puts the rejection on the rows: the insert returns it as permanent, salvage isolates the bad row for the DLQ and the rest land. A changed table is drift. JSONEachRow encodes against no cached types so its insert goes to salvage with no re-read.

`TOO_MANY_PARTS` for one INSERT over `max_partitions_per_insert_block` goes to salvage, because the split is what lands it. A server failure with no code never reaches the DLQ. A value the encoder rejects does, once the same re-read shows the table unchanged. If it changed, that row is encoded again against the current columns. If the re-read fails, the rejected rows are held and the cached schema stays.

## Where it lives

`dfe_clickhouse::dynamic` (`DynamicSchema`, `DynamicSchemaCache`,
`fetch_dynamic_schema`, `fetch_dynamic_schema_tcp`), read through the
inserter's widening bound in `src/clickhouse/inserter.rs`. The cache is owned by the `Inserter` and handed to each
`DynamicInsert`. See [clickhouse-ext.md](clickhouse-ext.md).

<!--
  Project:      dfe-loader
  File:         docs/pipeline/routing.md
  Purpose:      How a message is routed to a database and table
  Language:     Markdown

  License:      BUSL-1.1
  Copyright:    (c) 2026 HYPERI PTY LIMITED
-->

# Routing

Routing picks the `db.table` a message lands in, before any flattening, from fields in the message itself. The first hop (dfe-receiver or dfe-fetcher) sets `_source` and `_org_id` with its rules, so the loader reads those two header fields and evaluates no rules itself.

The table is the first of four answers that holds: a `dlq_load` topic's table, a `table_fields` value, the source a topic names, then `default_table`.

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
flowchart LR
    accTitle: L4 Detail -- Loader table choice
    accDescr: A message read from a dlq_load topic goes to dlq_load.table. Otherwise a table_fields value names the table. Otherwise the source check below decides.
    subgraph R1["1 DLQ replay"]
        direction TB
        pin{"<b>dlq_load<br/>topic?</b>"}
        replay(["<b>dlq_load.table</b>"])
        pin -->|yes| replay
    end
    subgraph R2["2 Routing field"]
        direction TB
        field{"<b>table_fields<br/>value?</b>"}
        value(["<b>Value's table</b>"])
        field -->|yes| value
    end
    onward("<b>Source</b>")
    R1 -->|no| R2
    R2 -->|no| onward
  class pin,field decision
  class replay,value store
  class onward part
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

*Figure 1. L4 Detail -- Loader table choice. The rounded ends are tables.* Up: [L3 Components -- dfe-loader](../architecture.md). Down: L4 Detail -- Loader table choice, source, below.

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
flowchart LR
    accTitle: L4 Detail -- Loader table choice, source
    accDescr: A topic named for a source gives that source's table. Otherwise the message goes to default_table.
    subgraph R3["3 Source"]
        direction LR
        topic{"<b>Source<br/>topic?</b>"}
        source(["<b>Source's table</b>"])
        fallback(["<b>default_table</b>"])
        topic -->|yes| source
        topic -->|no| fallback
    end
  class topic decision
  class source,fallback store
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
    style R3 fill:none,stroke:#0072B2,stroke-width:1.5px,stroke-dasharray:6 4
    %% merrow:end
```

*Figure 2. L4 Detail -- Loader table choice, source. The rounded ends are tables.* Up: L4 Detail -- Loader table choice, above.

The database is the org's database when `org_routes` lists the tenant, else `default_db`. `source_to_table` then maps whichever table was chosen, a `dlq_load` one aside, and a table ClickHouse reports absent falls back to `default_table` as well.

## Settings

| Setting | Effect |
| --- | --- |
| `routing.table_fields` | fields with a value that selects the table, the first one holding a value winning. Dot-notation reaches nested fields (`event.category`). Default `["_source"]` |
| `routing.default_db` | database for every org `org_routes` does not list -- default `dfe` |
| `routing.default_table` | table used when neither a `table_fields` value nor the topic names one, or the table it names does not exist -- default `main`, so an unrouted message lands in `dfe.main` |
| `routing.source_to_table` | maps a source value to the table its records land in, `{cisco-ios: network}` say -- default `{}`, so a source lands in the table of the same name |
| `routing.table_schema_versions` | each deployed table's schema version, keyed by table name, written by dfe-engine -- default absent. It limits [the tables a record may name](#where-a-record-cannot-route) and sets [what a reload reads](#a-routing-edit-applies-without-a-restart) |
| `routing.topic_suffixes` | suffixes that mark a topic as one source's topic -- default `_land` / `_load` so `cisco-ios_load` names the source `cisco-ios`. With `kafka.topics` and `kafka.topic_regex` unset, auto-discovery subscribes to the topics ending in one so an empty list or an empty suffix is rejected |
| `routing.org_id_field` | field the tenant is read from -- default `_org_id`, the common-header field the first hop stamps |
| `routing.default_org_id` | tenant for a record that has none -- default `default`, the deployment's default org |
| `routing.org_routes` | orgs that get a separate database, keyed on the tenant: `[{org_id: acme, database: acme_dfe}]` |
| `routing.external_topics` | topics an external pipeline writes straight to, each with the tenant policy below |

## How a field is resolved

`table_fields` is an ordered list. The first field carrying a value wins, and the value is the table name. A null or empty value counts as absent, so `{"_source": ""}` falls through to the next field, then the topic, then `default_table`. It never reaches the DLQ. Dot-notation walks nested objects, so `table_fields = ["event.category"]` reads `category` inside the `event` object.

A record read from a `dlq_load` topic skips `table_fields` and lands in `dlq_load.table`. Any other record that resolves to `dlq_load.table` lands in `default_table` instead. The reasons are under [loading dead letters](../configuration.md#loading-dead-letters).

The `_org_id` column takes the record's `org_id_field` value and nothing else: no column directive and no sender field such as `org_id` can set it. An absent, null or empty value lands in `default_org_id`, so every row belongs to an org. The database is `default_db` unless `org_routes` lists that tenant.

## External pipeline topics

An external pipeline is a customer's Vector, Fluentd or Logstash writing a source's Kafka topics directly. No dfe-receiver sits in front, so nothing has stripped a forged `_org_id` or `_source`, and the loader would write the record into whatever tenant and table it names. List the topic under `routing.external_topics` and the loader holds each record to the source's configured values:

```yaml
routing:
  external_topics:
    - topic: cisco-ios_land
      org_id: acme                # the source's own tenant
      allowed_org_ids: []         # empty = only org_id
      source: cisco-ios           # the source's own name
      allowed_sources: []         # empty = only source
```

On a listed topic:

- `_org_id` absent, null, empty or outside `[org_id] + allowed_org_ids` is set to `org_id`.
- `_source` absent, null, empty or outside `[source] + allowed_sources` is set to `source`.
- A value inside the list is kept.
- Nothing is rejected or dead-lettered. The record lands, in the source's configured tenant and table.

Each replacement increments `loader_external_org_id_replaced_total{topic}` or `loader_external_source_replaced_total{topic}` so a pipeline that keeps sending the wrong value shows up as a rate. A record on a topic not listed keeps the `_org_id` and `_source` it arrived with.

A dead letter read back from a `dlq_load` topic is held to the policy of the topic its record came from, whichever DFE app wrote it, and a replacement counts under that topic. Only `org_id_field` and `_source` are replaced there, since its other fields belong to the app that wrote it.

The tenant is replaced at `org_id_field`. The source is replaced in `_source` and in every field `metadata.source_fields` and `table_fields` name, so changing those lists does not open a way round the policy. The `_json` and `_raw` captures hold the payload as the sender wrote it, forged values included. The columns hold the replaced ones.

## Autoparse

Off by default. An external pipeline may write text lines rather than JSON. With a topic's `autoparse.enabled` on, the loader runs grippo's format detection over each record on that topic and loads a record a format takes as that format's fields:

```yaml
routing:
  external_topics:
    - topic: fw_land
      org_id: acme
      source: fw
      autoparse:
        enabled: true
        candidates: [syslog, cef, leef, xml, gelf]   # the default
```

- A CEF, LEEF or XML line loads with its fields at the top level (`device_vendor`, `src`). A syslog line loads its header fields, and a CEF, LEEF or XML body goes under the body's format (`cef.*`).
- A JSON record is tried only when a candidate reads JSON. `gelf` does, so a GELF document loads as GELF's fields, its `_` prefixes dropped. A plain JSON record loads as it came.
- A record no format takes loads as it would with autoparse off. A text line is then dead-lettered as not JSON. A Windows event whose `EventData` repeats `Data` is taken as `xml`, the repeated element written as a list.
- A record a format took keeps only its fields. The line it arrived as isn't kept in `_raw`.
- Autoparse runs before the tenant policy and routing, so both read the extracted fields. Each record counts on `dfe_loader_autoparse_hits_total{format}` or `dfe_loader_autoparse_misses_total`.

`candidates` names grippo formats in the order they are tried. `ndjson` is never a default: it would flatten every JSON record's nested keys. An empty list or a format this build doesn't detect fails the load. The plan is compiled when the config loads and on every reload, never per record, and a record no format takes allocates nothing.

`autowash` reads as `autoparse` in a config file, for Leeloo (The Fifth Element). A block setting both fails to load. An environment override sets the whole list (`DFE_LOADER_ROUTING__EXTERNAL_TOPICS`), where either spelling works. One indexed into the list fails the load.

## A routing edit applies without a restart

The loader watches its config file (`hot_reload.enabled`, on unless set false). On a change it rebuilds the router, the header extractor and the default table from the edited `routing` and `metadata`.

Startup pre-warms the schemas of the default table and every `source_to_table` target. A reload pre-warms each one it holds no fresh schema for and reads again one that was held absent. An absent table the routing doesn't name waits for the recheck described below. A source table the pre-warm finds absent isn't recorded absent, because the engine writes a source's routing and creates its table together. An absent default table is reported at once.

With `table_schema_versions` present, the start also reads the columns of every table the config names (`source_to_table` targets included) in `default_db`. A reload reads those with a version that moved or no fresh schema held. That is one query on `system.columns` and one on `system.tables`. The loader waits up to 5 s for the answer, then receives without it. The pre-warm goes on trying the default table and the `source_to_table` targets it missed and any other table is read when a record first names it.

A version that moves drops the table's cached columns in every database. The reload reads them again in `default_db`. In an org's own database, or when that read fails, the next record waits as its table is read.

Rows in the buffers keep the table they were routed to. `routing.dlq` is the exception: the DLQ is opened at startup so a change there logs a restart warning. The deployment contract lists `routing` and `metadata.table_capture_modes` in `hot_paths` so on Kubernetes an edit to either reaches the running pods without rolling them.

## The topic names the source when the record does not

A transform emits ECS. `_source` is a DFE header field the loader itself adds,
so nothing inside the document names the source and the topic name is the only
thing that does. `cisco-ios_load` is the output topic of exactly one source, so
a record arriving there with no `table_fields` value routes to `dfe.cisco-ios`.

A topic names a source only when one of `routing.topic_suffixes` strips off it
AND what is left does not resolve to `default_table`. Both halves matter:
`main_land` strips to the landing table, so its records have no
source of theirs and keep the default fallback. A topic with no suffix to
strip is not `{source}_land` or `{source}_load` and names no source at all.
`source_to_table` is applied before the comparison, so a source mapped onto the
landing table is landing traffic as well.

Routing by topic covers for the producer but does not hide it: the record still
gave no table, so `dfe_loader_routing_field_absent_total` increments and a
warning names the topic, the table and how many records it stands for, once a
minute per topic.

## Where a record cannot route

A record names its table so in a config with `routing.table_schema_versions` the loader routes only to a table a deployed source owns: a `source_to_table` or `table_schema_versions` table, or `default_table`. A record naming any other table, the engine's own `repository` say, lands in `default_table`, counted in `dfe_loader_unknown_table_fallback_total{table="unlisted"}` with a warning naming the topic once a minute. A dead letter still lands in its pinned `dlq_load.table`. A loader configured with no `table_schema_versions` routes any name of up to 128 bytes that starts with a letter or `_` and holds only letters, digits, `_` and `-`. Any other value lands in `default_table`.

A record routed to a table ClickHouse confirms does not exist lands in `default_table` instead, counted in `dfe_loader_unknown_table_fallback_total{table}`. The answer is held, then the table is resolved again, so a table created later starts receiving its data without a pod restart: after 60 seconds, or for a `source_to_table` target the routing names, after 1 second doubling up to 30. The warning names the move into absence and not the state, so a dead source name is announced once rather than once a minute for the life of the deployment.

## Records that wait for a table

Three kinds of record wait in the pending-schema buffer and the loader reads their tables again about every 2 s:

- those for a table with columns not read yet
- those for a default table that doesn't exist, since nothing falls back from it
- those for a missing table past the 1,024 the loader tracks, until a tracked answer expires and they land in `default_table`

What happens to a record that waits too long depends on who else holds a copy:

| Source | At `schema.pending_max_age_secs` | The age counts |
| --- | --- | --- |
| Kafka | it goes to the DLQ | while ClickHouse answers, from 0 again after a failed read |
| gRPC (default) | its sender is told to retry, or sooner at `grpc.max_hold_ms` | from arrival, an outage included |
| gRPC, `grpc.acknowledgements.enabled: false` | it goes to the DLQ | while ClickHouse answers, from 0 again after a failed read |

With no working DLQ the record keeps waiting where acknowledgements are off. On Kafka with them on it is dropped and counted in `dfe_loader_rows_lost_total`.

A full buffer (`schema.pending_max_per_table` for one table, `schema.pending_max_total` for all) holds intake until it has room. Kafka pauses its partitions and goes on polling so it stays in its group.

A gRPC sender isn't told the buffer is full. Its Push queues and is answered `UNAVAILABLE` at `grpc.max_hold_ms`, or `RESOURCE_EXHAUSTED` once `grpc.recv_buffer_size` messages are queued. With `grpc.acknowledgements.enabled: false` the queued messages were already answered OK so a crash loses them.

A stop leaves the waiting records' Kafka offsets uncommitted so the next start reads them again. With `kafka.acknowledgements.enabled: false` they were committed at receipt so a stop sends the records to the DLQ and one the DLQ doesn't take is lost.

Records from a `dlq_load` topic wait for `dlq_load.table` under [rules of their own](../configuration.md#loading-dead-letters).

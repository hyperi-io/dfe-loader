<!--
  Project:      dfe-loader
  File:         docs/configuration.md
  Purpose:      Config cascade and the settings that change behaviour
  Language:     Markdown

  License:      BUSL-1.1
  Copyright:    (c) 2026 HYPERI PTY LIMITED
-->

# Configuration

dfe-loader reads its config in four layers, each applied over the one before, so a flat ENV variable beats a nested one, which beats the file, which beats the defaults. Every setting has a safe default, so a loader started with no config file boots.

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
    accTitle: L4 Detail -- Config cascade
    accDescr: The loader starts from its hard-coded defaults, applies the YAML file over them, then the nested ENV variables, then the flat ENV variables, and validates the result.

    subgraph cascade["Config cascade, lowest first"]
        direction TB
        subgraph R1["1 Built in and file"]
            direction LR
            defaults("<b>Hard-coded<br/>defaults</b>")
            file("<b>YAML file</b>")
            defaults --> file
        end
        subgraph R2["2 Environment"]
            direction LR
            nested("<b>Nested ENV</b>")
            flat("<b>Flat ENV</b>")
            nested --> flat
        end
        R1 --> R2
    end
    config(["<b>Validated config</b>"])
    cascade --> config
  class defaults,file,nested,flat,config part
  class defaults,file,nested,flat,config part
  classDef ext fill:#F4F6F8,stroke:#94A3B8,stroke-width:1.5px,stroke-dasharray:5 4,color:#0F172A
  classDef ingest fill:#FFFFFF,stroke:#0E8A7D,stroke-width:3px,color:#0F172A
  classDef xform fill:#FFFFFF,stroke:#7B4FB0,stroke-width:3px,color:#0F172A
  classDef load fill:#FFFFFF,stroke:#0072B2,stroke-width:3px,color:#0F172A
  classDef bus fill:#FFFFFF,stroke:#A8517F,stroke-width:3px,color:#0F172A
  classDef store fill:#FFFFFF,stroke:#00785A,stroke-width:3px,color:#0F172A
  classDef ui fill:#FFFFFF,stroke:#D9480F,stroke-width:3px,color:#0F172A
  classDef decision fill:#FFFFFF,stroke:#9A6700,stroke-width:3px,color:#0F172A
  classDef error fill:#FFFFFF,stroke:#C2410C,stroke-width:3px,color:#0F172A
  classDef control fill:#FFFFFF,stroke:#334155,stroke-width:3px,color:#0F172A
  classDef part fill:#FFFFFF,stroke:#94A3B8,stroke-width:1.5px,color:#0F172A
  style cascade fill:none,stroke:#0072B2,stroke-width:1.5px,stroke-dasharray:6 4
  style R1 fill:none,stroke:#0072B2,stroke-width:1.5px,stroke-dasharray:6 4
  style R2 fill:none,stroke:#0072B2,stroke-width:1.5px,stroke-dasharray:6 4
```

*Figure 1. L4 Detail -- Config cascade. Each layer overrides the one to its left.* Up: [dfe-loader docs](README.md).

| Layer | Example |
|---|---|
| YAML file | the file `--config` or `DFE_LOADER_CONFIG` names, else `./config.yaml` or `./config.yml` |
| Nested ENV | `DFE_LOADER_CLICKHOUSE__PROTOCOL=http` |
| Flat ENV | `DFE_LOADER_CLICKHOUSE_HOSTS=a:8123,b:8123` |

Nested ENV names are derived from the key: `clickhouse.protocol` -> `DFE_LOADER_CLICKHOUSE__PROTOCOL` (a double underscore for each level of nesting). A nested ENV value is parsed as a number, bool or list where it looks like one, so `DFE_LOADER_BUFFER__FLUSH_ROWS=50000` is a number. A secret field is the exception and is read as the exact string, so a numeric password or MaxMind account ID arrives as written.

`clickhouse.username`, `clickhouse.password`, `kafka.sasl.username` and `kafka.sasl.password` take a literal value or a reference: `env:VAR` reads the variable and `file:path` reads the file. A reference is read once at startup, and one that can't be read stops startup with an error naming the variable or path, never the value. `vault:` and `aws:` references stop startup, because the loader is built without scalo's `secrets-vault` and `secrets-aws` features. SASL credentials are read only while SASL is on.

A file that `--config` or `DFE_LOADER_CONFIG` names must exist. A missing one stops startup rather than running on the defaults.

A `.env` is read when neither `--config` nor `DFE_LOADER_CONFIG` names a file, and then just the one in the working directory, into the environment the two ENV layers read. A `.env` in a parent directory belongs to another project and is never loaded.

scalo's cascade, which builds the scaling engine KEDA reads, takes the named config file and the nested ENV form as well (`DFE_LOADER_SCALING__ENABLED` or `DFE_LOADER__SCALING__ENABLED`), so `scaling.enabled` and `scaling.memory_gate_threshold` set either way reach it.

## Settings that change behaviour

### Kafka topics

`kafka.topics` names the topics the consumer group `kafka.group` (default `dfe-loader`) reads. With the list empty, the loader subscribes to the topics ending in one of `routing.topic_suffixes`, or matching `kafka.topic_regex` when that is set, and `{source}_load` suppresses `{source}_land` where both exist. Its DLQ topics are never discovered, the `dlq_load` ones aside ([loading dead letters](#loading-dead-letters)).

`kafka.acknowledgements.enabled: false` commits offsets as records arrive, so a crash loses the records still in memory.

### Pre-route filters

`batch_processing.pre_route_filters` run on a record's bytes before the full parse, and only when `batch_processing.routing_field` is set. The first match wins:

```yaml
batch_processing:
  routing_field: _source
  pre_route_filters:
    - type: drop_field_missing
      field: _source
    - type: dlq_field_value
      field: event_kind
      value: test
```

`drop_field_missing` drops the record: it is not dead-lettered, and `records_filtered_total` counts it. `dlq_field_value` sends it to the DLQ.

### Field mapping

Off by default. With `field_mapping.enabled`, rules rename or copy a record's fields to column names after extraction, for the columns the table has. A column's `@renamed` or `@source` directive beats them.

| Setting | Effect |
| --- | --- |
| `field_mapping.builtin` | a preset: `ecs`, `ocsf`, `cim` (or `splunk`, `splunk_cim`), `beats` (or `beats_legacy`) or `none`, in any case. Any other name loads none |
| `field_mapping.files` | CSV, YAML or JSON rule files, a later file winning. One that can't be loaded is logged and the loader runs with no mapping |
| `field_mapping.default_action` | `rename` (default) or `copy` |
| `field_mapping.overrides.<column>.action` | the same choice for one column |

### ClickHouse insert path

| Setting | Values | Effect |
| --- | --- | --- |
| `clickhouse.protocol` | `http` (default), `native` | HTTP (8123), HTTPS (8443), or the native protocol (9000, 9440 with TLS) through `dfe_clickhouse::TcpClient` |
| `clickhouse.insert_format` | `row_binary` (default), `json_each_row` | binary, so the server parses only JSON columns' text, vs self-describing JSON |
| `clickhouse.hosts` | list | `native` fails over across every host, round-robin. `http` uses the first host alone. With TLS, `native` verifies each host against its name |
| `clickhouse.database` | string, `dfe` (default) | database the connection opens on, and the one the readiness probe reads `system.tables` and `system.columns` for |

`clickhouse.database` is the CONNECTION database and is separate from
`routing.default_db` (default `dfe` as well), which is the database a routed row lands in.
Both are cascade-overridable like any other setting -- `DFE_LOADER_CLICKHOUSE__DATABASE`
or `clickhouse.database` in yaml.

The protocol and format compose. The default `http + row_binary` is the fast
path, and `json_each_row` is the diagnostic fallback:

| `insert_format` | `protocol = http` | `protocol = native` |
| --- | --- | --- |
| `row_binary` (default) | `insert_formatted_with` FORMAT RowBinaryWithNamesAndTypes | `FORMAT Native` blocks over the native protocol |
| `json_each_row` | `insert_formatted_with` FORMAT JSONEachRow | refused when the pipeline starts, not by `config-check` |

See [clickhouse/insert-formats.md](clickhouse/insert-formats.md).

### Transport security (TLS, private CAs)

HTTPS and native TLS take their settings from scalo's client `tls` section under `clickhouse.tls`: the profile, the trust store and CA files, and a client certificate for mutual TLS. Both verify the server's certificate and host name, and there is no way to turn verification off.

| Setting | Values | Effect |
| --- | --- | --- |
| `clickhouse.tls.enabled` | bool | TLS for the connection: HTTPS, or native TLS. When `clickhouse.tls` is absent, a host on 8443/9440 or under `clickhouse.cloud` turns it on |
| `clickhouse.tls.profile` | `cnsa2` (default), `cnsa2-strict` | The scalo TLS profile: versions, suites, key-exchange groups and signatures |
| `clickhouse.tls.exception` | `name`, `reason`, `versions`, `ciphers`, `groups`, `signatures` | Widens `cnsa2` for a server that can't meet it. Hosts all under `clickhouse.cloud` get `clickhouse-cloud` when none is set |
| `clickhouse.tls.trust`, `ca_paths` | `native` (default), `platform`, `bundle` | Where the server's CA comes from. A private CA is `trust: bundle` with `ca_paths` |
| `clickhouse.tls.client_cert_path`, `client_key_path`, `pin_sha256`, `key_share` | -- | As scalo's client `tls` section |
| `clickhouse.tls.server_name`, `skip_verify` | -- | refused at startup: the host in `clickhouse.hosts` is the name checked |
| `clickhouse.allow_insecure_transport` | bool, default `false` | Lets a host off loopback run without TLS in production. Without it, production refuses that config at startup |

See [clickhouse/tls.md](clickhouse/tls.md).

### ClickHouse timeouts

| Setting | Default | Bounds |
| --- | --- | --- |
| `clickhouse.connect_timeout_ms` | `5000` | opening a TCP connection |
| `clickhouse.request_timeout_ms` | `60000` | the first try of every query (schema reads, health), and an insert waiting to hand over its next chunk. A query that times out doubles the bound for the next one, up to 300 s, so a slow but working ClickHouse still answers. A quick answer narrows it again |
| `clickhouse.insert_timeout_ms` | `60000` | an insert waiting for the server's answer once its rows are sent |

A timed-out insert is held and sent again on a later flush, and its Kafka offset stays uncommitted until it lands. Two rounds of timed-out concurrent inserts still fit the 300 s `max.poll.interval.ms` scalo's Kafka transport sets by default, which a blocked flush cycle counts against. Through a full outage the query bound widens, so an insert that first has to read its table's schema can hold one flush cycle past that limit, and the consumer then rejoins with the batch's offsets still uncommitted.

Idle HTTP connections close on the client side after 2 s.

### Capture (what gets stored)

| Setting | Values | Effect |
| --- | --- | --- |
| `metadata.capture_mode` | `full` (default), `json_only`, `raw_only`, `extracted_only` | `_json` + `_raw` population -- see [pipeline/capture-modes.md](pipeline/capture-modes.md) |
| `metadata.table_capture_modes` | map | per-table override of `capture_mode` |
| DDL `@capture_mode: <mode>` | comment tag | highest-priority override, per table |
| `metadata.capture_raw` | `true` (default), `false` | whether `metadata.raw_source_fields` may fill `_raw` |
| `metadata.capture_json` | -- | read by nothing: `capture_mode` decides `_json`, unless a directive on the column fills it ([pipeline/capture-modes.md](pipeline/capture-modes.md)) |

Precedence, highest wins: **DDL tag > per-table > global**.

### Routing

| Setting | Effect |
| --- | --- |
| `routing.table_fields` | fields with a value that sets the table (dot-notation for nested). A null or empty value counts as absent |
| `routing.default_db` / `default_table` | where a record lands when neither a field nor its topic names a table, or the table it names does not exist |
| `routing.org_id_field` / `default_org_id` | where the `_org_id` tenant is read from, and the tenant a record with none lands in (`default`) |
| `routing.org_routes` | per-org database routing, keyed on the tenant |
| `routing.external_topics` | topics an external pipeline writes directly. A record there keeps its `_org_id` and `_source` when they are the source's configured values or on the topic's allow-list, and has them replaced otherwise ([routing](pipeline/routing.md#external-pipeline-topics)) |
| `routing.external_topics[].autoparse` | detect each record's format on that topic and load a record a format takes as its fields. Off by default ([autoparse](pipeline/routing.md#autoparse)) |

### Loading dead letters

| Setting | Default | Effect |
| --- | --- | --- |
| `dlq_load.topics` | `dfe_receiver_dlq`, `dfe_loader_dlq`, `dfe_archiver_dlq`, `dfe_fetcher_dlq`, `dfe_transform_dlq` | Kafka DLQ topics the loader subscribes to as well as its data topics. An empty list loads none |
| `dlq_load.table` | `dlq` | the table every record from those topics lands in, whatever it names |

A dead letter holds the `_source` of the record it wraps, so routing it by its fields would send it back to the table that rejected it. Each `dlq_load` topic routes to `dlq_load.table` instead, in the database `routing` picks for its tenant. The dlq table's `_json` column reads the entry's `_json` key (`@source: _json`), so the original record lands there rather than the whole entry.

A dead letter never falls back to the default table. When `dlq_load.table` doesn't exist, in the default database or a tenant's, dead letters wait in the pending-schema buffer with their offsets uncommitted. A batch of them with a failed insert is held for the table. Each retires at `schema.pending_max_age_secs`, a held batch counted from when it was first held.

Those in the buffer never stop intake for other tables: once a read of the table finishes, the excess past `schema.pending_max_per_table` is dropped and counted as below. A held batch counts towards the memory limit like any other.

`dlq_load.table` holds dead letters alone. A record from any other topic with routing that names it, through `table_fields`, `source_to_table` or its topic, lands in the default table, as one naming an unknown table does. So `routing.default_table` cannot be `dlq_load.table` when `dlq_load.topics` lists a topic. Startup rejects it, and so does a reload, checked against the `dlq_load` the process started with.

A record from a `dlq_load` topic that fails again, or retires that way, is dropped, never dead-lettered. It is counted in `pipeline_dead_letters_dropped_total{reason="dlq_load"}` and `dfe_loader_rows_lost_total`. Its offset commits, and the entry stays on the DLQ topic until retention.

Under auto-discovery each topic is included by name. An exclude that matches one, such as scalo's `_dlq$` or the loader's `routing.dlq.topic`, is narrowed to let exactly those names through, so no other `*_dlq` topic is subscribed. An explicit `kafka.topics` list has each `dlq_load` topic it lacks added.

The gRPC transport reads no Kafka topic, so a gRPC loader loads no dead letters and keeps its file DLQ.

### Enrichment, resilience

| Setting | Effect |
| --- | --- |
| `geoip`, `enrichment.reputation` / `risk_scoring` | inject enriched columns on the promoted row -- see [pipeline/enrichment.md](pipeline/enrichment.md) |
| `buffer.flush_rows` / `flush_bytes` / `flush_age_secs` | per-table flush triggers: 20000 rows, the rows' input bytes reaching 64 MiB, or 5 s since the last flush, whichever comes first |

Insert retry, batch salvage and insert concurrency are not settings. Every build binary-splits a batch with a data error down to the bad rows and runs at most 8 inserts at once. Inside one flush a RowBinary insert retries up to 5 times with jittered backoff, and just to re-read a stale, missing or unreadable schema, and a JSONEachRow insert retries a transient failure the same way. A timeout, a dropped connection or a retryable server code returns the batch at once, and the held batch is retried as described in [operations.md](operations.md).

`schema.refresh_on_error` (default `true`) decides whether a RowBinary insert that fails on schema drift drops the table's cached schema. With `false` the stale schema is kept until it expires -- see [clickhouse/schema-cache.md](clickhouse/schema-cache.md#mismatch-recovery).

## Hot-reload

Config hot-reloads on change: `hot_reload.enabled` is on unless set false, and the loader watches the file `--config` or `DFE_LOADER_CONFIG` names. Some fields are safe to apply live. A change to most others is logged as a restart warning and the running value kept:

- Safe to reload: buffer thresholds, `metadata` (capture modes included), `timestamp_dq`, `field_sanitization`, and `routing` other than `routing.dlq`.
- Restart-required, with a warning: `transport`, `kafka`, `grpc`, `clickhouse` (protocol, hosts, `insert_format`, TLS and the timeouts are built into the client), `payload`, `metrics`, `logging`, `scaling`, `hot_reload`, `schema`, `geoip`, `computed_columns`, `column_directives`, `routing.dlq`, `dlq_load`, `field_mapping`, `enrichment` and `memory`.
- Restart-required, with no warning: `batch_processing`. scalo's runtime builds the batch engine from it once, at startup (`ServiceRuntime` in scalo-rs `src/cli/runtime.rs`).

On Kubernetes the deployment contract lists `routing` and `metadata.table_capture_modes` in `hot_paths`, so the chart leaves both out of the pod's config checksum. An edit to either reaches the running pods through the refreshed ConfigMap, and an edit anywhere else still rolls them.

## Verifying config drives behaviour

Config-loading is necessary but not sufficient -- the ACTION must align with the
setting. dfe-loader's tests assert the observable outcome:

- `capture_mode=raw_only` -> the row actually written has `_raw` = the full
  payload and `_json` NULL (offline processor test).
- `insert_format` + `transport` -> the row actually lands over the configured
  format/transport (live integration test, docker or dev cluster).
- ENV over yaml -> the resolved setting actually changes the behaviour, not just
  the parsed value.

See `src/pipeline/processor.rs` (capture-mode action tests) and
`tests/integration/` (live insert tests).

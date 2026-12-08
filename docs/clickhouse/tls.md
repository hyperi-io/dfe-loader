<!--
  Project:      dfe-loader
  File:         docs/clickhouse/tls.md
  Purpose:      TLS transport security and private-CA trust for ClickHouse
  Language:     Markdown

  License:      BUSL-1.1
  Copyright:    (c) 2026 HYPERI PTY LIMITED
-->

# TLS and private CAs

With TLS on the loader speaks HTTPS (`clickhouse.protocol: http`, usually 8443) or native TLS (`native`, usually 9440). Both build one client config from scalo's client `tls` section under `clickhouse.tls`, so both protocols offer the same profile and accept the same servers. The section's keys and the profiles are scalo's: [TLS profiles](https://github.com/hyperi-io/scalo-rs/blob/main/docs/tls-profiles.md) and [client trust](https://github.com/hyperi-io/scalo-rs/blob/main/docs/api/tls.md).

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
    accTitle: L4 Detail -- TLS trust
    accDescr: clickhouse.tls.enabled turns TLS on. The system trust store or the ca_paths files supply the CA certificates. The loader verifies the server's certificate chain and host name against them, on the clickhouse.tls profile, before it opens HTTPS or native TLS to ClickHouse.

    subgraph tls["TLS to ClickHouse"]
        direction TB
        subgraph R1["1 Verify"]
            direction LR
            enabled("<b>clickhouse.tls.enabled</b>")
            store("<b>Trust store<br/>or ca_paths</b>")
            verify("<b>Verify chain<br/>and host name</b>")
            enabled -->|on| verify
            store -->|CA certs| verify
        end
        subgraph R2["2 Connect"]
            direction LR
            conn("<b>HTTPS or<br/>native TLS</b>")
            clickhouse[("<b>ClickHouse</b>")]
            conn --> clickhouse
        end
        R1 -->|verified| R2
    end
  class enabled,verify,conn part
  class store,clickhouse store
  class enabled,verify,conn part
  class store,clickhouse store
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
  style tls fill:none,stroke:#0072B2,stroke-width:1.5px,stroke-dasharray:6 4
  style R1 fill:none,stroke:#0072B2,stroke-width:1.5px,stroke-dasharray:6 4
  style R2 fill:none,stroke:#0072B2,stroke-width:1.5px,stroke-dasharray:6 4
```

*Figure 1. L4 Detail -- TLS trust. The store is the system trust store, or the `ca_paths` files with `trust: bundle`.* Up: [ClickHouse insert layer](README.md).

| Setting | Effect |
|---------|--------|
| `clickhouse.tls.enabled` | TLS for the connection: HTTPS, or native TLS |
| `clickhouse.tls` absent | TLS turns on for a host on 8443 or 9440, or under `clickhouse.cloud` |
| `clickhouse.tls.profile` | `cnsa2` (default) or `cnsa2-strict` |
| `clickhouse.tls.exception` | What the connection adds to `cnsa2` for a server that can't meet it, with a `name` and a `reason` |
| `clickhouse.tls.trust`, `ca_paths` | `native` (default) trusts the system store, `bundle` the CA files alone |
| `clickhouse.tls.client_cert_path`, `client_key_path` | A client certificate, for a server that asks for one |
| `clickhouse.allow_insecure_transport` | Lets a host off loopback run without TLS in production |

A host off loopback without TLS is refused at startup in production (`APP_ENV=production`) unless `clickhouse.allow_insecure_transport` is set. In development it runs as configured.

`cnsa2` agrees with a ClickHouse that offers ML-KEM-1024, SecP384r1MLKEM1024 or P-384, and accepts only ECDSA P-384 and ML-DSA-87 signatures. So `cnsa2` fails against a ClickHouse on an RSA or P-256 certificate, as public CAs issue, unless `clickhouse.tls.exception` widens it. The exception's keys are scalo's: [exceptions](https://github.com/hyperi-io/scalo-rs/blob/main/docs/tls-profiles.md#exceptions).

ClickHouse Cloud serves a public CA chain on RSA and offers only X25519 and P-256 key exchange. So when every host in `clickhouse.hosts` is under `clickhouse.cloud` and `clickhouse.tls` names no exception, the loader adds `clickhouse-cloud`, which takes `signatures: public_pki` and `groups: x25519`. A host outside `clickhouse.cloud` never gets it, and an exception in `clickhouse.tls` replaces it. scalo logs the exception in use when the client is built at startup.

The SNI name and the name checked against the certificate are the host in `clickhouse.hosts`, so connect by a name (or IP) the certificate lists.

## Private / internal CAs

A private CA is `trust: bundle` with `ca_paths`, which trusts the files alone. With `trust: native` the CA files are trusted beside the system store, which honours `SSL_CERT_FILE` and `SSL_CERT_DIR`.

Every file is read at startup, so a missing CA file or a key that does not match its certificate fails the client before it connects. `skip_verify` and `server_name` are refused by `config-check` and at startup: verification is always on, and the host in `clickhouse.hosts` is the name checked.

A private-CA cluster on the `cnsa2` profile:

```yaml
clickhouse:
  protocol: http
  tls:
    enabled: true
    profile: cnsa2
    trust: bundle
    ca_paths: [/etc/dfe/clickhouse-ca.pem]
  hosts:
    - clickhouse.example.internal:8443
```

The CA bundle is non-secret and is distributed with the deployment. Keep the cluster password in a Secret, never in committed config: the chart fills `DFE_LOADER__CLICKHOUSE__PASSWORD` from the `clickhouse-password` key the deployment contract declares (`Config::secrets` in `src/config/loader.rs`). See [../configuration.md](../configuration.md) for the cascade.

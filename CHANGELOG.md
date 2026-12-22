# Changelog

Rendered by CI and committed back at the end of a release -- do not edit by
hand. Release notes also appear on the GitHub Releases page, one per tag.

## [1.18.78](https://github.com/hyperi-io/dfe-loader/compare/v1.18.77...v1.18.78) (2026-12-22)

### What's Changed
* fix(build): add pclmulqdq to the local x86_64 CPU floor by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/409
* fix: serve the gRPC Push listener over TLS by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/407
* fix(ci): grant id-token write for release signing by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/408
* fix(deps): move to scalo 2.14.68 by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/410
* fix(kafka): commit with the tokens recv handed out by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/412
* fix(test): drop assignment check from test_kafka_transport_commit_offset by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/413
* fix(test): raise topic lifecycle cut-off to 480 s by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/414
* fix(security): move serde_json to 1.0.157 by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/415
* fix(tls): take ClickHouse client TLS from scalo by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/416
* fix(grpc): add allow_insecure_transport opt-in by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/417
* fix(tls): move to scalo 2.14.73 and cnsa2 by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/418
* fix(tls): add a releases exception to the version check by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/419
* fix(deps): move to scalo 2.14.74 and grippo 0.4.0 by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/420
* fix(deps): move serde to 1.0.230 by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/421
* fix(payload): read header keys with grippo by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/422
* fix(buffer): drop the unused object pool by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/424
* fix(parse): use std's subslice_range for batch element ends by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/426
* perf(payload): keep the transport's payload buffer by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/427
* fix(security): cap record-supplied table names and pushed topics by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/428
* fix(datetime): clamp epoch nanos, add fuzz targets by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/429
* fix(routing): share the table name check with the fuzz bodies by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/430
* test(bench): add the instr bench target by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/423
* fix: autoparse and move to scalo 2.14.81 and grippo 0.5.0 by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/431
* fix(deps): move to grippo 0.5.1 by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/432
* fix(deps): move to grippo 0.5.4 by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/433
* fix(column-meta): merge config and DDL directives per field by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/435
* fix: resolve the kafka SASL secret spec by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/436
* fix: remove dead code from the loader by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/437
* fix: use grippo and scalo for names, arrays and paths by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/438
* fix: read private and blocked IPs through std and IpSet by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/439
* fix(docs): redraw 14 diagrams to the house style by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/440
* fix(bench): move to bench-harness 8dcd5f6 by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/441
* fix: move to scalo 2.14.83 and grippo 0.5.7 by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/442
* fix(docs): stop linking public docs to a private fn by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/443
* docs: say RowBinary cuts ClickHouse ingest CPU by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/444
* fix(docs): name the GeoIP settings fields by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/445
* fix(docs): link CEL to cel.dev on the pages that name it by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/446
* fix(deps): update redpandadata/redpanda Docker tag to v26.2.8 by @renovate[bot] in https://github.com/hyperi-io/dfe-loader/pull/447
* fix(deps): update Rust crate dfe-clickhouse to >=0.1.12, <0.2 by @renovate[bot] in https://github.com/hyperi-io/dfe-loader/pull/448
* fix(deps): move to scalo 2.14.84 and grippo 0.5.10 by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/449
* fix(clickhouse): keep logged error text to 1 KB by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/450

## [1.18.77](https://github.com/hyperi-io/dfe-loader/compare/v1.18.76...v1.18.77) (2026-12-01)

### What's Changed
* fix(docs): set the house diagram frontmatter and name caption elements by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/393
* fix: rebuild on scalo 2.14.48 by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/394
* fix: rebuild on scalo 2.14.52 by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/397

## [1.18.76](https://github.com/hyperi-io/dfe-loader/compare/v1.18.75...v1.18.76) (2026-11-27)

### What's Changed
* fix(deps): replace chrono with jiff and std by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/371
* fix(pgo): wait for loader shutdown using the deployment contract by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/374
* fix(pgo): drop the script's profraw check by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/375
* fix(deps): update redpandadata/redpanda Docker tag to v26.2.7 by @renovate[bot] in https://github.com/hyperi-io/dfe-loader/pull/372
* fix(deps): update rust-dependencies by @renovate[bot] in https://github.com/hyperi-io/dfe-loader/pull/373
* fix: rebuild on scalo 2.14.34 by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/377
* fix(ci): pass the CI tools app key to hyperi-ci by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/378
* fix: rebuild on scalo 2.14.36 by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/379
* fix: rebuild on scalo 2.14.37 by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/380
* fix: rebuild on scalo 2.14.38 by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/381
* fix(schema): re-read tables on version change by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/382
* fix: rebuild on scalo 2.14.39 by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/383
* docs: link CEL to its language definition by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/384
* fix(schema): seed deployed tables' columns from routing config by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/386
* fix(config): reload capture modes without rolling the pods by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/387
* fix(transform): accept rows with invalid date-times by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/388
* fix(tls): move TLS keys to scalo's TLS section by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/389
* test(column_meta): pin directives to dfe-schemas by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/390
* fix(routing): route only to deployed tables by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/391
* fix(repo): remove an unreferenced third-party paper by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/392
* fix(transform): read the event time from the _timestamp directive by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/365

## [1.18.75](https://github.com/hyperi-io/dfe-loader/compare/v1.18.74...v1.18.75) (2026-11-23)

### What's Changed
* fix(config): make timestamp_dq.invalid_action an enum by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/364
* fix(pipeline): hold first batch for table schema by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/363
* fix(ci): default main releases to candidates by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/366
* fix(clickhouse): log why connections fail by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/367
* fix: rebuild on scalo 2.14.33 by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/368
* fix: read config through scalo and drop refused DLQ entries by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/369
* fix(deps): url 2.5.9 for RUSTSEC-2026-0592 by @catinspace-au in https://github.com/hyperi-io/dfe-loader/pull/370

## [1.18.74](https://github.com/hyperi-io/dfe-loader/compare/v1.18.73...v1.18.74) (2026-11-19)

### Bug Fixes

* **config:** mark memory restart-required and fix stale comments ([#351](https://github.com/hyperi-io/dfe-loader/issues/351)) ([9387e65](https://github.com/hyperi-io/dfe-loader/commit/9387e654eece5a2525cf1fb9fe75721e796c9c49))
* **deps:** update redpandadata/console Docker tag to v3.14.0 ([7d47c07](https://github.com/hyperi-io/dfe-loader/commit/7d47c07efb8028cd75fbb1d407ca982ed065dda1))
* **deps:** update Rust crate uuid to >=1.29.2, <2 ([a6615f1](https://github.com/hyperi-io/dfe-loader/commit/a6615f1eb6edfedab363e6cf6c114e667be2bd8e))
* **loader:** rebuild on scalo 2.14.32 ([7187fe7](https://github.com/hyperi-io/dfe-loader/commit/7187fe7864e9e713f21878ae05cc0f7c9792b7b5)), closes [#328](https://github.com/hyperi-io/dfe-loader/issues/328)
* **security:** bump libz-sys to 1.1.33 ([bc43ca5](https://github.com/hyperi-io/dfe-loader/commit/bc43ca5fc306fbadc44b32e631adae5577418e2d))

## [1.18.73](https://github.com/hyperi-io/dfe-loader/compare/v1.18.72...v1.18.73) (2026-11-15)

### Bug Fixes

* **pipeline:** skip absent source tables during pre-warm ([#349](https://github.com/hyperi-io/dfe-loader/issues/349)) ([e3f487d](https://github.com/hyperi-io/dfe-loader/commit/e3f487db2a9b49cd1bc93ef92aa37569512d271b))

## [1.18.72](https://github.com/hyperi-io/dfe-loader/compare/v1.18.71...v1.18.72) (2026-11-15)

### Bug Fixes

* **capture:** drop the disable lists and no_capture tags ([#347](https://github.com/hyperi-io/dfe-loader/issues/347)) ([412f65d](https://github.com/hyperi-io/dfe-loader/commit/412f65d82d393b0fde0e0c92deca90d7ce3ff818))
* **scalo:** rebuild on 2.14.30 ([#348](https://github.com/hyperi-io/dfe-loader/issues/348)) ([37c22a2](https://github.com/hyperi-io/dfe-loader/commit/37c22a2db2cfa958179807b437a7f2c5aa3e119b))

## [1.18.71](https://github.com/hyperi-io/dfe-loader/compare/v1.18.70...v1.18.71) (2026-11-12)

### Bug Fixes

* **transform:** count computed-column failures ([1b98ed7](https://github.com/hyperi-io/dfe-loader/commit/1b98ed75aeac5bb0ac7d364c02193ab86b35460b))

## [1.18.70](https://github.com/hyperi-io/dfe-loader/compare/v1.18.69...v1.18.70) (2026-11-11)

### Bug Fixes

* **loader:** dfe-clickhouse 0.1.11, risk scoring and discovery from config ([b6044a0](https://github.com/hyperi-io/dfe-loader/commit/b6044a03550ea6f0cdb3cd34706dca52c6a75b64))

## [1.18.69](https://github.com/hyperi-io/dfe-loader/compare/v1.18.68...v1.18.69) (2026-11-11)

### Bug Fixes

* **loader:** rebuild on scalo 2.14.29 ([7c8fada](https://github.com/hyperi-io/dfe-loader/commit/7c8fada1c5c6aefadadec707dfcfcf1f810ba649))

## [1.18.68](https://github.com/hyperi-io/dfe-loader/compare/v1.18.67...v1.18.68) (2026-11-10)

### Bug Fixes

* **ci:** drop Namespace runners, add test-tier ([35d6984](https://github.com/hyperi-io/dfe-loader/commit/35d69843a80a86d65f67a5bcf011c7724d32693f))
* **dlq:** load dead letters into the dlq table ([#322](https://github.com/hyperi-io/dfe-loader/issues/322)) ([cd4337b](https://github.com/hyperi-io/dfe-loader/commit/cd4337bf174163e36223db8d8c4279b3bebf1f04))
* **dlq:** name the refused value and its table ([#320](https://github.com/hyperi-io/dfe-loader/issues/320)) ([026806a](https://github.com/hyperi-io/dfe-loader/commit/026806ac8b08378645fe4a79513afd07937170d0))
* **docs:** call the search component dfe-hyperdx ([b2b1c30](https://github.com/hyperi-io/dfe-loader/commit/b2b1c30d7d1982b044655360355299008e7c6dd0))
* **loader:** rebuild on scalo 2.14.28 ([#323](https://github.com/hyperi-io/dfe-loader/issues/323)) ([0103018](https://github.com/hyperi-io/dfe-loader/commit/0103018e5e6b8303b574c0260f609d82649d8cc7))
* **tests:** read DLQ entries through scalo ([#324](https://github.com/hyperi-io/dfe-loader/issues/324)) ([4ae0136](https://github.com/hyperi-io/dfe-loader/commit/4ae01365f7f61a23b378c212ce416c2874d9fa08))

## [1.18.67](https://github.com/hyperi-io/dfe-loader/compare/v1.18.66...v1.18.67) (2026-11-09)

### Bug Fixes

* **deps:** update rust-dependencies ([#315](https://github.com/hyperi-io/dfe-loader/issues/315)) ([51deaab](https://github.com/hyperi-io/dfe-loader/commit/51deaabdf749642b5327d3714a9c92f1a5752d1e))
* **scalo:** rebuild on scalo 2.14.27 ([3b90b48](https://github.com/hyperi-io/dfe-loader/commit/3b90b4875880cbf5bed301ba864778dbc8f86593))

## [1.18.66](https://github.com/hyperi-io/dfe-loader/compare/v1.18.65...v1.18.66) (2026-11-03)

### Bug Fixes

* rebuild on scalo 2.14.26 ([d55270a](https://github.com/hyperi-io/dfe-loader/commit/d55270a68860cd45682bfb7ddc14e1a5fe3c30c0))

## [1.18.65](https://github.com/hyperi-io/dfe-loader/compare/v1.18.64...v1.18.65) (2026-11-03)

### Bug Fixes

* **loader:** restrict external topic routing to allowed tenants ([#311](https://github.com/hyperi-io/dfe-loader/issues/311)) ([47c5e39](https://github.com/hyperi-io/dfe-loader/commit/47c5e39bfd6b98eb9e747c22b9adfed81c75b23d))

## [1.18.64](https://github.com/hyperi-io/dfe-loader/compare/v1.18.63...v1.18.64) (2026-11-02)

### Bug Fixes

* **raw:** keep logoriginal out of _raw by default ([878199f](https://github.com/hyperi-io/dfe-loader/commit/878199fd488b76627b1f48ac5d94f07fdada9ddb)), closes [#303](https://github.com/hyperi-io/dfe-loader/issues/303)
* **tests:** keep test ports clear of ClickHouse native ports ([cec9f68](https://github.com/hyperi-io/dfe-loader/commit/cec9f6838bdc209447c7644b4dbf9f2142aa9024))

## [1.18.63](https://github.com/hyperi-io/dfe-loader/compare/v1.18.62...v1.18.63) (2026-11-02)

### Bug Fixes

* **deps:** update pulldown-cmark to 0.13.6 ([80e4437](https://github.com/hyperi-io/dfe-loader/commit/80e44379e7969ec3d6b52b264ee45c6f4d821ade))
* **image:** restore curl for wait-for-engine ([661a33e](https://github.com/hyperi-io/dfe-loader/commit/661a33e06936f80cd3cb461372cccf0faac453c3))

## [1.18.62](https://github.com/hyperi-io/dfe-loader/compare/v1.18.61...v1.18.62) (2026-11-02)

### Bug Fixes

* **clickhouse:** outage gauge and restart tests ([#305](https://github.com/hyperi-io/dfe-loader/issues/305)) ([5ac7587](https://github.com/hyperi-io/dfe-loader/commit/5ac7587cd5e03dc333f11d5cb795c18c90578eac))
* **tests:** drop the snapshot comparison that raced its writer ([#306](https://github.com/hyperi-io/dfe-loader/issues/306)) ([75afc1b](https://github.com/hyperi-io/dfe-loader/commit/75afc1bce1ddaea56bf100d2c9e6eeed7cc82049))

## [1.18.61](https://github.com/hyperi-io/dfe-loader/compare/v1.18.60...v1.18.61) (2026-11-01)

### Bug Fixes

* close three config startup holes ([#298](https://github.com/hyperi-io/dfe-loader/issues/298)) ([fe39ed9](https://github.com/hyperi-io/dfe-loader/commit/fe39ed9d4e409b70d6397ca7b3d22c7b33544551))
* **insert:** replace copy with dfe-clickhouse's dynamic insert ([#303](https://github.com/hyperi-io/dfe-loader/issues/303)) ([9abe18d](https://github.com/hyperi-io/dfe-loader/commit/9abe18d23a59afaccf4e9dbed11e1cf739bfe50d))
* manual remediation of LLM auto fixes -- loader on dfe-clickhouse, not the clickhouse-rs fork ([#302](https://github.com/hyperi-io/dfe-loader/issues/302)) ([b54cae3](https://github.com/hyperi-io/dfe-loader/commit/b54cae3c875cad83d4493d152ed92ca94b2ae724))
* take libz-sys 1.1.31 for RUSTSEC-2026-0418 ([#297](https://github.com/hyperi-io/dfe-loader/issues/297)) ([98271b8](https://github.com/hyperi-io/dfe-loader/commit/98271b88740794ffe4f3793d7939067fbf1582c7))

## [1.18.60](https://github.com/hyperi-io/dfe-loader/compare/v1.18.59...v1.18.60) (2026-10-29)

### Bug Fixes

* 2.2.2 round on scalo 2.14.22 ([#296](https://github.com/hyperi-io/dfe-loader/issues/296)) ([c42e7f2](https://github.com/hyperi-io/dfe-loader/commit/c42e7f23cb5a685d5aab930cde468e45d50282c6))
* bring the clippy config to the baseline ([#295](https://github.com/hyperi-io/dfe-loader/issues/295)) ([ff326a6](https://github.com/hyperi-io/dfe-loader/commit/ff326a6835f93a528808a1c3f61ac7833aff93c1))
* use scalo's Kafka test fixtures instead of a copy ([#286](https://github.com/hyperi-io/dfe-loader/issues/286)) ([f6bfcca](https://github.com/hyperi-io/dfe-loader/commit/f6bfccac4fab7d40e765dd1cf2f080cd63b9690e))

## [1.18.59](https://github.com/hyperi-io/dfe-loader/compare/v1.18.58...v1.18.59) (2026-10-28)

### Bug Fixes

* accept the block-buffer advisory, unreachable here ([#283](https://github.com/hyperi-io/dfe-loader/issues/283)) ([fbe65ca](https://github.com/hyperi-io/dfe-loader/commit/fbe65ca180c5ef374c244a13485f2563e265e5c3))
* declare the repo classification as product ([#281](https://github.com/hyperi-io/dfe-loader/issues/281)) ([1b6dbf4](https://github.com/hyperi-io/dfe-loader/commit/1b6dbf40e2e285db46f6b0aaa7347edf48452c83))
* **deps:** update redpandadata/redpanda Docker tag to v26.2.6 ([#273](https://github.com/hyperi-io/dfe-loader/issues/273)) ([d13202b](https://github.com/hyperi-io/dfe-loader/commit/d13202be20e38ce2583987ffb0e9a29f1c14d622))
* **deps:** update rust-dependencies ([#274](https://github.com/hyperi-io/dfe-loader/issues/274)) ([d145691](https://github.com/hyperi-io/dfe-loader/commit/d145691e1090687da2ae25ca5db0aa516a529b2e))
* **deps:** update rust-dependencies ([#276](https://github.com/hyperi-io/dfe-loader/issues/276)) ([ee394c6](https://github.com/hyperi-io/dfe-loader/commit/ee394c6ff6b04fd104ea456d966712e2bcb5db7a))
* drop the target-cpu=native build fallback ([#289](https://github.com/hyperi-io/dfe-loader/issues/289)) ([1e4abad](https://github.com/hyperi-io/dfe-loader/commit/1e4abad955dac190b5c526b8ed939cb2fff64157))
* let the group observer wait out a loading coordinator ([#293](https://github.com/hyperi-io/dfe-loader/issues/293)) ([531d942](https://github.com/hyperi-io/dfe-loader/commit/531d942684161a028a21b68d1fcab064d2abf47c))
* make test container names unique per run ([#291](https://github.com/hyperi-io/dfe-loader/issues/291)) ([1d2fe89](https://github.com/hyperi-io/dfe-loader/commit/1d2fe8958672a3b7daf6811056b0930d3c3e1a2f))
* move a batch held for a removed source past its dropped table ([#282](https://github.com/hyperi-io/dfe-loader/issues/282)) ([1128024](https://github.com/hyperi-io/dfe-loader/commit/11280247e35b77ed3c7688e54a19b8b80ca59490)), closes [#280](https://github.com/hyperi-io/dfe-loader/issues/280)
* rebuild on scalo 2.14.21 ([1842318](https://github.com/hyperi-io/dfe-loader/commit/1842318f4fad27ccff20704f7845ad9400450906))
* recheck a routed table's absent mark within seconds, not 60 s ([#278](https://github.com/hyperi-io/dfe-loader/issues/278)) ([5651827](https://github.com/hyperi-io/dfe-loader/commit/5651827a1e4882c2066df9fa30481a4639c30af3)), closes [#275](https://github.com/hyperi-io/dfe-loader/issues/275)
* resolve literal dotted keys nested in objects ([#284](https://github.com/hyperi-io/dfe-loader/issues/284)) ([fcaddf2](https://github.com/hyperi-io/dfe-loader/commit/fcaddf2708f39b8d75a5a0f69e352e48b6b6fc82))
* serialise the config tests that read process env ([#292](https://github.com/hyperi-io/dfe-loader/issues/292)) ([bd0606b](https://github.com/hyperi-io/dfe-loader/commit/bd0606bde822d3325f4ec0963a0c2f974a29c663))
* start the dfe-docker profiles that exist for the Docker test mode ([#290](https://github.com/hyperi-io/dfe-loader/issues/290)) ([5f5b948](https://github.com/hyperi-io/dfe-loader/commit/5f5b9487f46416b8f9af8653c886a46fc8f123dc))
* start the loader against a real TLS Kafka broker ([#285](https://github.com/hyperi-io/dfe-loader/issues/285)) ([42db94a](https://github.com/hyperi-io/dfe-loader/commit/42db94ab3d4397ababae387c036e711fd16c81ea))
* stop the ClickHouse tests probing localhost:8123 ([#287](https://github.com/hyperi-io/dfe-loader/issues/287)) ([ae48bdb](https://github.com/hyperi-io/dfe-loader/commit/ae48bdbbe12eebab1c883917fd1af3a1cf07c839))

## [1.18.58](https://github.com/hyperi-io/dfe-loader/compare/v1.18.57...v1.18.58) (2026-10-24)

### Bug Fixes

* take scalo 2.14.20 and ctutils 0.4.5 ([#270](https://github.com/hyperi-io/dfe-loader/issues/270)) ([479dbea](https://github.com/hyperi-io/dfe-loader/commit/479dbea6ade66464f2440b2889c2cba924026416))

## [1.18.57](https://github.com/hyperi-io/dfe-loader/compare/v1.18.56...v1.18.57) (2026-10-21)

### Bug Fixes

* read the tenant from _org_id alone ([#268](https://github.com/hyperi-io/dfe-loader/issues/268)) ([0656104](https://github.com/hyperi-io/dfe-loader/commit/0656104ac455b35dff743e2053961c994a02b901))

## [1.18.56](https://github.com/hyperi-io/dfe-loader/compare/v1.18.55...v1.18.56) (2026-10-21)

### Bug Fixes

* rebuild on scalo 2.14.18 ([#265](https://github.com/hyperi-io/dfe-loader/issues/265)) ([7e30646](https://github.com/hyperi-io/dfe-loader/commit/7e306463455d14e0171f61f798caa417a53e9f0d))

## [1.18.55](https://github.com/hyperi-io/dfe-loader/compare/v1.18.54...v1.18.55) (2026-10-19)

### Bug Fixes

* read the tenant from _org_id by default ([#266](https://github.com/hyperi-io/dfe-loader/issues/266)) ([19a5d5a](https://github.com/hyperi-io/dfe-loader/commit/19a5d5a72206ee4a5e1215c5861ecd64cd6e0ab5))

## [1.18.54](https://github.com/hyperi-io/dfe-loader/compare/v1.18.53...v1.18.54) (2026-10-17)

### Bug Fixes

* gate readiness on ClickHouse login ([3a0d005](https://github.com/hyperi-io/dfe-loader/commit/3a0d0056370002e8663fbd395273564536a6fdfe))

## [1.18.53](https://github.com/hyperi-io/dfe-loader/compare/v1.18.52...v1.18.53) (2026-10-17)

### Bug Fixes

* delete the unused Coercer ([#262](https://github.com/hyperi-io/dfe-loader/issues/262)) ([ab4ed58](https://github.com/hyperi-io/dfe-loader/commit/ab4ed580dd1543e9ddcb5657426e04390493f165))
* **deps:** update Rust crate tokio-util to >=0.7.20, <0.8 ([#260](https://github.com/hyperi-io/dfe-loader/issues/260)) ([5c41ddc](https://github.com/hyperi-io/dfe-loader/commit/5c41ddc18e37b3bf9270bccb5ced93fa62b9eacc))
* land zoned timestamps at their UTC instant ([#261](https://github.com/hyperi-io/dfe-loader/issues/261)) ([cda2718](https://github.com/hyperi-io/dfe-loader/commit/cda27184e45b468f21c7f573fc6bdb171de6a741)), closes [#259](https://github.com/hyperi-io/dfe-loader/issues/259) [#153](https://github.com/hyperi-io/dfe-loader/issues/153)
* rebuild on scalo 2.14.17 ([fabbf6d](https://github.com/hyperi-io/dfe-loader/commit/fabbf6d38453bf61c7badc3e6dfc353e2da464d8))

## [1.18.52](https://github.com/hyperi-io/dfe-loader/compare/v1.18.51...v1.18.52) (2026-10-15)

### Bug Fixes

* rebuild on scalo 2.14.15 and rustls 0.23.46 ([7d73ddb](https://github.com/hyperi-io/dfe-loader/commit/7d73ddb712f46e84f4ff54dc276ce00e04641a00))

## [1.18.51](https://github.com/hyperi-io/dfe-loader/compare/v1.18.50...v1.18.51) (2026-10-14)

### Bug Fixes

* rebuild on scalo 2.14.13 and parse YAML through it ([#257](https://github.com/hyperi-io/dfe-loader/issues/257)) ([b755278](https://github.com/hyperi-io/dfe-loader/commit/b755278003828a2d88f84f17fab60f2826b336ed))

## [1.18.50](https://github.com/hyperi-io/dfe-loader/compare/v1.18.49...v1.18.50) (2026-10-12)

### Bug Fixes

* bound ClickHouse requests, close idle sockets ([#249](https://github.com/hyperi-io/dfe-loader/issues/249)) ([4673b76](https://github.com/hyperi-io/dfe-loader/commit/4673b76ce9cdf3110ed60969a00e84fd242e89cb))
* widen the ClickHouse query bound until reads answer ([#250](https://github.com/hyperi-io/dfe-loader/issues/250)) ([b081924](https://github.com/hyperi-io/dfe-loader/commit/b081924d9ed308bea89e213bbe88c86d0039b410))

## [1.18.49](https://github.com/hyperi-io/dfe-loader/compare/v1.18.48...v1.18.49) (2026-10-12)

### Bug Fixes

* rebuild on scalo 2.14.9 ([3ac7891](https://github.com/hyperi-io/dfe-loader/commit/3ac78913e44b3e3d25688b71ddb4bb6787015c53))

## [1.18.48](https://github.com/hyperi-io/dfe-loader/compare/v1.18.47...v1.18.48) (2026-10-11)

### Bug Fixes

* move to scalo 2.14.6, drop --emit-helm ([42ffeef](https://github.com/hyperi-io/dfe-loader/commit/42ffeef22e444467888b9ef9d9a92fe418c1da33))
* pass the release app key to the release tail ([#244](https://github.com/hyperi-io/dfe-loader/issues/244)) ([d3b93e7](https://github.com/hyperi-io/dfe-loader/commit/d3b93e78415d268c64929fddd62c0fad578b97c7))

## [1.18.13](https://github.com/hyperi-io/dfe-loader/compare/v1.18.12...v1.18.13) (2026-08-03)

## [1.18.12](https://github.com/hyperi-io/dfe-loader/compare/v1.18.11...v1.18.12) (2026-07-30)

## [1.18.2](https://github.com/hyperi-io/dfe-loader/compare/v1.18.1...v1.18.2) (2026-05-03)


### Bug Fixes

* **deployment:** wire DfeApp::deployment_contract trait hook + bump rustlib to >=2.7.0 ([49a62ff](https://github.com/hyperi-io/dfe-loader/commit/49a62ff7f48dcf0113cb5b5ca2310a367b13d919))
* **tests:** make skip_if_no_clickhouse actually verify ClickHouse ([92e6e4f](https://github.com/hyperi-io/dfe-loader/commit/92e6e4f5744079dabab5471a2c82cf23faea0512))

## [1.18.1](https://github.com/hyperi-io/dfe-loader/compare/v1.18.0...v1.18.1) (2026-04-30)


### Bug Fixes

* **deps:** track rustlib 2.6.1 + cel-interpreter→cel rename ([b90726a](https://github.com/hyperi-io/dfe-loader/commit/b90726ad4ed60b064e8b1f805b2ca60613486a4d))

# [1.18.0](https://github.com/hyperi-io/dfe-loader/compare/v1.17.6...v1.18.0) (2026-04-29)


### Features

* switch [patch.crates-io] to hyperi/connection-actor ([ce8e568](https://github.com/hyperi-io/dfe-loader/commit/ce8e568d7124ec4da6e7fd84c06959cc6d5aa865)), closes [#46681](https://github.com/hyperi-io/dfe-loader/issues/46681)

## [1.17.6](https://github.com/hyperi-io/dfe-loader/compare/v1.17.5...v1.17.6) (2026-04-28)


### Bug Fixes

* **security:** harden ClickHouse SQL identifier + WHERE handling ([9b7e734](https://github.com/hyperi-io/dfe-loader/commit/9b7e73484d4e5730411bba0a7fcd48dc2ea93113))

## [1.17.5](https://github.com/hyperi-io/dfe-loader/compare/v1.17.4...v1.17.5) (2026-04-23)


### Bug Fixes

* **ci:** bump hyperi-ci pin to v1.12.1+ and switch publish-target to both ([2b17b71](https://github.com/hyperi-io/dfe-loader/commit/2b17b71baea7554de46b102dbcc151c47b8778f2))
* switch publish.target internal -> both for release-channel PGO+BOLT ([c149caf](https://github.com/hyperi-io/dfe-loader/commit/c149caf4ebfdb3456e851288d9d25a3d694abe04))

## [1.17.4](https://github.com/hyperi-io/dfe-loader/compare/v1.17.3...v1.17.4) (2026-04-23)


### Bug Fixes

* enable hyperi-ci Tier 2 (PGO+BOLT), drop mimalloc, clear rust 1.95 clippy ([867e34f](https://github.com/hyperi-io/dfe-loader/commit/867e34f421eaa084ee407b43f3283549f95ab6a4))
* expand test coverage to 67.9% with non-trivial tests ([37bd551](https://github.com/hyperi-io/dfe-loader/commit/37bd5512dd2a9d3b8cd2ebbdaa8cc77a62c6e288))
* push test coverage to 80.7% with integration + emulation tests ([e620c96](https://github.com/hyperi-io/dfe-loader/commit/e620c968527ac764408edb4e83a05b4b7a107136))

## [1.17.3](https://github.com/hyperi-io/dfe-loader/compare/v1.17.2...v1.17.3) (2026-04-16)


### Bug Fixes

* bump rustlib to v2.5.4, fix rustls-webpki CVEs, harden circuit breaker ([3363ca9](https://github.com/hyperi-io/dfe-loader/commit/3363ca9dd502733087b6bebc9277d8c6a206a5c1))
* update 41 deps to latest, fix flaky parallel_test under tarpaulin ([62a8d9e](https://github.com/hyperi-io/dfe-loader/commit/62a8d9ecc7cbcec48b81b47e9a264e51bdb94b2d)), closes [#30](https://github.com/hyperi-io/dfe-loader/issues/30)

## [1.17.2](https://github.com/hyperi-io/dfe-loader/compare/v1.17.1...v1.17.2) (2026-04-15)


### Bug Fixes

* wire schema cache background refresh ([#25](https://github.com/hyperi-io/dfe-loader/issues/25)) ([8e17689](https://github.com/hyperi-io/dfe-loader/commit/8e1768917f11d25612c76a13905c6133a6491cea))

## [1.17.1](https://github.com/hyperi-io/dfe-loader/compare/v1.17.0...v1.17.1) (2026-04-15)


### Bug Fixes

* enable Kafka auto-discover when topics list is empty ([#24](https://github.com/hyperi-io/dfe-loader/issues/24)) ([4c74cd8](https://github.com/hyperi-io/dfe-loader/commit/4c74cd82c426cabeed0878c40b0cdd75d31d63b3))

# [1.17.0](https://github.com/hyperi-io/dfe-loader/compare/v1.16.6...v1.17.0) (2026-04-11)


### Features

* capture mode integration tests, max_dynamic_paths metric, doc updates ([4119456](https://github.com/hyperi-io/dfe-loader/commit/411945699c3ee2d1eadea2b709f040abe995cfae))
* common header v2.1 — capture modes, JSON limits, text search ([e14baab](https://github.com/hyperi-io/dfe-loader/commit/e14baab94b0c6cb4a1b3ce705681ab32966befed))
* implement CaptureMode enum and per-table resolution ([b32cbd0](https://github.com/hyperi-io/dfe-loader/commit/b32cbd0928d37aa96e72d3faab45781933ce5a00))
* spec for Common Header v2.1 capture modes, JSON limits, text search ([7316080](https://github.com/hyperi-io/dfe-loader/commit/7316080f2ab3ccb4b44929bbf90427adcf9f872e))

## [1.16.6](https://github.com/hyperi-io/dfe-loader/compare/v1.16.5...v1.16.6) (2026-04-09)


### Bug Fixes

* zero-copy RowBinary _json, extractor move semantics, schema pre-warm ([eb0b035](https://github.com/hyperi-io/dfe-loader/commit/eb0b0356fbb5fe31ad61505ed660f3be8d52a0cc))

## [1.16.5](https://github.com/hyperi-io/dfe-loader/compare/v1.16.4...v1.16.5) (2026-04-02)


### Bug Fixes

* integrate BatchEngine pre-route filtering, SOC2 audit logging ([2c08111](https://github.com/hyperi-io/dfe-loader/commit/2c081115b6e80e997d9bc4fef408e05f345e2d4c))

## [1.16.4](https://github.com/hyperi-io/dfe-loader/compare/v1.16.3...v1.16.4) (2026-04-02)


### Bug Fixes

* update clickhouse-rs — Nullable(JSON) RowBinary insert fix ([8780a90](https://github.com/hyperi-io/dfe-loader/commit/8780a908e792d37e1e0abf198cea6dddc99beb11)), closes [#20](https://github.com/hyperi-io/dfe-loader/issues/20)
* update clickhouse-rs — Nullable(JSON) RowBinary insert fix ([ea8db1a](https://github.com/hyperi-io/dfe-loader/commit/ea8db1a50d3795813e69af62100b2fabc1f0c04b)), closes [#20](https://github.com/hyperi-io/dfe-loader/issues/20)

## [1.16.3](https://github.com/hyperi-io/dfe-loader/compare/v1.16.2...v1.16.3) (2026-04-02)


### Bug Fixes

* add debug and trace logging for batch processing, routing, schema, inserts ([e0f6eff](https://github.com/hyperi-io/dfe-loader/commit/e0f6eff5a1a2b92be1e5f0b393749b45cf03136a))

## [1.16.2](https://github.com/hyperi-io/dfe-loader/compare/v1.16.1...v1.16.2) (2026-04-02)


### Bug Fixes

* adopt ServiceRuntime — remove manual MetricsManager/pool/shutdown wiring ([4eb077e](https://github.com/hyperi-io/dfe-loader/commit/4eb077ec816a8056ebf7eb4e38c9a108454f4b7f))
* bump hyperi-rustlib to >=2.4.3 ([5956375](https://github.com/hyperi-io/dfe-loader/commit/5956375f8625c5edfeb5b04ae13f581338cccc34))
* delete bespoke TopicResolver — use rustlib transport-kafka auto-discovery ([9394660](https://github.com/hyperi-io/dfe-loader/commit/93946609042eae944040350e8680cf1c5cc4e333))
* invalidate schema cache on data errors that indicate schema drift ([f9b0671](https://github.com/hyperi-io/dfe-loader/commit/f9b067130ad7a70ae754140fd9f46257263d2949)), closes [#20](https://github.com/hyperi-io/dfe-loader/issues/20)
* remove regex dep — no longer needed without bespoke resolver ([681e101](https://github.com/hyperi-io/dfe-loader/commit/681e101dc52749bb6e78ca9fef3f14cc5ca8fa52))
* remove topic_refresh_secs references from tests and config example ([0844cf4](https://github.com/hyperi-io/dfe-loader/commit/0844cf44cbc34ed3a781f1fd7739da7ab54a1a21))
* update clickhouse-rs to schema-cache-strong branch ([2231473](https://github.com/hyperi-io/dfe-loader/commit/2231473aa37bd84d4b6be79ccb97121c2556f61f)), closes [#20](https://github.com/hyperi-io/dfe-loader/issues/20)

## [1.16.1](https://github.com/hyperi-io/dfe-loader/compare/v1.16.0...v1.16.1) (2026-04-01)


### Bug Fixes

* update rustlib to v2.3.0 — fixes [#19](https://github.com/hyperi-io/dfe-loader/issues/19) startup panic ([9b3972e](https://github.com/hyperi-io/dfe-loader/commit/9b3972e2a6dda0e5cff9713d0c4a9bd0bc34eb95))

# [1.16.0](https://github.com/hyperi-io/dfe-loader/compare/v1.15.6...v1.16.0) (2026-03-31)


### Bug Fixes

* add worker pool field to orchestrator (wip — rewrite in progress) ([afc3fe2](https://github.com/hyperi-io/dfe-loader/commit/afc3fe2098264817a3bb232b1d6c7a425c804a7a))
* address code review findings (3 critical, 2 important) ([65efa9a](https://github.com/hyperi-io/dfe-loader/commit/65efa9a65ebe7e2e97e08467bf0ded0c33ecda93))
* extract pipeline modules for parallel processing ([3292279](https://github.com/hyperi-io/dfe-loader/commit/329227965f46dd085642fdff81ae5332dc0a2956))
* **metrics:** remove incorrect manager argument to DfeMetrics::register() ([0190b2b](https://github.com/hyperi-io/dfe-loader/commit/0190b2b8c42461d9767ee91e9d1698d26eabb8ea))
* restore pub visibility on CaptureOverrides for integration tests ([e8fffd7](https://github.com/hyperi-io/dfe-loader/commit/e8fffd74efefcf1759fc783ad0c4a10c104921fd))
* update DfeMetrics::register() to pass &MetricsManager for manifest ([f331bfa](https://github.com/hyperi-io/dfe-loader/commit/f331bfa80d7afa20017ab11f579b12415b049f4b))


### Features

* parallel message processing via AdaptiveWorkerPool ([3ec678a](https://github.com/hyperi-io/dfe-loader/commit/3ec678aae0a01ce2a64908e47d2901bf72468541))


### Reverts

* Revert "fix(metrics): remove incorrect manager argument to DfeMetrics::register()" ([4c7c88c](https://github.com/hyperi-io/dfe-loader/commit/4c7c88c645cc26b80ed40c74edbf9c95f58db874))

## [1.15.6](https://github.com/hyperi-io/dfe-loader/compare/v1.15.5...v1.15.6) (2026-03-30)


### Bug Fixes

* restore .into() for SensitiveString, update fork with JSON RowBinary support ([d1c9619](https://github.com/hyperi-io/dfe-loader/commit/d1c9619997ac6a7186c498a69bc58427a7152f9b)), closes [#18](https://github.com/hyperi-io/dfe-loader/issues/18)
* update fork with Decimal(P,S) resolution and all 22 integration tests passing ([51604de](https://github.com/hyperi-io/dfe-loader/commit/51604de6ff06d2ea2a516d872ee0b0b0ada7a00b)), closes [#18](https://github.com/hyperi-io/dfe-loader/issues/18)

## [1.15.5](https://github.com/hyperi-io/dfe-loader/compare/v1.15.4...v1.15.5) (2026-03-30)


### Bug Fixes

* clippy useless .into() and update clickhouse-rs fork ([b5fe600](https://github.com/hyperi-io/dfe-loader/commit/b5fe6008a13b0fd9f79dc4cd3bc293d2a9586c61)), closes [#18](https://github.com/hyperi-io/dfe-loader/issues/18)
* Mismatched type error ([fdd968a](https://github.com/hyperi-io/dfe-loader/commit/fdd968a0543fba2e593caafff6ac437e3a16c109))
* update clickhouse-rs fork for JSON encoding and Bool coercion ([aa3450d](https://github.com/hyperi-io/dfe-loader/commit/aa3450dd813e3b537d67f2ca46302deca87824d1)), closes [#18](https://github.com/hyperi-io/dfe-loader/issues/18)

## [1.15.4](https://github.com/hyperi-io/dfe-loader/compare/v1.15.3...v1.15.4) (2026-03-30)


### Bug Fixes

* update clickhouse-rs fork for DateTime64 RowBinary encoding ([5b61b0a](https://github.com/hyperi-io/dfe-loader/commit/5b61b0a79fcaee59e40b2de0e6deed32952adafc)), closes [#18](https://github.com/hyperi-io/dfe-loader/issues/18)

## [1.15.3](https://github.com/hyperi-io/dfe-loader/compare/v1.15.2...v1.15.3) (2026-03-29)


### Bug Fixes

* security hardening and clickhouse-rs fork alignment ([53ebc48](https://github.com/hyperi-io/dfe-loader/commit/53ebc488375d1502bcc1be8d8072320092939f55))

## [1.15.2](https://github.com/hyperi-io/dfe-loader/compare/v1.15.1...v1.15.2) (2026-03-27)


### Bug Fixes

* trigger CI after runner infrastructure fix ([a45bdd8](https://github.com/hyperi-io/dfe-loader/commit/a45bdd8c2a0424405dd9b34f8118562f3f9e15ad))
* update hyperi-rustlib 1.20.1 and clickhouse-rs fork ([d668ab9](https://github.com/hyperi-io/dfe-loader/commit/d668ab9f00ba21b7c6350181f68fbc2d9907ff99))

# [1.15.0-dev.8](https://github.com/hyperi-io/dfe-loader/compare/v1.15.0-dev.7...v1.15.0-dev.8) (2026-03-26)


### Bug Fixes

* update clickhouse-rs fork — encode hot path optimisations ([2a06ef7](https://github.com/hyperi-io/dfe-loader/commit/2a06ef7ccc63ca42f2c8a827b428fe3d71b25330))

# [1.15.0-dev.7](https://github.com/hyperi-io/dfe-loader/compare/v1.15.0-dev.6...v1.15.0-dev.7) (2026-03-26)


### Bug Fixes

* bump rustlib 1.19.7, pin reqwest <0.13, gRPC transport metrics ([10d4800](https://github.com/hyperi-io/dfe-loader/commit/10d4800d58b79abd13b65dcb4cb92497a208ad73))

# [1.15.0-dev.6](https://github.com/hyperi-io/dfe-loader/compare/v1.15.0-dev.5...v1.15.0-dev.6) (2026-03-26)


### Bug Fixes

* add ClickHouse pool stats, insert bytes, and EPS metrics ([c7c7b2e](https://github.com/hyperi-io/dfe-loader/commit/c7c7b2e3f040abf4be05410da2791944c5e10910))

# [1.15.0-dev.5](https://github.com/hyperi-io/dfe-loader/compare/v1.15.0-dev.4...v1.15.0-dev.5) (2026-03-25)


### Bug Fixes

* replace invalid Renovate preset :pinActionsToFullSha ([070225e](https://github.com/hyperi-io/dfe-loader/commit/070225e38f4dc956bfd068c778d1d79b602dc231)), closes [#10](https://github.com/hyperi-io/dfe-loader/issues/10)
* unified client, rustlib 1.19.6, SensitiveString, clippy pedantic clean ([cbffcdb](https://github.com/hyperi-io/dfe-loader/commit/cbffcdb3509911772124cbaa3fadd90622d9fdbe)), closes [#6](https://github.com/hyperi-io/dfe-loader/issues/6)
* update clickhouse-rs fork — DNS panic resolved, revert test workaround ([a5d1481](https://github.com/hyperi-io/dfe-loader/commit/a5d1481c4afd7c96168d55bbdfa362079b9eb08a))
* update rustls-webpki 0.103.9 → 0.103.10 (CRL matching CVE) ([4247eca](https://github.com/hyperi-io/dfe-loader/commit/4247eca3a2435d7b23d08d3eb98613d7266670af))
* use HTTP transport in invalid-host test (native panics on DNS) ([8838f03](https://github.com/hyperi-io/dfe-loader/commit/8838f0328ad6cbb3f8ef8171fde1c4624ceec39a))

# [1.15.0-dev.4](https://github.com/hyperi-io/dfe-loader/compare/v1.15.0-dev.3...v1.15.0-dev.4) (2026-03-22)


### Bug Fixes

* change Renovate schedule from weekly to nonOfficeHours for testing ([f1bafc6](https://github.com/hyperi-io/dfe-loader/commit/f1bafc67f6cdb57cdff21ef1f22ec7fe09824673))
* remove Renovate schedule for testing (runs every cycle) ([4e922b6](https://github.com/hyperi-io/dfe-loader/commit/4e922b6fa1139a32964501ece5c21ff5837a3c4e))

# [1.15.0-dev.3](https://github.com/hyperi-io/dfe-loader/compare/v1.15.0-dev.2...v1.15.0-dev.3) (2026-03-21)


### Bug Fixes

* inline Renovate config (test preset resolution issue) ([9a32898](https://github.com/hyperi-io/dfe-loader/commit/9a328986b817ce459b97c0341dc8c197ef9cb698))

# [1.15.0-dev.2](https://github.com/hyperi-io/dfe-loader/compare/v1.15.0-dev.1...v1.15.0-dev.2) (2026-03-20)


### Bug Fixes

* add per-table buffer and circuit breaker metrics ([ffbd9ae](https://github.com/hyperi-io/dfe-loader/commit/ffbd9ae5b543f90b6616b04d31d79c7290180c33))

# [1.15.0-dev.1](https://github.com/hyperi-io/dfe-loader/compare/v1.14.1-dev.2...v1.15.0-dev.1) (2026-03-20)


### Bug Fixes

* activate clickhouse-rs fork via patch.crates-io ([bb7ab5a](https://github.com/hyperi-io/dfe-loader/commit/bb7ab5ad451d15bada598595936c6ecc3563efff))
* add [lints] section with pedantic + unwrap/expect warnings ([ff57f6e](https://github.com/hyperi-io/dfe-loader/commit/ff57f6e667313ca98237960c3a965b5d6fe2185b))
* add InsertFormat config (RowBinary default, JsonEachRow fallback) ([592d375](https://github.com/hyperi-io/dfe-loader/commit/592d37582e11a7d78112e11dc00165341c4b36f3))
* add per-table buffer and circuit breaker metrics ([d9fa247](https://github.com/hyperi-io/dfe-loader/commit/d9fa247cf6b3a631993a49871721a4e4a4150f56))
* add per-table buffer and circuit breaker metrics ([f6bc07f](https://github.com/hyperi-io/dfe-loader/commit/f6bc07f7e6b3dd7c9113a5026d43adb6185da88e))
* add per-table buffer and circuit breaker metrics ([253e0a3](https://github.com/hyperi-io/dfe-loader/commit/253e0a36f1c0affca30b626e76c1ed8fbf29c33c))
* add required tooling files (deny.toml, rustfmt.toml, clippy.toml, rust-toolchain.toml) ([784a41e](https://github.com/hyperi-io/dfe-loader/commit/784a41e9a68fd72235e8f239c5e5b998341d84a4))
* bump hyperi-rustlib to >=1.16.3, add metrics feature ([ad9cf62](https://github.com/hyperi-io/dfe-loader/commit/ad9cf6279b280c6c375473f9e624d968658788aa))
* ci quality fail fix ([29a0758](https://github.com/hyperi-io/dfe-loader/commit/29a075802c8c649c7bd2023096e95dfb9d45442c))
* consume hyperi-rustlib v1.16.2 with rdkafka log level fix ([629bc70](https://github.com/hyperi-io/dfe-loader/commit/629bc704b2fa9aafa2406af262d9f1943c03c7bd)), closes [#5](https://github.com/hyperi-io/dfe-loader/issues/5)
* disable rdkafka stats spam by default (closes [#5](https://github.com/hyperi-io/dfe-loader/issues/5)) ([17ceb14](https://github.com/hyperi-io/dfe-loader/commit/17ceb141f2d97359520e78c5d3ea11762df7236a))
* fix test compilation after metrics/kafka consolidation ([0a007b9](https://github.com/hyperi-io/dfe-loader/commit/0a007b935ac6a7241379402aafb4583bf20dc1b2))
* hot-reload safety — warn on restart-required config changes ([06ad21c](https://github.com/hyperi-io/dfe-loader/commit/06ad21cd48e7e7002c5bfd6509d5b81d0b7b2077))
* log spam sites — sampled coercion, debounced DLQ/consumer errors ([e86aaca](https://github.com/hyperi-io/dfe-loader/commit/e86aacaf802070ad33d219dc79b8bd0437a3da86))
* remove blanket From<String> for Error (masks error category) ([ef02baa](https://github.com/hyperi-io/dfe-loader/commit/ef02baa52c35ea2dafef99d33f66e242a8557dfc))
* remove stale ci submodule reference from git index ([367b3da](https://github.com/hyperi-io/dfe-loader/commit/367b3da28ad62e8508cdfd0ac032000d2e4e4e64))
* replace bespoke metrics/kafka with rustlib (-957 lines, -5 deps) ([163ef9b](https://github.com/hyperi-io/dfe-loader/commit/163ef9b9089592237670f096f190dc27eb98e2b4))
* standardise test infrastructure with dual-mode (remote/docker) ([6f1909a](https://github.com/hyperi-io/dfe-loader/commit/6f1909ad709d2c440f9b7eeb7f7c5f1e116c0c19))
* switch clickhouse-rs patch from local path to git URL ([d9bd3a5](https://github.com/hyperi-io/dfe-loader/commit/d9bd3a5a71c512ec13f69f46e8a1db82ef43370f))
* switch GeoIP + reputation to parking_lot::RwLock (no poison panics) ([0d34f4c](https://github.com/hyperi-io/dfe-loader/commit/0d34f4c7196424e753b65d46b765a6af212f6218))


### Features

* add cgroup-aware memory backpressure via rustlib MemoryGuard ([4f12961](https://github.com/hyperi-io/dfe-loader/commit/4f129617fba30517f63450cff78477f704b62942))
* add DfeMetrics dual-emit alongside existing prometheus metrics ([95ee967](https://github.com/hyperi-io/dfe-loader/commit/95ee96785bd3ca580de3ccff48ae36c312a22cac))
* wire InsertFormat dispatch — RowBinary default, JSONEachRow fallback ([502012c](https://github.com/hyperi-io/dfe-loader/commit/502012c406ff62d39b543184c25b9c207cf177d5))
* wire security events at config reload, DLQ, and validation sites ([99226c8](https://github.com/hyperi-io/dfe-loader/commit/99226c8d6c086028fb96f7652a816ebafc429b74))

## [1.14.1-dev.2](https://github.com/hyperi-io/dfe-loader/compare/v1.14.1-dev.1...v1.14.1-dev.2) (2026-03-16)


### Bug Fixes

* cargo fmt import order in apply_figment_env [skip ci] ([10576c4](https://github.com/hyperi-io/dfe-loader/commit/10576c4ebfa491a7020bbf2c29181a9f4f82ffbd))
* remove dead arrow/simd-json code and unused deps ([4aa6345](https://github.com/hyperi-io/dfe-loader/commit/4aa634502c9253893ffe1ea4bcce05d70de0c8b4))
* respect dlq.mode disabled in config conversion [skip ci] ([a1a1cf6](https://github.com/hyperi-io/dfe-loader/commit/a1a1cf602e855204d3ff192796abdd064f4f21b2))

## [1.14.1-dev.1](https://github.com/hyperi-io/dfe-loader/compare/v1.14.0...v1.14.1-dev.1) (2026-03-16)


### Bug Fixes

* apply rustfmt and update deployment test for ubuntu base ([5af32c5](https://github.com/hyperi-io/dfe-loader/commit/5af32c521b136d187e354acc5efdc601e246f862))
* consume rustlib v1.16.0 with dynamic linking ([e1e59d7](https://github.com/hyperi-io/dfe-loader/commit/e1e59d7988c3c8b88aa6c7e82699b6c33a93119a))
* update Dockerfile header to project standard [skip ci] ([636d0f0](https://github.com/hyperi-io/dfe-loader/commit/636d0f0751be076cd235ad3d60f1a8daa3bac262))

# [1.14.0](https://github.com/hyperi-io/dfe-loader/compare/v1.13.6...v1.14.0) (2026-03-11)


### Bug Fixes

* add ColumnMetaCache — unified column directive framework [skip ci] ([85a3b2a](https://github.com/hyperi-io/dfe-loader/commit/85a3b2a9e0ab3e7882e63cfa8267623b4afc3d8b))
* add HeaderExtractor for schema-guided SIMD field promotion [skip ci] ([97a4635](https://github.com/hyperi-io/dfe-loader/commit/97a46356f7559c4fdbafa5f06607e1dbd988c6ec))
* add rustls-tls to clickhouse crate, read CLICKHOUSE_TLS in test helpers [skip ci] ([6a7f57f](https://github.com/hyperi-io/dfe-loader/commit/6a7f57f6446e9636097a5c0343e4c31ca35b80e5))
* apply rustfmt to let-chain collapsible_if patterns ([253950c](https://github.com/hyperi-io/dfe-loader/commit/253950c354413b1ef7eed674d00014b506c807ef))
* change H — schema resolution off event loop [skip ci] ([d85e6bb](https://github.com/hyperi-io/dfe-loader/commit/d85e6bb18b3747b362c3135fcc868192d44f14d2))
* implement json_primary pipeline — Change A complete [skip ci] ([964adab](https://github.com/hyperi-io/dfe-loader/commit/964adab287064ff71a3774040bcd9eccd830214e))
* migrate rustlib to crates.io, fix coercer bugs ([e01acb8](https://github.com/hyperi-io/dfe-loader/commit/e01acb82a4600dd717ec952a5101df67ce7971ca))
* phase 5.7 changes B–J — raw_payloads, CoercionMode, per-batch commits [skip ci] ([ee40ae4](https://github.com/hyperi-io/dfe-loader/commit/ee40ae4d2eda656b9352d1b295abc40da97735be))
* rename category_to_table → source_to_table, add E2E Kafka test ([c14c0ff](https://github.com/hyperi-io/dfe-loader/commit/c14c0ff6165b6e6a12bfd63ebdd7c035a583c618))
* resolve clippy warnings and update quinn-proto ([15ae2f2](https://github.com/hyperi-io/dfe-loader/commit/15ae2f287bdf436473b734bfdbd01d4a3042ec27))
* wire Coercer into Inserter, add Phase 5.6 coercion tests [skip ci] ([36ad20c](https://github.com/hyperi-io/dfe-loader/commit/36ad20c8b3342af984967608636a79facee7eb77))
* wire json_primary mode gate into orchestrator [skip ci] ([d8de2d5](https://github.com/hyperi-io/dfe-loader/commit/d8de2d5fe51147eecd7a30c6146da595c5532288))


### Features

* add OCSF remap preset, default topic to default_land [skip ci] ([5075fc0](https://github.com/hyperi-io/dfe-loader/commit/5075fc0d23204ce6acb667dcde6df16bfb667f6a))


### Performance Improvements

* simdjson spike + sonic_dom extractor (3-4x extraction speedup) [skip ci] ([7d17a8d](https://github.com/hyperi-io/dfe-loader/commit/7d17a8d86a280ecfd329195cc5f4e9b467e101cc))

## [1.13.6](https://github.com/hyperi-io/dfe-loader/compare/v1.13.5...v1.13.6) (2026-03-06)


### Bug Fixes

* add base_image field to DeploymentContract ([5c9de7c](https://github.com/hyperi-io/dfe-loader/commit/5c9de7ccca5d2dc6d66a966a298d6f0273317e3f))
* attach dfe-schemas submodule at schemas/ ([39a1315](https://github.com/hyperi-io/dfe-loader/commit/39a131530c730d960478a29438b8cf1348575692))
* remove base_image from DeploymentContract, add emit flags, update deps ([6d7e22f](https://github.com/hyperi-io/dfe-loader/commit/6d7e22f342ffdf0b322bc49918191111ce39bc24))

## [1.13.5](https://github.com/hyperi-io/dfe-loader/compare/v1.13.4...v1.13.5) (2026-03-05)


### Bug Fixes

* Making changes to allow for native arrow protocol times ([a86bf40](https://github.com/hyperi-io/dfe-loader/commit/a86bf4052ab473798875138e39300823b85e9652))

## [1.13.4](https://github.com/hyperi-io/dfe-loader/compare/v1.13.3...v1.13.4) (2026-03-05)


### Bug Fixes

* update Dockerfile header and align with HyperI file header standard ([a857876](https://github.com/hyperi-io/dfe-loader/commit/a857876004d5890d358188563007b05568aa24d8))

## [1.13.3](https://github.com/hyperi-io/dfe-loader/compare/v1.13.2...v1.13.3) (2026-03-05)


### Bug Fixes

* remove ubuntu user before creating appuser in Ubuntu 24.04 image ([b475506](https://github.com/hyperi-io/dfe-loader/commit/b475506ad82e0f53d2f679a6bc71b32d70f2a029))

## [1.13.2](https://github.com/hyperi-io/dfe-loader/compare/v1.13.1...v1.13.2) (2026-03-05)


### Bug Fixes

* add geoip dir and update ci submodule for Docker staging ([8a6a2be](https://github.com/hyperi-io/dfe-loader/commit/8a6a2be01440fefe2dc6d9235da6fdf4f7558afc))

## [1.13.1](https://github.com/hyperi-io/dfe-loader/compare/v1.13.0...v1.13.1) (2026-03-05)


### Bug Fixes

* update ci/ai submodules and publish workflow for JFrog registries ([f7a5c1c](https://github.com/hyperi-io/dfe-loader/commit/f7a5c1c0b5d5d7e87c022d75d4c6c7971de88c36))

# [1.13.0](https://github.com/hyperi-io/dfe-loader/compare/v1.12.1...v1.13.0) (2026-03-04)


### Features

* add gRPC transport receiving (dfe-receiver → dfe-loader) ([52d890a](https://github.com/hyperi-io/dfe-loader/commit/52d890a67e037fb197c2d5381ec0b5cfd8300cee))

## [1.12.1](https://github.com/hyperi-io/dfe-loader/compare/v1.12.0...v1.12.1) (2026-03-04)


### Bug Fixes

* exclude local working dirs from cargo publish package ([c04d001](https://github.com/hyperi-io/dfe-loader/commit/c04d00119aa17e8306b9b3f677a83beb1af6b1f0))

# [1.12.0](https://github.com/hyperi-io/dfe-loader/compare/v1.11.0...v1.12.0) (2026-03-04)


### Bug Fixes

* cargo fmt and update ci submodule ([582e023](https://github.com/hyperi-io/dfe-loader/commit/582e02306edee694d419a2d18a582b44eb3f0795))
* resolve typos CI failures from ci submodule v1.14.5 upgrade ([79b8094](https://github.com/hyperi-io/dfe-loader/commit/79b8094e84480ac3916e2188106bef043644062f))
* wire enrichment pipeline into orchestrator (not yet compiled) ([18063cc](https://github.com/hyperi-io/dfe-loader/commit/18063cc856364a34de0faf4bd4b65ddb2ac59cad))


### Features

* multi-provider GeoIP auto-download with continent enrichment ([52804d7](https://github.com/hyperi-io/dfe-loader/commit/52804d7294721ae83625d97b6e2ffaf29d9728c4))
* wire enrichment pipeline into orchestrator ([69f8e6c](https://github.com/hyperi-io/dfe-loader/commit/69f8e6cc00adcecb2d7e01b6eeadacbeb1a4b57d))

# [1.11.0](https://github.com/hyperi-io/dfe-loader/compare/v1.10.1...v1.11.0) (2026-03-03)


### Features

* add CEL expressions, DfeApp CLI framework, ubuntu 24.04 base ([6d06c7b](https://github.com/hyperi-io/dfe-loader/commit/6d06c7b22896b1fca1be13b2ccf26709307ea2cc))

## [1.10.1](https://github.com/hyperi-io/dfe-loader/compare/v1.10.0...v1.10.1) (2026-03-03)


### Bug Fixes

* gate semantic-release on CI, add rustlib cli+top features ([61d0f59](https://github.com/hyperi-io/dfe-loader/commit/61d0f59b888e164e7665e5c280d4ddaef1512ba9))

# [1.10.0](https://github.com/hyperi-io/dfe-loader/compare/v1.9.7...v1.10.0) (2026-03-03)


### Bug Fixes

* gate semantic-release on CI, add rustlib cli+top features ([e72ffb4](https://github.com/hyperi-io/dfe-loader/commit/e72ffb47cb95e11e930e9f4a77f53cc618b70316))
* resolve clippy warnings and test routing assertions ([b888c57](https://github.com/hyperi-io/dfe-loader/commit/b888c57d6bb9fc06c248d4ab7417f1771cb89b79))


### Features

* replace hand-written Dockerfile and chart with generated artifacts ([10e1005](https://github.com/hyperi-io/dfe-loader/commit/10e1005ff3effe12ac812259f30fb6c415cd73ce))

## [1.9.7](https://github.com/hyperi-io/dfe-loader/compare/v1.9.6...v1.9.7) (2026-03-02)


### Bug Fixes

* replace bespoke DLQ with unified rustlib dlq module ([42a4dbc](https://github.com/hyperi-io/dfe-loader/commit/42a4dbc92b43ab33ebdc490459412f0d21d5e8c2))

## [1.9.6](https://github.com/hyperi-io/dfe-loader/compare/v1.9.5...v1.9.6) (2026-03-02)


### Bug Fixes

* remove schema/profile/DDL system — table creation moves to dfe-engine ([9cd56b5](https://github.com/hyperi-io/dfe-loader/commit/9cd56b57de67b532647ecef27ca89c1750aa17b3))

## [1.9.5](https://github.com/hyperi-io/dfe-loader/compare/v1.9.4...v1.9.5) (2026-03-02)


### Bug Fixes

* add scaling pressure integration for KEDA autoscaling ([f668864](https://github.com/hyperi-io/dfe-loader/commit/f6688648050ba5e61a2f661cd05a5eaa9f6992b2))

## [1.9.4](https://github.com/hyperi-io/dfe-loader/compare/v1.9.3...v1.9.4) (2026-03-02)


### Bug Fixes

* update rustlib to v1.8.1, remove zenoh transport, update ci/ai submodules ([acdacc2](https://github.com/hyperi-io/dfe-loader/commit/acdacc2d39d6b839623454f06d8a9c6db5b2e105))
* use jfrog registry for container and helm publishing ([62b3268](https://github.com/hyperi-io/dfe-loader/commit/62b3268068dd4fe7d057f72ea41ff715e2e99394))

## [1.9.3](https://github.com/hyperi-io/dfe-loader/compare/v1.9.2...v1.9.3) (2026-02-28)


### Bug Fixes

* prevent auto-commit race with semantic-release ([95645b0](https://github.com/hyperi-io/dfe-loader/commit/95645b007dd7dc63fd1c2c231bd88461d09f6d74))

## [1.9.2](https://github.com/hyperi-io/dfe-loader/compare/v1.9.1...v1.9.2) (2026-02-28)


### Bug Fixes

* cargo fmt and rustfmt formatting ([f1a4b74](https://github.com/hyperi-io/dfe-loader/commit/f1a4b749fe8d0cf97cca8c85c28ac487edb62a19))

## [1.9.1](https://github.com/hyperi-io/dfe-loader/compare/v1.9.0...v1.9.1) (2026-02-28)


### Bug Fixes

* switch hyperi-rustlib back to artifactory registry ([8929ce6](https://github.com/hyperi-io/dfe-loader/commit/8929ce6bc5e503c27232971df34b4f667cee0d92))
* use GH_RUNNER_DEFAULT variable for runner selection ([829306d](https://github.com/hyperi-io/dfe-loader/commit/829306dddedd873c6c370825f69920cddd383c24))

# [1.9.0](https://github.com/hyperi-io/dfe-loader/compare/v1.8.3...v1.9.0) (2026-02-28)


### Features

* helm chart, dockerfile, version check, config cascade improvements ([c757338](https://github.com/hyperi-io/dfe-loader/commit/c7573384379e0a69569ef2439e0ffd48fd6fea1e))

## [1.8.3](https://github.com/hyperi-io/dfe-loader/compare/v1.8.2...v1.8.3) (2026-02-26)


### Bug Fixes

* Add comments as COMMENT to columns and allow formating of timestamps with tz ([5ca6bad](https://github.com/hyperi-io/dfe-loader/commit/5ca6badf43c5beccb80773b2aafc5af39cde0bae))

## [1.8.2](https://github.com/hyperi-io/dfe-loader/compare/v1.8.1...v1.8.2) (2026-02-25)


### Bug Fixes

* Point hyperi-rustlib back to artifactory ([9e895d8](https://github.com/hyperi-io/dfe-loader/commit/9e895d8032b3a29a1ac7c784e0c3b0f0495cfaf3))

## [1.8.1](https://github.com/hyperi-io/dfe-loader/compare/v1.8.0...v1.8.1) (2026-02-25)


### Bug Fixes

* Use of replicating merge tree when unavailable ([c2535bd](https://github.com/hyperi-io/dfe-loader/commit/c2535bdecc60878f3746c458ba8c374c718e8b3e))

# [1.8.0](https://github.com/hyperi-io/dfe-loader/compare/v1.7.1...v1.8.0) (2026-02-25)


### Features

* source field, common header, figment config cascade, config-reload abstractions ([638f181](https://github.com/hyperi-io/dfe-loader/commit/638f18199e26ea65fbc3f60094ebe564cadf6541))

## [1.7.1](https://github.com/hyperi-io/dfe-loader/compare/v1.7.0...v1.7.1) (2026-02-24)


### Bug Fixes

* Engine identification always returning 1 row (0 or 1) causing always true statements ([e2e359b](https://github.com/hyperi-io/dfe-loader/commit/e2e359bb2213990a9ec8002749b174a041effd40))

# [1.7.0](https://github.com/hyperi-io/dfe-loader/compare/v1.6.13...v1.7.0) (2026-02-19)


### Features

* wire zenoh transport backend behind feature gate ([3a59fec](https://github.com/hyperi-io/dfe-loader/commit/3a59fec2a2f00f54432e0556cb4b553b2b3f4172))

## [1.6.13](https://github.com/hyperi-io/dfe-loader/compare/v1.6.12...v1.6.13) (2026-02-19)


### Bug Fixes

* update ci with binary publish permission fix ([8397acc](https://github.com/hyperi-io/dfe-loader/commit/8397accf9b0b79b6180f83690df43b20559b6fb1))

## [1.6.12](https://github.com/hyperi-io/dfe-loader/compare/v1.6.11...v1.6.12) (2026-02-19)


### Bug Fixes

* update ci with system libc6-dev:arm64 for cross-compilation ([027f396](https://github.com/hyperi-io/dfe-loader/commit/027f39616c1338524f83c78c30f5458563933417))

## [1.6.11](https://github.com/hyperi-io/dfe-loader/compare/v1.6.10...v1.6.11) (2026-02-19)


### Bug Fixes

* update ci with two-level cross sysroot dependency resolution ([511a793](https://github.com/hyperi-io/dfe-loader/commit/511a793c11598bb33cd4cae242337dbbabd08d1f))

## [1.6.10](https://github.com/hyperi-io/dfe-loader/compare/v1.6.9...v1.6.10) (2026-02-19)


### Bug Fixes

* update ci with usrmerge sysroot handling ([cbf66e4](https://github.com/hyperi-io/dfe-loader/commit/cbf66e40bd5b77f2d7124b300664faf5f98fdf76))

## [1.6.9](https://github.com/hyperi-io/dfe-loader/compare/v1.6.8...v1.6.9) (2026-02-19)


### Bug Fixes

* update ci with cross-compilation ld script patching ([c8e4a14](https://github.com/hyperi-io/dfe-loader/commit/c8e4a1474a49105bc185b0b2bc39b32a73093d16))

## [1.6.8](https://github.com/hyperi-io/dfe-loader/compare/v1.6.7...v1.6.8) (2026-02-19)


### Bug Fixes

* update ci with cross-compilation sysroot include fix ([47132a3](https://github.com/hyperi-io/dfe-loader/commit/47132a369d8dbec46be04927595facabcdcade9f))

## [1.6.7](https://github.com/hyperi-io/dfe-loader/compare/v1.6.6...v1.6.7) (2026-02-19)


### Bug Fixes

* update ci submodule with feature set parsing fix ([3600ddd](https://github.com/hyperi-io/dfe-loader/commit/3600ddde8234b83730479553fe60299bf5b2e459))

## [1.6.6](https://github.com/hyperi-io/dfe-loader/compare/v1.6.5...v1.6.6) (2026-02-19)


### Bug Fixes

* update ci submodule and add field mapping integration tests ([5cd5c67](https://github.com/hyperi-io/dfe-loader/commit/5cd5c6720a0e7dbfe12bee14d7aecb995d9dcdd3))

## [1.6.5](https://github.com/hyperi-io/dfe-loader/compare/v1.6.4...v1.6.5) (2026-02-18)


### Bug Fixes

* add cross-compilation binary builds for amd64 and arm64 ([07d1754](https://github.com/hyperi-io/dfe-loader/commit/07d1754a4db973ddacf1f0ff125235528ac5d5d2))

## [1.6.4](https://github.com/hyperi-io/dfe-loader/compare/v1.6.3...v1.6.4) (2026-02-17)


### Bug Fixes

* resolve CI publish failures ([63bcbe2](https://github.com/hyperi-io/dfe-loader/commit/63bcbe237b682bc7b19b29a9863fb3af4eff65dd))

## [1.6.3](https://github.com/hyperi-io/dfe-loader/compare/v1.6.2...v1.6.3) (2026-02-17)


### Bug Fixes

* correct doctest assertion order for BTreeMap output ([d633a56](https://github.com/hyperi-io/dfe-loader/commit/d633a56a3d9e9c931f4d4e6aef5cb05810beb418))

## [1.6.2](https://github.com/hyperi-io/dfe-loader/compare/v1.6.1...v1.6.2) (2026-02-17)


### Bug Fixes

* remove env dependency from kafka config unit tests ([c360970](https://github.com/hyperi-io/dfe-loader/commit/c360970b9fee2d2115f92ae190ef71055d71b407))

## [1.6.1](https://github.com/hyperi-io/dfe-loader/compare/v1.6.0...v1.6.1) (2026-02-17)


### Bug Fixes

* resolve clippy warnings and allocator feature conflict ([251b72a](https://github.com/hyperi-io/dfe-loader/commit/251b72a8addfdbf7129bfab68ed70c86db04f64a))

# [1.6.0](https://github.com/hyperi-io/dfe-loader/compare/v1.5.1...v1.6.0) (2026-02-17)


### Bug Fixes

* rebrand hypersec to hyperi across project ([df02a5b](https://github.com/hyperi-io/dfe-loader/commit/df02a5b041fd35ee6abdf83ea659c885849c9a3b))


### Features

* add field mapping with ECS/CIM/Beats presets ([c2873e5](https://github.com/hyperi-io/dfe-loader/commit/c2873e5fd936602d2f20610d5ef68b6127aa1bd2))

## [1.5.1](https://github.com/hyperi-io/dfe-loader/compare/v1.5.0...v1.5.1) (2026-02-09)


### Bug Fixes

* **ci:** update ci submodule with cargo registry name fix ([b8f7eec](https://github.com/hyperi-io/dfe-loader/commit/b8f7eecc9263c76c3c25c94db1c1a0df93d39212))

# [1.5.0](https://github.com/hyperi-io/dfe-loader/compare/v1.4.0...v1.5.0) (2026-02-09)


### Features

* **bench:** add fair E2E bakeoff benchmark (Mison vs Decoder vs Current) ([db6d44f](https://github.com/hyperi-io/dfe-loader/commit/db6d44f1a4c186dbd1bc8b6091cbcfafb7379cbd))
* zero-copy _json sidecar + configurable _raw/_json field control ([6e0d037](https://github.com/hyperi-io/dfe-loader/commit/6e0d0371b062c56ff29cb114a082f180663b2ac3))

# [1.4.0](https://github.com/hyperi-io/dfe-loader/compare/v1.3.1...v1.4.0) (2026-02-05)


### Bug Fixes

* add Rust CI workflows via attach.sh ([340aeaa](https://github.com/hyperi-io/dfe-loader/commit/340aeaaeb15a28a84a47774bf1f3f3c3c295723e))
* apply cargo fmt and update ci submodule to v1.48.2 ([a951d49](https://github.com/hyperi-io/dfe-loader/commit/a951d49352a2f70a88ac2efc1528857393c34b9e))
* CI configuration and clippy lint fixes ([12d9e7e](https://github.com/hyperi-io/dfe-loader/commit/12d9e7eb256d7afd905e362bc0f967a39e437e70))
* hardcode ubuntu-latest runner to bypass queued state ([c69b42f](https://github.com/hyperi-io/dfe-loader/commit/c69b42fff1d393c46ecc93523fb1ce2fa1162158))
* limit parallel jobs to prevent CPU starvation ([dc6f4de](https://github.com/hyperi-io/dfe-loader/commit/dc6f4de7b7d33c9448858cd103c167f27afd3999))
* update ci submodule to v1.48.0 ([d3d3a9c](https://github.com/hyperi-io/dfe-loader/commit/d3d3a9c2e84ae9527c85ca19ceacdcd3e45831ec))
* update test files to use clickhouse_arrow module path ([b593600](https://github.com/hyperi-io/dfe-loader/commit/b593600f1fcb169c978b98533138750435d4d12d))
* use ubuntu-latest runners (BuildJet unavailable) ([529578a](https://github.com/hyperi-io/dfe-loader/commit/529578a33c6f6077a5b85895f0d21faa3fcda065))


### Features

* add auto-initialization for Kafka topics and ClickHouse schema ([d52ce40](https://github.com/hyperi-io/dfe-loader/commit/d52ce40725a34e7fc651601f56221cc7980694a2))
* add table-level tags with [@tag](https://github.com/tag): key=value syntax ([e9c890d](https://github.com/hyperi-io/dfe-loader/commit/e9c890d78b099ebe1d6f1bd60ecef54a645df04f))

## [1.3.1](https://github.com/hyperi-io/dfe-loader-clickhouse/compare/v1.3.0...v1.3.1) (2026-01-13)


### Bug Fixes

* update remaining old project name references ([b4be1a0](https://github.com/hyperi-io/dfe-loader-clickhouse/commit/b4be1a0cc145b7aab7383fb5f5dd1a188069c6f5))

# [1.3.0](https://github.com/hyperi-io/dfe-loader/compare/v1.2.1...v1.3.0) (2026-01-13)


### Features

* switch hs-rustlib to Artifactory registry dependency ([d6bf74d](https://github.com/hyperi-io/dfe-loader/commit/d6bf74d78bd3d806ea3edf694d9221a232540fa4))

## [1.2.1](https://github.com/hyperi-io/dfe-loader/compare/v1.2.0...v1.2.1) (2026-01-12)


### Bug Fixes

* preserve _org_id in sanitizer and improve RLS tests ([73b2788](https://github.com/hyperi-io/dfe-loader/commit/73b2788f7b15177a3c3941a4561a7009088c283a))

# [1.2.0](https://github.com/hyperi-io/dfe-loader/compare/v1.1.0...v1.2.0) (2026-01-12)


### Features

* add _org_id field and shared schema routing for RLS ([4c232c0](https://github.com/hyperi-io/dfe-loader/commit/4c232c0ccc94ef6fbfbf9b684065b18bd1fd6e5b))

# [1.1.0](https://github.com/hyperi-io/dfe-loader/compare/v1.0.0...v1.1.0) (2026-01-07)


### Features

* implement schema projection for field filtering ([e2ecb00](https://github.com/hyperi-io/dfe-loader/commit/e2ecb0005e793655cddce7d51a521817f5a0b567))

# 1.0.0 (2026-01-07)


### Bug Fixes

* Arrow-only ClickHouse inserts, remove JSON fallback ([889cf81](https://github.com/hyperi-io/dfe-loader/commit/889cf81fa265fae72aaa3be8db95138c1cd91268))
* DLQ routing and Kafka offset commit on successful insert ([bbb95f7](https://github.com/hyperi-io/dfe-loader/commit/bbb95f737118306c73249cadc0e3f13ec3796bd1))
* hot path optimisations for transform pipeline ([430bb78](https://github.com/hyperi-io/dfe-loader/commit/430bb782b3ca74282c6a45f5e5b65908462c981a))
* rewrite integration tests for Arrow-native inserts ([df3b0aa](https://github.com/hyperi-io/dfe-loader/commit/df3b0aa09fb438b15a500297fa838c3d2c2a9e59))
* routing and orchestrator improvements ([8b6d890](https://github.com/hyperi-io/dfe-loader/commit/8b6d890deebc5f3badd620e1d74e6448ad33219f))


### Features

* add BFloat16, Time, Time64, AggregateFunction types to clickhouse-arrow ([aa49b03](https://github.com/hyperi-io/dfe-loader/commit/aa49b0303e0d4c84c68820770de8eac522fa1781))
* add clickhouse-arrow fork with Variant, Dynamic, Nested types ([0d255f7](https://github.com/hyperi-io/dfe-loader/commit/0d255f74651d00f82433606831d8165a150e5880))
* add klickhouse fork with Variant, Dynamic, JSON, Nested types ([06816f0](https://github.com/hyperi-io/dfe-loader/commit/06816f0139155fe72addd46ee10cd4261579b864))
* add Phase 8 metrics, health endpoints, and integration tests ([5842258](https://github.com/hyperi-io/dfe-loader/commit/5842258357b92516744f2f525f7383befd4a82fb))
* Arrow-based chunked buffer architecture ([3b0717d](https://github.com/hyperi-io/dfe-loader/commit/3b0717dc1af30d0c68a1624c7520991cfbf50994))
* enhance schema cache with periodic refresh and error-based invalidation ([8e1518d](https://github.com/hyperi-io/dfe-loader/commit/8e1518d26ce5765f249de342eec6d38032cb3ce2))
* implement batch salvage with binary-split retry ([7088bde](https://github.com/hyperi-io/dfe-loader/commit/7088bdefbe83eb1f8f258c164a229d5fbd12dfb3))
* implement circuit breaker for per-table failure detection ([d4cb204](https://github.com/hyperi-io/dfe-loader/commit/d4cb204a7f5073e2f12d743b7a0db9b291e2e5b4))
* implement Variant/Dynamic/Nested serializers for clickhouse-arrow ([97089b9](https://github.com/hyperi-io/dfe-loader/commit/97089b944b576fc86679ff4156f43bafd2cf6109))
* initial MVP of dfe-loader ([6712527](https://github.com/hyperi-io/dfe-loader/commit/6712527f7262892b7cf7d5997273038a425ee5d0)), closes [Hi#performance](https://github.com/Hi/issues/performance)
* integrate transport abstraction and add MemoryTransport tests ([2e4beb1](https://github.com/hyperi-io/dfe-loader/commit/2e4beb18345610725afa9954b46b1c055540d954))
* per-table Arrow buffers with clickhouse-arrow native inserts ([4ff38f5](https://github.com/hyperi-io/dfe-loader/commit/4ff38f5f0e02746e16694d3e66c4aa1a755550bf))

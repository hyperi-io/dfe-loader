<!--
  Project:      dfe-loader
  File:         docs/resources.md
  Purpose:      Memory and CPU target and limit
  Language:     Markdown

  License:      BUSL-1.1
  Copyright:    (c) 2026 HYPERI PTY LIMITED
-->

# Resources

The deployment contract (`Config::deployment_contract` in `src/config/loader.rs`) sets the loader's requests and limits. The released chart takes them from it.

| | CPU | Memory |
|---|---|---|
| Target (request) | `200m` | `256Mi` |
| Fail limit (limit) | `1` | `512Mi` |

`tests/integration/record_memory.rs` holds the peak to the fail limit. Each case runs the loader in a process of its own, under jemalloc with a pod's budget and worst-case records and reads the kernel's peak resident set (`VmHWM`) once it stops. The highest any case has read is 406 MiB, on arm64.

jemalloc hands freed memory back to the kernel about a second after a burst ends, with no traffic needed. `_RJEM_MALLOC_CONF` on the container overrides the built-in setting.

The run after one the memory limit ended fetches less from Kafka at a time, sized to that limit. A higher limit raises that smaller fetch, up to the usual 64 KiB.

What the loader does as memory runs short is in [operations.md](operations.md#memory-pressure).

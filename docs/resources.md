<!--
  Project:      dfe-loader
  File:         docs/resources.md
  Purpose:      Memory and CPU target and limit
  Language:     Markdown

  License:      BUSL-1.1
  Copyright:    (c) 2026 HYPERI PTY LIMITED
-->

# Resources

The deployment contract (`Config::deployment_contract` in `src/config/loader.rs`) sets the loader's requests and limits, and the released chart takes them from it.

| | CPU | Memory |
|---|---|---|
| Target (request) | `200m` | `256Mi` |
| Fail limit (limit) | `1` | `512Mi` |

`tests/integration/record_memory.rs` holds peak memory to the fail limit, under jemalloc with a pod's budget. The highest peak it has measured is 406 MiB on arm64, from worst-case records rather than a normal load.

[operations.md](operations.md#memory-pressure) covers what the loader does as memory runs short.

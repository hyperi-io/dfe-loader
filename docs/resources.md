<!--
  Project:      dfe-loader
  File:         docs/resources.md
  Purpose:      Memory and CPU target, limit and measured peak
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

No peak memory measurement is recorded in this repo and no test checks memory against these figures.

[operations.md](operations.md#memory-pressure) covers what the loader does as memory runs short.

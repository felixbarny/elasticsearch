---
labels: [">non-issue", ":Core/Infra/Stats", "v9.7.0"]
---

# Report shard write idle time in internal stats

To [delay tail merging until writes stop](https://github.com/elastic/elasticsearch/issues/169224#issuecomment-7809686065), data stream lifecycle (DLM) needs to know how long each primary shard has been idle. The engine already tracks the last write, but its monotonic clock is local to the node. The master can't compare those timestamps across nodes.

This PR reports the elapsed time in `ShardStats`, so DLM can request it without collecting unrelated indexing or search counters. If the engine hasn't received a write, the duration counts from when it opened. This adds no bookkeeping to the write path and leaves the public stats API unchanged.

If the engine is unavailable or an older node doesn't report the value, the idle time defaults to zero. That way a missing measurement can't trigger a premature tail merge.

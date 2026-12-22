---
labels: [">enhancement", ":StorageEngine/Data streams", "v9.7.0"]
---

# Delay TSDS tail merges until writes stop

After rollover, data stream lifecycle (DLM) permanently switches a time series backing index to a more aggressive merge policy as soon as `index.time_series.end_time` passes. This amplifies writes for late arrivals and historical backfills. A fixed delay after `end_time` would still miss backfills that start days later.

This PR [bases the delay on the last write](https://github.com/elastic/elasticsearch/issues/169224#issuecomment-7809686065). Once `end_time` has passed, DLM waits for every primary to be idle for `10m` by default. Time spent idle before `end_time` counts. DLM checks before configuring tail merging and again before requesting the first merge, since writes can resume between lifecycle polls. The delay doesn't postpone retention, downsampling or frozen tier transitions.

Only time series backing indices use the idle check. Standard and LogsDB indices keep the existing settings update and force merge sequence.

For time series indices, DLM stores the tail merge targets in lifecycle metadata, leaving the normal merge settings intact. If the initial request opens a new engine, it can use the tail policy without waiting out the delay a second time, provided the engine hasn't received any writes. An explicit post-recovery check can do the same until DLM records completion.

DLM still records `force_merge_completed_timestamp` when the initial request succeeds. Benchbuilder reads this timestamp from cluster state or, on Serverless, as `tail_merge_date_millis` from the lifecycle explain API. Lucene may still be running the selected merges at that point.

After that, each shard handles backfills independently. A shard that receives new writes returns to its normal policy and checks for tail merges once it's idle again. These checks are best effort and don't require another DLM poll or cluster state update. On Serverless, a shard can become hollow during relocation before the check runs, leaving some segments unmerged.

The dynamic cluster setting `data_streams.lifecycle.tail_merge.time_series_delay_after_last_write` controls both the initial wait and subsequent idle checks. Setting it to `0` applies the tail merge policy even during writes. Serverless uses the default without exposing the setting.

Indices that completed tail merging before the upgrade keep their existing settings. Older versions overwrote the original merge settings, so we can't reliably restore them.

Closes https://github.com/elastic/elasticsearch/issues/169224

---

**Potential follow-up:** Shards could handle the initial tail merge independently, just as they handle backfills. The lifecycle explain API could report live progress across shards. To do so, it would need to query the shards instead of relying solely on state held by the master. We'd need to decide how to account for hollow shards and preserve the meaning of the index-level completion timestamp.

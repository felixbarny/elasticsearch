---
labels: [">non-issue", ":Distributed/Engine", "v9.7.0"]
---

# Select tail merges on idle time series shards

A historical backfill can start days after a time series backing index was tail merged. Keeping the aggressive merge policy active amplifies writes during the backfill. Switching back to the normal policy alone leaves another problem: once writes stop, there may be no further flush to trigger a merge.

This PR adds an optional [tail merge policy for idle shards](https://github.com/elastic/elasticsearch/issues/169224#issuecomment-7809686065). When configured, the engine chooses between the two policies each time it selects merges. New writes return subsequent decisions to the normal policy without cancelling merges already selected.

The initial merge request can itself open a new engine, for example when it wakes a hollow shard on Serverless. The engine initializes its last-write timestamp when it opens, so enforcing the delay again would make the request use the normal policy even though DLM already checked for idleness. Until DLM records completion, an explicit merge check can use the tail policy if the timestamp hasn't changed since the engine opened. The first local write restores the usual delay.

Lucene also treats a post-recovery merge check as explicit. If a shard recovers during this window without replaying any writes, it can select aggressive merges earlier than intended. That can amplify writes during a backfill, but it's the same policy DLM leaves active today. We accept that risk to avoid transferring timestamps between engines. After DLM records completion, even a newly recovered engine waits for the idle delay.

The periodic indexing memory check revisits idle shards after backfills and recovery. The engine rechecks for writes before running queued work. These checks are best effort: they neither delay hollowing nor wake a hollow shard.

With the proposed `10m` idle delay, the periodic check normally has five minutes to run before a non-write backing shard becomes eligible for hollowing during relocation (`15m` by default). If a delayed check misses that window and the shard becomes hollow, some segments may stay unmerged. We accept that storage cost rather than keeping an idle shard mutable. Neither trade-off affects data correctness.

This PR doesn't enable the policy on any index. DLM will configure it separately.

# Conductor Prefix Cache Producer

**Type:** `conductor-prefix-cache-producer` (Alpha)

Asks [Mooncake Conductor](https://kvcache-ai.github.io/Mooncake/api-reference/http/conductor-indexer.html),
an external KV cache indexer, how much of the request prefix each engine can
reuse, and publishes the answer as `PrefixCacheMatchInfo`. Conductor indexes KV
events from the engines and from the Mooncake Store master, so it also sees KV
held in engine host memory, in the shared DRAM pool and on disk.

## What it does

1. Takes the token IDs and cache salt from `token-producer`. The token IDs must
   be exact engine tokens; a `token-producer` with the `estimate` backend is
   rejected at startup, since Conductor recomputes block hashes from them.
2. Sends one MessagePack `POST /query` to Conductor with `model`, `block_size`,
   `token_ids` (a binary of little-endian int32), and `tenant_id` and
   `cache_salt` when set.
3. Maps each candidate endpoint to `instances[<instance id>].rank_matches[<rank>]`
   in the response. The instance ID is the endpoint's pod name, or the value of
   the `instanceIDLabel` label when configured. The rank is the endpoint's
   `RankIndex`, which must equal the `dp_rank` the engine registered with
   Conductor; for multi-rank pods spanning nodes, set the datastore's
   start-rank label so `RankIndex` is the global rank. With
   `singleRankFallback`, a single-rank pod that is the only candidate endpoint
   for its instance, and whose instance reports exactly one rank, uses that
   rank, so one-rank-per-pod data parallelism works with global `dp_rank`
   values. An endpoint whose instance or rank is absent,
   or that shares its instance and rank with another candidate endpoint, gets a
   zero match. Give each single-rank pod its own instance ID; when only one pod
   of a shared group is a candidate, the producer cannot detect the sharing. If
   Conductor returns no instances, or no
   candidate endpoint matches one, the producer logs each case once; check
   `model`, `blockSizeTokens`, `tenantID`, `instanceIDLabel` and `dp_rank`
   against what the engines register.

Requests without token IDs, without exactly one prompt, with multimodal content,
shorter than one block, with no model to send, or whose target model differs
from a configured `model` (for example a LoRA adapter, logged once) are skipped:
no query, no attribute.

## Scoring signal

Conductor reports cumulative token counts per tier
(`device <= cpu_local <= cpu_share <= disk`). The producer splits them into
per-tier increments and weights them:

| tier | weight |
|---|---|
| `device` | 1.0 |
| `cpu_local` | 0.8 |
| `cpu_share` | 0.6 |
| `disk` | 0.4 |

`MatchBlocks` is the weighted token count divided by `blockSizeTokens` and
rounded down, so an engine-local hit outranks the same prefix in the shared
pool, which every engine sees equally. A single block found only in a lower
tier rounds down to 0. Counts are capped at the prompt length minus one token,
which the engine always recomputes. `CachedBlockCount` and
`ConfirmedCachedBlockCount` count only `cpu_local`, the engine-owned prefix, so
consumers never treat the shared pool as held by the endpoint. The `gpu` tier is
`device`. Conductor's `cpu_local` counts a block held in device or host memory,
so it is published as the `cpu` tier only when `device` is 0; otherwise the
`cpu` tier is 0 and `p2p-source-producer` does not treat a device prefix as
pullable host memory. Run it after `token-producer` and point the scorer at it:

```yaml
- type: token-producer
  parameters:
    modelName: meta-llama/Llama-3.1-8B-Instruct
- type: conductor-prefix-cache-producer
  parameters:
    url: http://mooncake-conductor:13333
    blockSizeTokens: 16
    model: meta-llama/Llama-3.1-8B-Instruct
- type: prefix-cache-scorer
  parameters:
    prefixMatchInfoProducerName: conductor-prefix-cache-producer
```

## Configuration

| field | default | meaning |
|---|---|---|
| `url` | required | Conductor HTTP base URL with no user info, path or query, e.g. `http://mooncake-conductor:13333` |
| `blockSizeTokens` | required | KV block size the engines registered with Conductor |
| `model` | request target model | Conductor model name; it must equal the request's target model, and requests for any other target (such as LoRA adapters) are skipped |
| `tenantID` | Conductor default | tenant to query |
| `instanceIDLabel` | pod name | endpoint label holding the Conductor `instance_id` |
| `timeoutMs` | 100 | query deadline, in `1..1000` |
| `singleRankFallback` | false | let a rank-0 endpoint use its instance's only reported rank; enable only when every pod has one port |

## Failure handling

A timeout, a non-200 response or an undecodable body makes `Produce` return an
error and write nothing, so a slow Conductor adds up to `timeoutMs` to every
scheduled request; there is no circuit breaker in this Alpha, so keep
`timeoutMs` low. The director logs it, the scorer scores every endpoint
0, and the other scorers decide. Results are routing hints only; the engine still
validates and loads the cache.

## Limits

Text-only, single-prompt, base-model requests; `lora_name` is not sent. Pods
with several target ports share one instance ID, so each port's engine must
register its port index as `dp_rank`; those endpoints use strict rank lookup
when several ports are candidates. When only port 0 is a candidate and Conductor
reports one rank for the pod, port 0 takes that rank, so register every port's
engine before the pod turns ready, or leave `singleRankFallback` off. Token IDs
must fit in int32. Conductor returns every registered instance in the context,
so the reply grows with the fleet; replies over 8 MiB fail. Conductor's hash
profile must match the engines; see the Conductor docs.

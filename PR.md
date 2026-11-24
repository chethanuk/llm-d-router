Title: feat(kvevents): add a gauge for KV-event dedup filter tracked blocks

**What type of PR is this?**

/kind feature

**What this PR does / why we need it**:

The KV-event dedup filter in `kvevents.Pool` keeps one reference-count entry per outstanding block hash, per pod, tier and group. That map is not bounded by the index size, so with a capped index (cost-aware or in-memory `Size`) it can grow far past the index, and nothing reports how big it is. Operators sizing EPP memory can't see it until the pod gets OOMKilled.

This adds the gauge `llm_d_epp_kv_cache_events_dedup_tracked_blocks`, registered next to the existing dedup counters. The filter adjusts it under its mutex: `trackStore` adds new keys (duplicate stores don't), `filterRemove` subtracts keys whose count reaches zero, and `clear` subtracts the pod's whole bucket. It uses `Add`/`Sub` instead of `Set`, so `NewPool` and `NewIndexConsumer` filters in the same process add up correctly. `docs/metrics.md` lists the new metric.

To reproduce, I built a `Pool` over an in-memory index with `Size: 100` and fed it 20,000 single-block `BlockStored` events with no removes. The filter kept 20,000 entries. On main there is no metric that shows this.

`TestEventDedupFilter_TrackedBlocksGauge` is a table test over store, duplicate store, cross-tier store, suppressed remove, last remove, unknown remove, clear, and clear of an unknown pod. It checks the gauge delta with `testutil.ToFloat64`, then clears every pod and checks the gauge is back where it started. All cases except the drain-to-zero one fail without the filter change. `collector_test.go` now checks the gauge is in `Collectors()` and registered under the expected name. `go test -race ./pkg/kvevents/... ./pkg/kvcache/...` and `golangci-lint` on the touched packages pass.

This is observability only. The filter's memory is still unbounded; a cap, TTL or opt-out needs a design decision from maintainers, and this gauge would show whether such a change works.

**Which issue(s) this PR fixes**:

Part of #4487

**Release note** _(write `NONE` if no user-facing change)_:
```release-note
Added the `llm_d_epp_kv_cache_events_dedup_tracked_blocks` gauge, which reports how many block entries the KV-event dedup filter holds.
```

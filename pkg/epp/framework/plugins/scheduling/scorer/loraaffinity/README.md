# LoRA Affinity Scorer Plugin

**Type:** `lora-affinity-scorer`

This plugin scores candidate endpoints based on whether a requested LoRA adapter is already loaded (or likely to load quickly) on each model server.

## What it does

For each candidate endpoint, the plugin checks endpoint metrics for the request's `targetModel` and assigns:

- `1.0`: target model is already active on endpoint (`ActiveModels` contains target)
- `0.8`: target model is not active, and either fewer distinct adapters are active or waiting on the endpoint (the union of `ActiveModels` and `WaitingModels`) than `MaxActiveModels`, or the endpoint has not reported its capacity yet (`MaxActiveModels` is `0`)
- `0.6`: target model is waiting (`WaitingModels` contains target), and the endpoint has no capacity by the `0.8` check
- `0.0`: none of the above

The checks run in that order. The `0.8` check counts the adapters in the last reported labels, not the adapters loaded on the GPU. With the default frontend of vLLM v0.36.0, both labels are empty when no adapter has requests, so an endpoint whose slots hold only idle adapters still scores `0.8`. The Rust frontend stops reporting the metric instead, so the endpoint keeps the last adapters it reported and can still count as full.

With the default frontend of vLLM v0.36.0, the `0.6` tier is unreachable. Both its labels hold the same adapters, those with an unfinished request that has produced output, so a target whose unfinished requests have produced no output is in neither and scores `0.0` when the endpoint has no capacity. The tier is reachable with vLLM's Rust frontend, the simulator and other backends.

## Scheduling intent

The scorer returns category `Affinity`, preferring endpoints with higher probability of immediate adapter reuse and lower model-load latency.

## Inputs consumed

The plugin consumes:

- `metrics.ActiveModelsKey` (`map[string]int`)
- `metrics.WaitingModelsKey` (`map[string]int`)

It also relies on the endpoint metric `MaxActiveModels` (vLLM's `max_lora` label) for the `0.8` check.

`MaxActiveModels` is `0` until the model server has reported `max_lora`. In vLLM v0.36.0, the default Python frontend reports it at startup, but the Rust frontend does not publish `vllm:lora_requests_info` before the first request. The scorer treats an endpoint with no report as having unknown capacity and scores it `0.8`, the same as an endpoint with a free slot. Scoring it `0.0` would keep requests away from it, and it would never report.

A model server that never reports `max_lora` at all, for example a frontend that omits the label, keeps scoring `0.8` for adapters it is not running. The scorer cannot tell when such an endpoint is full.

## Configuration

This scorer currently has no runtime parameters.

**Configuration Example:**
```yaml
plugins:
  - type: lora-affinity-scorer
    name: lora-affinity
schedulingProfiles:
  - name: default
    plugins:
      - pluginRef: lora-affinity
        weight: 1
```

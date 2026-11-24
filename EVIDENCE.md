# Evidence: llm-d/llm-d-router #4487 (dedup filter size gauge)

- Worktree: /home/chethan/work/Inference/.pr-fleet/new/llm-d-router-4487, branch fix-4487-dedup-size-gauge, base origin/main c2492b9c, commit d8eb7fc0 (DCO signed-off, not pushed).
- Competing work: issue opened 2026-11-23, no assignee, no comments, no linked/open PR (searched "4487", "dedup", "kvevent memory"). Merged #2824 is an earlier, different leak fix.

## Reproduction
Scratch test (.evidence/repro4487_test.go.txt, not committed): Pool over InMemoryIndex Size=100, 20,000 unique single-block BlockStored events, no removes.
Output: `index Size cap=100, unique stores=20000, dedup entries retained=20000, gauge=20000`. On origin/main no metric exposes the entry count.

## Red -> green
- Red (compile): .evidence/red-compile.txt (undefined metrics.DedupTrackedBlocks).
- Red (behavior, gauge defined but filter unchanged): .evidence/red-behavior.txt, 8/9 subtests fail (drain-to-zero passes trivially).
- Green: `go test -race ./pkg/kvevents/... ./pkg/kvcache/...` -> 542 passed in 7 packages; `go test -race ./pkg/kvcache/metrics/ ./pkg/kvevents/` ok.
- `golangci-lint run ./pkg/kvevents/... ./pkg/kvcache/metrics/...` -> 0 issues; gofmt clean.
- make presubmit targets (git-branch-check go-mod-check format lint lint-security vulncheck verify-boilerplate verify-telemetry): rc=0. verify-review-playbook fails only on two untouched files, same on main.

## External reviews
- agy (Gemini 3.8 Flash (High), plan mode): NO FINDINGS. First attempt with "Gemini 3.8 Pro" failed (model not available); second failed on headless permission denial; third with --dangerously-skip-permissions succeeded. Output: .evidence/agy-review.txt
- opencode (ultrawork prompt): NO FINDINGS. Output: .evidence/opencode-review.txt

## Limitation
Observability only; filter memory remains unbounded. Gauge is process-wide; a Pool discarded without clearing its pods would leave its count in the gauge. I did not audit Pool lifecycles for that case.

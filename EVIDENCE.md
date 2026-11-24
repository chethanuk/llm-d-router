# Evidence: llm-d/llm-d-router#4428

Base: origin/main ecf0c1b7 (fetched 2026-11-23). Branch fix-4428-throttle-trace-export-errors, commit 11ff9609 (SSH-signed, DCO sign-off, not pushed). Diff: docs/discovery.md, telemetry.go, telemetry_test.go.

## Policy gate
- Issue open, needs-triage, no assignee, 0 comments, no linked or competing PR (gh pr list --search 4428: none).
- Merge risk: the issue author (saylee21) wrote "I'd like to work on this" and offered options 1/2/3 for maintainers; no maintainer reply. AGENTS.md asks to discuss substantive changes first. This branch does options 1 and 2. Fork-only PR; the user decides whether to raise it upstream.

## Reproduction
Program: /tmp/claude-1000/-home-chethan-work-Inference/23b8920f-7e02-4c64-be96-e146f772e9c3/scratchpad/repro_main.go (InitTracing via logging.NewLogger, no collector, 4 spans 7s apart), loaded through go -overlay so the tree is untouched. "main" = overlay with Handle reverted (/tmp/claude-1000/-home-chethan-work-Inference/23b8920f-7e02-4c64-be96-e146f772e9c3/scratchpad/skeptic4428/ov_red.json); "fix" = /tmp/claude-1000/-home-chethan-work-Inference/23b8920f-7e02-4c64-be96-e146f772e9c3/scratchpad/ov_after.json.
Env: OTEL_TRACES_SAMPLER=always_on OTEL_EXPORTER_OTLP_TIMEOUT=1000 OTEL_BSP_SCHEDULE_DELAY=1000
- main, 2 runs: 4 ERROR + 4 stacktraces each (run 1: 4x [::1]; run 2: 1x 127.0.0.1, 3x [::1]).
- fix, 5 runs: 2,1,2,1,2 ERROR lines (one per distinct loopback address dialed), 0 repeat lines (run shorter than 5m).
Logs: /tmp/claude-1000/-home-chethan-work-Inference/23b8920f-7e02-4c64-be96-e146f772e9c3/scratchpad/before.log, /tmp/claude-1000/-home-chethan-work-Inference/23b8920f-7e02-4c64-be96-e146f772e9c3/scratchpad/after.log (2-ERROR run), /tmp/claude-1000/-home-chethan-work-Inference/23b8920f-7e02-4c64-be96-e146f772e9c3/scratchpad/after-1.log .. after-3.log

## Red -> green
- Red: Handle reverted via overlay: 4/6 subtests fail on behavior (/tmp/claude-1000/-home-chethan-work-Inference/23b8920f-7e02-4c64-be96-e146f772e9c3/scratchpad/red2.log).
- Green: go test -race -count=1 ./pkg/common/observability/... : 648 passed.
- Test now decodes funcr level/msg: Error lines (no level key, the only kind zap attaches a stack trace to) must carry "trace error occurred"; repeats must be level 2 Info, msg "trace error still occurring", with suppressed=N.

## make presubmit (/tmp/claude-1000/-home-chethan-work-Inference/23b8920f-7e02-4c64-be96-e146f772e9c3/scratchpad/presubmit4428.log)
Run as its individual targets with -k (the signed-commits-check target hardcodes upstream/main; this clone's remote is origin, so scripts/check-commits.sh origin/main was run directly).
- signed-commits-check (origin/main): pass. git-branch-check, go-mod-check, format: pass (tree clean after).
- lint (golangci-lint + typos): 0 issues. First run flagged perfsprint fmt.Sprint in the test; fixed with strconv.Itoa.
- lint-security: 0 issues. vulncheck: 0 affecting. check-latest-tags-strict, verify-boilerplate, verify-telemetry: pass.
- verify-review-playbook: FAILS, pre-existing: identical 2 BUNDLE ERRORs (pkg/epp/framework/common/duration/seconds.go, .../forwardtokens/plugin.go unrouted) on a clean git archive of origin/main.

## External reviews
- agy (gemini-3.8-flash-high, diff inlined, /tmp/claude-1000/-home-chethan-work-Inference/23b8920f-7e02-4c64-be96-e146f772e9c3/scratchpad/agy4428.out): 4 findings.
  1. >32 distinct errors clear the map: by design, listed as limit.
  2. V(2) Info dropped at lower verbosity: rejected, EPP default -v is logging.DEFAULT (2) (logging/options.go:45).
  3. Logging under the mutex: rejected, Handle is called from the batch processor goroutine; serializing it is harmless and keeps counts consistent.
  4. Eviction/concurrency untested: not added; eviction is a documented limit, -race passes.
- opencode ultrawork (9router/gcli/grok-4.5, /tmp/claude-1000/-home-chethan-work-Inference/23b8920f-7e02-4c64-be96-e146f772e9c3/scratchpad/oc4428.out): 15 findings, all rejected as factually wrong (claims races on code that holds h.mu, a nil-map panic the nil check prevents, test failing when it passes and fails red as intended, issues in untouched code).

**What type of PR is this?**

/kind bug

**What this PR does / why we need it**:

EPP turns tracing on by default and exports spans to `localhost:4317`. When nothing listens there, every batch export fails, and `errorHandler.Handle` logged each failure at Error with a stack trace for as long as EPP ran. The file-discovery guide hits this as written.

This implements options 1 and 2 from #4428. `Handle` now logs the first occurrence of each distinct error at Error. Repeats of it are logged at most once every 5 minutes at `V(2).Info`, without a stack trace, as `trace error still occurring` with `suppressed=N`. A new message, or one that has not occurred for 5 minutes, logs at Error right away, so a second outage hours later still shows up at Error. Throttling is per message because on Linux `localhost` resolves to both `127.0.0.1` and `[::1]` and the dial error alternates between them, so tracking only the last message would throttle nothing. The handler remembers up to 32 messages. `docs/discovery.md` adds `--tracing=false` to the EPP command and says when to drop it. I left the `--tracing` default alone (option 3). Happy to change the approach if you'd prefer a different one.

`TestErrorHandlerThrottlesRepeatedErrors` drives the handler with a fake clock and checks the level, message and suppressed count of every line for: first error, repeats inside the window, the repeat after it, the window restarting, an error that stops and comes back, a new error, and alternating loopback errors. Five of the seven cases fail on `main`. `go test -race -count=1 ./pkg/common/observability/...` passes.

I also ran a small program that calls `InitTracing` with no collector and exports four spans. `main` logged 4 Error lines with stack traces. This branch logs each distinct error once at Error, which is two lines on Linux (one per loopback address), or one when every export happens to dial the same address. On this commit, `make -k presubmit` passes except `verify-review-playbook`, which fails the same way on `main` (two unrouted files under `pkg/epp/framework`). `signed-commits-check` hardcodes `upstream/main`, so I ran `scripts/check-commits.sh origin/main` instead, and it passes.

Limits: a repeat logged through `V(2).Info` shows as `severity_text: DEBUG` (see `docs/otel-json-stdout.md`). Once more than 32 distinct messages arrive, the handler forgets them all and each logs at Error once more.

**Which issue(s) this PR fixes**:

Fixes #4428

**Release note** _(write `NONE` if no user-facing change)_:
```release-note
EPP logs a failing trace export at Error once per distinct error, then at most every 5 minutes at verbosity 2 (DEBUG in OTel JSON output) with a count of the repeats. Each failed export no longer logs an Error with a stack trace.
```

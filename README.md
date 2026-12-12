# ReapWindow

ReapWindow is a Linux service for executing bounded synthetic process pipelines and settling their resource use. Each stage starts in its own process group. The service records the direct PID, process exit, Wait resource use, visible Linux process counters, and separate stdout and stderr streams. Run state is observable while the process is active. Local receipts survive application restart.

## Run as a regular Linux user

Go 1.22 or newer and Linux with `/proc` are sufficient. Dependencies are from the Go standard library. Python 3 and curl are useful as HTTP clients.

```sh
export GOTOOLCHAIN=local GOPROXY=off GOSUMDB=off CGO_ENABLED=0
go build -trimpath -o ./reapwindow ./cmd/reapwindow
./reapwindow serve -state ./var/reapwindow -listen 127.0.0.1:7080
```

A port of `0` requests a free loopback port. The service prints its bound URL in a `REAPWINDOW_LISTEN` line. The state directory must be writable by the application user. A lock prevents two writers from opening the same state directory. Set `-parallel` for the number of shared execution slots, `-poll` for the observation interval, and `-preview` for the retained bytes per stream. Stop the service with SIGTERM to close it gracefully.

Submit the example from another terminal.

```sh
base=http://127.0.0.1:7080
curl -fsS "$base/healthz"
curl -fsS -X POST "$base/v1/plan" -H 'Content-Type: application/json' --data-binary @examples/parallel.json
admission=$(curl -fsS -X POST "$base/v1/runs" -H 'Content-Type: application/json' --data-binary @examples/parallel.json)
id=$(printf '%s' "$admission" | python3 -c 'import json,sys; print(json.load(sys.stdin)["id"])')
curl -fsS "$base/v1/runs/$id"
curl -fsS "$base/v1/runs/$id/events?after=0"
curl -fsS "$base/v1/runs/$id/timeline"
curl -fsS "$base/v1/runs/$id/meter"
```

When `durable` becomes true, fetch the receipt and retained output.

```sh
curl -fsS "$base/v1/receipts/$id"
curl -fsS "$base/v1/runs/$id/output/producer/stdout"
curl -fsS "$base/v1/receipts/$id/audit"
curl -fsS "$base/v1/receipts?label=team%3Ddemo&limit=10"
curl -fsS "$base/v1/rollup?group=status"
```

## Specifications and observations

A run contains one to 32 named stages, an optional label map, and an optional per-run parallel limit. Stage keys are unique in a run. `depends_on` expresses successful completion prerequisites. A `consume` or `relay` stage may read its named predecessor's stdout through `input_from`, with the input size and digest reported by the reader. Independent stages may run together. The default failure policy keeps independent work eligible and blocks unsuccessful branches. `failure_mode: "stop"` turns off continued scheduling on a stage failure.

| Recipe | Work performed |
| --- | --- |
| `emit` | Produces reproducible patterned stdout and stderr, with an optional marker. |
| `consume` | Reads stdin and emits an `input:bytes:sha256` observation. |
| `relay` | Copies stdin to stdout and reports its size and digest on stderr. |
| `persist` | Writes and syncs a synthetic file in the stage's private workspace. |

Recipes accept bounded numeric work parameters. `delay_ms` delays direct work, `cpu_ms` burns process CPU, and `chunk_bytes` with `chunk_delay_ms` paces output. `stdout_bytes` and `stderr_bytes` apply to the direct worker. `tail_delay_ms`, `tail_bytes`, `tail_stderr_bytes` and `child_cpu_ms` enable a finite descendant that inherits the two streams. `exit_code` and `ignore_term` are available for controlled lifecycle experiments. `timeout_ms` is a stage setting. Worker inputs do not accept a program, shell text, host paths, or network endpoints.

`/v1/runs/{id}` exposes outcome, observation, charge and capture lines. `/processes` surveys groups belonging to the currently observable run. `POST /sample` collects an immediate sample and includes a sweep receipt. `/timeline` shows direct-process and post-exit periods with overlap. `/meter` shows which fields originated in proc sampling or wait usage. The units differ. Kernel block counts are separate from byte counters, and unavailable readings have an explicit origin. `/events?after=N&wait_ms=250` waits briefly for changes and uses a run-local sequence number.

### Evidence basis for usage

Each reading and charge reports a basis per component: `observed`, `zero`, or `unknown`. `observed` bytes were read from a live proc sample; `zero` is a sampled counter proven to be zero; `unknown` means no sample ever captured the counter. A stage that exits before its first proc sample keeps `unknown` read and write bytes even when the exit rusage recorded kernel blocks, because block counts are a different unit and a zero byte count would misstate the evidence.

CPU always uses the wait rusage, so `cpu_basis` is normally `observed` even for an unsampled stage. A charge with any unknown component sets `complete: false` and lists the component names in `unpriced`; the units for the computable components remain present and can be audited on their own. `total_units` is the sum of the components that *were* priced, never a settled zero for an unpriced one. Run totals aggregate this as `complete`, `unpriced_components` and `unknown_io_readings`.

The same boundary applies to a receipt whether the run ended normally or was canceled. A closed receipt is immutable: later `/sample` calls or read endpoints cannot revise its sealed readings. `/v1/runs/{id}/quote`, `/compare` and the receipt `audit` and `evidence` endpoints report the same basis, so an old-rate re-quote marks affected I/O unpriced instead of claiming a settled zero. The audit stays `ok` while `usage_complete` is false: recording uncertainty is correct evidence, not corruption.

`/output/{stage}/{stream}` serves the retained byte window during execution and from disk after closure. A requested single byte range uses original stream coordinates. It returns 416 when a requested prefix has fallen outside the retained window. Stream length, retained offset, stop metadata and the actual preview are available in the run record. Archived previews have content digests.

| Endpoint | Purpose |
| --- | --- |
| `POST /v1/runs/{id}/cancel` | Request cancellation of the active run. |
| `GET /v1/runs/{id}/checkpoint` | Read the last durable stage checkpoint while it exists. |
| `GET /v1/policy`, `PUT /v1/policy` | Read or replace rates. See `examples/rates.json` for the complete rate object. |
| `GET /v1/runs/{id}/quote?version=1` | Calculate a quote for the record's observed resources without modifying receipt or policy. |
| `GET /v1/balance?scope=all` | Display live, historical and combined views. Supported scopes are live, history and all. |
| `GET /v1/receipts/{id}/compare?with={other}` | Compare two closed runs by stages, streams, observations and use of policy. |
| `GET /v1/receipts/{id}/evidence` | Fingerprint durable receipt bytes and verify archived stream fragments. |
| `GET /v1/ledger/storage?entries=2000` | Inspect the storage budget and per-directory usage. |
| `GET /v1/ledger/export?limit=200` | Export an archived header snapshot as NDJSON. |
| `GET /v1/stats` | Observe started and reaped children, scheduler capacity and sampling work. |

History accepts filters for `name`, `label=key=value`, terminal `status`, and RFC3339 `from` (inclusive) and `before` (exclusive). Receipts sort by finish time then full ID in descending order. Use `offset` and `limit` for pages. Rollups support name, UTC day, status, policy, and label groups.

Ledger v1 uses admissions, progress records, receipts and retained stream previews. The application publishes JSON and artifacts through temporary files, sync and rename. Use a fresh isolated state directory for experiments. The application reads the source repository independently of its state directory, so stopping, rebuilding and restarting preserves the existing ledger when the same state path is supplied.

## Baseline checks

```sh
go test ./...
go build -trimpath -o ./reapwindow ./cmd/reapwindow
python3 -B tests/native.py --binary ./reapwindow
```

# aleph-bench: Supervisor Benchmark Framework Design

Date: 2026-06-19
Status: Approved design, ready for implementation planning
Author: Olivier Desenfans

## Purpose

Measure the performance of basic VM supervisor operations during the aleph-vm
rebuild (agent/supervisor split on `origin/dev`, Rust rewrite to follow) so that
improvements and regressions are visible automatically over time.

The framework must produce results that are **precise** (low run-to-run
variance) and **comparable over time** (stable across months and across the
rewrite), so we can show the performance evolution of specific operations
automatically, on a nightly schedule or on demand for a specific commit/PR.

Scope is the **supervisor service only**. We drive the supervisor's gRPC surface
directly and do not route through the network-agent, removing the agent as a
confound. Agent-side performance is explicitly not a goal today.

## Key decisions

| Decision | Choice | Rationale |
|---|---|---|
| Run environment | Dedicated bare-metal host (pinned, ideally SEV-SNP) | Stable hardware is the precondition for comparable numbers over time. Ephemeral/cloud runners vary run-to-run and often lack nested virt. |
| Harness language | Rust (tonic gRPC client) | Aligns with the coming rewrite, low measurement overhead, single static binary to deploy on the bench host. |
| Measurement model | Scenario-driven runner (custom), not criterion microbenchmarks | The target operations are slow, stateful, end-to-end (seconds, with setup/teardown). Criterion's cheap-idempotent-iteration model fights this. |
| Results storage | Git-committed JSON, separate repo/orphan branch | Versioned, diffable, low-infra, PR-comment friendly. Keeps churn out of the code repo. |
| Trend rendering | Static HTML + charts generated from JSON history | No service to host. |
| Orchestration | Framework owns the full run lifecycle | One command builds + launches the supervisor-under-test at a SHA, runs, tears down, records provenance. Fully reproducible. |
| Code location | New standalone repo `aleph-bench` | Clean separation, own cadence, matches the rewrite direction. Clones aleph-vm + proto to build the client. |
| Contract | `proto/supervisor.proto` only | The proto is the stable boundary. As the implementation is rewritten, the proto holds, so historical results stay comparable. |

## Architecture

The framework is a Rust workspace deployed on the bench host, co-located with the
supervisor so it can reach the local gRPC endpoint and directly probe guest IPv6
addresses.

```
bench-host (pinned bare-metal, KVM + SEV-SNP)
└── aleph-bench (Rust workspace)
    ├── orchestrator   – owns a run: checkout+build supervisor@SHA, stabilize host,
    │                     launch, health-wait, run scenarios, teardown, write result
    ├── harness        – scenario engine: repetitions, warmup, milestone timing,
    │                     robust stats, baseline isolation between reps
    ├── client         – generated tonic stubs from proto/supervisor.proto (the
    │                     stable contract; insulates benches from internals)
    ├── probes         – guest reachability checks (TCP/IPv6 connect, SSH banner,
    │                     HTTP GET) used as scenario milestones
    ├── scenarios/     – one module per benchmark; each declares setup/run/teardown
    └── report         – consumes the JSON history, emits static HTML + charts and
                         a PR-comment regression summary
```

Boundaries:

- **The proto is the contract.** Benches call `supervisor.proto` RPCs only, never
  internal APIs. `client` is generated and tracks the proto automatically.
  `scenarios` are hand-written and are where benchmark effort goes.
- **Supervisor-only scope.** The harness talks to the supervisor gRPC endpoint, not
  the agent.

## Measurement model

A **scenario** is a unit with four parts:

```
Scenario {
  name            // stable id, e.g. "microvm_cold_hot" (becomes the metric key)
  setup()         // per-repetition prep NOT counted in the metric
  run() -> Milestones   // the measured body; records named timestamps
  teardown()      // always runs, even on failure (DeleteVm, free resources)
}
```

### Milestones, not a single stopwatch

`run()` emits an ordered set of named timestamps, so one scenario yields several
metrics from a single execution. Example for an instance create:

```
t0 submit → t1 CreateVm-returns → t2 boot-complete-event → t3 ipv6-reachable → t4 ssh-banner
```

We record both absolute durations (`t0→t4` total) and inter-milestone deltas
(`t1→t2` boot, `t3→t4` ssh handshake). This makes "time to SSH" and "VM creation
time" fall out of the same run, and lets a regression be localized to a phase.

**Cold vs hot** is a scenario shape, not special infrastructure: do one invocation
right after create (cold milestone) then K more on the warm VM (hot milestones),
reported as separate metrics.

### Methodology for precision and comparability

- **Repetitions:** N runs per scenario (configurable; more for fast ops, fewer for
  slow creates). Report **median, p90, p99, MAD** as the headline. Never bare mean:
  VM ops have fat right tails.
- **Warmup:** W discarded reps before measured ones, recorded in the result.
- **Isolation between reps:** full teardown plus a baseline settle-check (no leftover
  VMs, tap devices, cgroups) before the next rep. A scenario that cannot return to
  baseline fails loudly rather than polluting the next rep.
- **Environment capture:** every run records a host fingerprint (see below), so a
  drifted environment is detectable, not silently incomparable.
- **Failure handling:** a rep that errors is recorded with its error and excluded
  from stats. If the failure rate exceeds a threshold, the scenario is marked
  `invalid`, so a half-broken supervisor cannot look fast.

### Regression detection

A metric is flagged as a regression when its delta versus baseline exceeds
`max(percentage, k·MAD)`. The MAD gate prevents noise from raising false alarms.

## Host stabilization (benchkit-inspired)

Inspired by open-s4c/benchkit's `predictable` module. The orchestrator runs a
**stabilization preflight** before any scenario, and records every knob's actual
value in the result. The preflight is **fail-closed**: if it cannot reach the
target host state, the run aborts with a clear message rather than producing
incomparable numbers.

Adopted from benchkit:

- **Lock CPU frequency to a fixed value** (`userspace` governor pinned to a specific
  sub-turbo MHz via `cpupower`), not merely the `performance` governor. A fixed
  frequency below the thermal ceiling removes thermal-throttling variance entirely,
  so early and late reps run at the same clock. This is the largest single lever for
  reducing fat tails on long VM-create runs.
- **`isolcpus` plus pinning.** Verify benchmark cores are isolated at boot, and pin
  the supervisor-under-test and its QEMU/Firecracker children to those cores via
  cgroup/taskset, leaving harness and OS noise on other cores.
- **Stop `irqbalance`** and pin IRQs away from isolated cores.
- **Disable NUMA auto-balancing** (`kernel.numa_balancing=0`).
- **Raise `watchdog_thresh`** to avoid soft-lockup false positives on long blocking
  ops.

Added for the VM-centric case (not covered by benchkit):

- **Transparent hugepages** set to a fixed policy, recorded (THP churn affects guest
  memory allocation timing).
- **Deterministic page-cache handling** between reps, so "cold" means the same thing
  every time (rootfs/kernel image cache state is a large confound for VM-create and
  microVM-cold metrics).
- **SMT and turbo state** recorded and asserted consistent.

## Run lifecycle and orchestration

One run is a single command (`aleph-bench run --sha <ref> [--scenarios ...]`),
suitable for nightly cron or manual PR dispatch. Any failure aborts the run with a
non-zero exit and a partial result marked `invalid`: a broken build must never
masquerade as a fast one.

```
1. Resolve      – resolve <ref> to a full SHA; capture branch, parent, commit metadata
2. Build        – checkout supervisor@SHA in a clean git worktree; build; abort on
                  build failure (recorded as build_failed)
3. Stabilize    – run the stabilization preflight; abort if host can't reach target
4. Launch       – start supervisor (pinned to isolated cores) + deps; capture logs
5. Health-wait  – poll Health RPC until ready or timeout
6. Run scenarios– for each selected scenario: warmup reps, measured reps, teardown,
                  baseline settle-check between reps
7. Teardown     – stop supervisor, reap stray VMs/taps/cgroups, verify host baseline
8. Record       – write one JSON result file (all scenarios + env fingerprint + SHA)
9. Publish      – append to results history + regenerate report
```

Design points:

- **Clean worktree per run.** Build from a fresh `git worktree` at the SHA so the
  bench host's checkout state never leaks into results, and concurrent manual runs
  do not collide.
- **One launch per run.** Scenarios share one supervisor process within a run
  (faster, realistic), guarded by the baseline settle-check between reps. The
  stricter relaunch-per-scenario alternative is deferred.
- **Process isolation.** The supervisor runs as a child the orchestrator owns. On
  teardown, crash, or timeout it is killed and the host is swept back to baseline. A
  run that cannot restore baseline is marked `invalid`.
- **Selectable scope.** `--scenarios` lets a PR run a subset; nightly runs the full
  suite. Confidential scenarios auto-skip (recorded as `skipped`, not failed) when
  SEV-SNP is unavailable.
- **Timeouts everywhere.** Every RPC and probe has a deadline; a hung create becomes
  a recorded timeout failure, not a wedged run.
- **Provenance.** SHA, parent SHA, branch, build flags, and toolchain versions go
  into the result so a number is always traceable to exactly what produced it.

## Result schema

One JSON file per run, committed to a results history (separate repo or orphan
branch). The schema is versioned and deliberately flat for easy diffing and
querying.

```jsonc
{
  "schema_version": 1,
  "run": {
    "id": "2026-06-19T02:00:00Z-9a3f1c2",
    "started_at": "2026-06-19T02:00:00Z",
    "sha": "9a3f1c2", "parent_sha": "...", "branch": "dev",
    "trigger": "nightly"            // | "manual" | "pr:1234"
  },
  "host": {                          // stabilization fingerprint (drift detector)
    "cpu_model": "AMD EPYC ...", "cores": 64, "kernel": "7.0.0-22",
    "governor": "userspace", "locked_mhz": 2400, "smt": "off", "turbo": "off",
    "sev_snp": true, "isolcpus": "8-15", "numa_balancing": false,
    "thp": "madvise", "free_ram_gb": 480
  },
  "scenarios": [
    {
      "name": "microvm_cold_hot",
      "status": "ok",               // ok | failed | skipped | invalid
      "reps": 5, "warmup": 2, "failures": 0,
      "metrics": [
        { "name": "create",             "unit": "ms", "median": 850, "p90": 910, "p99": 980, "mad": 22, "min": 820 },
        { "name": "cold_first_response","unit": "ms", "median": 1200, "p90": 1310, "p99": 1450, "mad": 40, "min": 1150 },
        { "name": "hot_response",       "unit": "ms", "median": 8, "p90": 11, "p99": 19, "mad": 1, "min": 7 }
      ]
    }
  ]
}
```

**Metric identity = `scenario.name` + `metric.name`.** That tuple is the stable key
a trend is plotted against across the whole history. Renaming a scenario starts a
new series intentionally: a changed definition is not comparable to the old one.

## Reporting

The `report` component reads the full JSON history and emits:

- A **static HTML dashboard** (committed, served via GitHub Pages or viewed raw):
  one chart per metric over time, x-axis = commit/date, with host-fingerprint
  changes drawn as vertical annotations so a hardware/config change is never
  mistaken for a perf change.
- A **PR-comment summary**: for a `pr:*` run, compare each metric against the
  baseline (latest `dev` nightly) and render a table of deltas with a regression
  flag using the `max(percentage, k·MAD)` rule.
- **No silent gaps:** skipped, failed, and invalid scenarios are rendered
  explicitly, so a metric that quietly stopped running is visible, not just absent.

## Initial scenario set (v1)

Start minimal. The value of the framework is that adding scenarios later is just a
new module against the same engine and schema.

| Scenario | RPCs driven | Metrics |
|---|---|---|
| `health_baseline` | `Health` ×N | `rpc_latency`: sanity floor and harness-overhead calibration |
| `microvm_cold_hot` | `CreateVm` / `RunProgramCode` ×K | `create`, `cold_first_response`, `hot_response` |

`health_baseline` is the cheapest RPC, so its latency is the harness-overhead
calibration: a subtractable floor for interpreting expensive scenarios.

`microvm_cold_hot` creates a Firecracker microVM, measures the cold first
invocation, then K hot invocations on the warm VM, reported as separate metrics.

## Future scenarios (designed, not built in v1)

All expressible in the same model. Listed so the schema and engine accommodate them
from day one:

- `create_qemu_instance` (`total`, `boot`, `ipv6_reachable`, `ssh_banner`)
- `stop_start_cycle`, `delete_instance`
- `confidential_setup` (SEV only): `CreateVm` → `InitializeConfidential` →
  `GetMeasurement` → `InjectSecret`
- Firecracker-vs-QEMU comparisons via `CreateVm` backend parameterization (same
  metric, two series, one chart)
- Live migration, snapshots/backup throughput, port-forward latency, concurrent
  load/throughput (N VMs in parallel), GPU passthrough

## Open items for the implementation plan

- Exact `cpupower` lock frequency and `isolcpus` core range for the specific bench
  host.
- Results repo vs orphan branch, and the publish/commit mechanism.
- Default reps/warmup per scenario class.
- Regression thresholds (`percentage`, `k`).
- How the orchestrator builds and launches the supervisor at a SHA (build command,
  required runtime deps, health endpoint wiring) against the current `origin/dev`
  packaging.

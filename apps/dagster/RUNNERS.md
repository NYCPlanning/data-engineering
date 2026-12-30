# Runners

Where Dagster runs execute, and how. A proposal: the options, what each costs and fixes, and
what we'd build first. Once decided, the chosen design moves into SPEC.md's Runners section and
the options stay here as the record.

Azure facts marked *(unverified)* come from Microsoft's docs or from memory, not from our
environment; check them before building on them.

## Today

- `de-dagster` (webserver + daemon) and `de-dagster-runner`, one Container App on the
  Consumption profile: 4 CPU / 8 GiB, ~20 GB disk with ~7 GB free, min 1 / max 1 replica.
- The runner is the code server for the `data-engineering` location, and with the default run
  launcher every run is a subprocess of it, each op a subprocess of that (multiprocess executor).
- The daemon's queue (QueuedRunCoordinator) starts at most 2 runs at once, one per `product` or
  `template` tag, one per pool.
- Op outputs (the default `fs_io_manager`), each run's lifecycle dir, the input cache (3 GiB) and
  captured stdout/stderr are on the runner's disk.
- Images are built per git ref and deployed by digest (`az containerapp update --image
  ...@sha256:`); a deploy replaces the runner's container.
- Blob through the versitygw gateway; Dagster's instance, the catalog and the build engine on the
  Postgres flexible server; no outbound internet from the environment.

## What real runs taught us

- One run running out of memory kills the runner, and every run on it.
- Cycling the runner (any deploy) kills running runs and wipes their disk, so re-executing from
  the failed op dies with it. The killed runs stay "Started" until cancelled by hand.
- Disk is shared: ~7 GB free for every run at once. CSCL pulls ~3 GB of inputs; Green Fast Track
  builds a multi-GB DuckDB.
- Resource caps are set per product, ad hoc, through recipe env (`DUCKDB_MEMORY_LIMIT`,
  `DUCKDB_THREADS`), sized to share a box with one other run.
- Captured logs are on the runner's disk, so the webserver can't show them.
- Builds take 9 to 66 minutes, so a few minutes of start-up is fine for a build; not for the
  many small runs (ingest, distribute, catalog, migrations).
- Some sources need on-prem or desktop access (ArcGIS).

Dagster facts that matter here (dagster 1.13.31):

- A run launcher implements `launch_run` and `terminate`, and optionally
  `check_run_worker_health` and `resume_run`. Run monitoring can only tell a run's worker died
  when the launcher implements the health check. The default launcher doesn't: turning on
  `run_monitoring` wouldn't mark runs killed by a deploy as failed (`max_runtime_seconds` would,
  eventually).
- `run_retries` relaunches a failed run, from the failed step by default.
  `retry_on_asset_or_op_failure: false` retries only runs whose worker crashed.
- Re-executing from failure loads the parent run's op outputs through its IO manager. With the
  default `fs_io_manager` they're on the disk of the machine that ran it.
- A run worker writes its events straight to the instance's Postgres. A machine that can't
  reach Postgres can't run a run worker; it can only run a step that reports back through Pipes.
- A compute log manager decides where captured stdout/stderr go. Dagster ships local, S3
  (`dagster-aws`), Azure Blob (`dagster-azure`) and GCS ones; `CloudStorageComputeLogManager` is
  the base for writing our own.

## Goals

- One run's failure (memory, disk, a crash) never takes another run with it.
- Deploying code never kills a running run.
- Any run can be re-executed from its failed op, whatever happened to the machine it ran on.
- Each run gets the disk and memory its product needs, declared once per product.
- The webserver shows every run's logs.
- Idle costs close to nothing; a busy day runs more than 2 builds at once.
- A run records the image (git SHA) it ran, and could run a branch's image.
- A step that needs on-prem access can run there (later).

## Non-goals

- Dagster+ or its hybrid agents (OSS only).
- Kubernetes (AKS).
- GPUs.
- Desktop fleet management.
- Platform-specific Dagster packages (`dagster-aws`, `dagster-azure`) where a small class on dcpy
  does the job; see open questions for compute logs.

## Requirements

- **Isolation**: a run's memory and disk are its own; when it runs out, only it fails, and the
  daemon marks it failed with the reason.
- **Durable hand-off**: everything a later op or a re-execution reads is in blob or Postgres, never
  only on a runner's disk. Op outputs go through an IO manager on blob (via a dcpy connector); a
  stage pulls its inputs from the stores (SPEC: "Stages always pull"), so the run dir is a cache,
  not the channel. The build engine is already outside the runner.
- **Lost runs fail on their own**: a run whose worker is gone is marked failed within minutes,
  and optionally retried from the failed op.
- **Sizing per product**: the recipe declares a size (below); the runner gets that size, and the
  tools' caps (`DUCKDB_MEMORY_LIMIT`, `DUCKDB_THREADS`) follow from it in one place, not per
  recipe.
- **Logs off the runner**: captured stdout/stderr upload to blob while the run runs (every ~30 s)
  and dcpy's loggers go to the event log (`python_logs`).
- **Code by digest**: a run's container runs the same image digest as the code server that
  planned it, recorded on the run. Deploying a new digest affects only runs started after.
- **Queue stays in Dagster**: QueuedRunCoordinator, tag limits and pools as today.
  `max_concurrent_runs` becomes a cost cap, not a box's capacity.
- **No new channels**: Azure runners reach Postgres and the gateway as the runner does today.
  Nothing off the VNet touches Postgres or blob.

### Sizes

A recipe (or ingest template) names a size; the launch request may raise it.

| Size | CPU / memory | Disk | For |
|---|---|---|---|
| `small` | 1 / 2 GiB | what the profile gives | ingest, distribute, catalog, migrations |
| `standard` | 4 / 8 GiB | 8 GiB *(unverified: the Consumption cap)* | most builds |
| `large` | more than Consumption gives | 20+ GiB | GFT, CSCL if they don't fit `standard` |

Consumption tops out at 4 CPU / 8 GiB per replica. A replica's local writes, the container's
writable layer and any EmptyDir (ephemeral) volume together, get one budget that follows vCPU: 1,
2, 4, then 8 GiB above 1 vCPU, whatever the workload profile
([storage mounts](https://learn.microsoft.com/en-us/azure/container-apps/storage-mounts)). An
ephemeral volume is the right home for a job's scratch (fresh per execution, wiped after) but adds
no space. `large` needs an Azure Files mount for scratch, or a Dedicated profile if it turns out
to allow more *(untried here)*.

## Options

### A. Status quo, bigger box

The runner moves to a Dedicated workload profile (e.g. E8 or E16) and `max_concurrent_runs` goes
up.

- Fixes: more memory and disk to share, more runs at once.
- Doesn't fix: one OOM still kills everything; deploys still kill runs; logs; re-execution.
- Cost: a Dedicated profile is billed per node while it's up, so idle isn't free *(unverified
  pricing)*. No code.
- Mitigations that apply here and to every option below are phase 0 (see Phasing).

### B. One Container Apps Job execution per run (custom run launcher)

A run launcher starts one job execution per run, from the run's image digest, sized by the run's
size tag, running `dagster api execute_run`. The code server stays a small app and runs nothing.

- `launch_run`: start an execution of `de-dagster-run` with a template override (image digest,
  CPU/memory, the run id). `terminate`: stop the execution. `check_run_worker_health`: read the
  execution's status, so run monitoring marks dead runs failed (OOM, eviction, timeout).
  `resume_run`: not needed; `run_retries` from failure covers it once hand-off is durable.
- One job definition; the size goes in the override. `replicaRetryLimit 0`: Dagster retries, not
  ACA, so a run never executes twice. `replicaTimeout` per size as the hard ceiling.
- Fixes: isolation (a container per run), deploys (an execution keeps the image it started with
  *(unverified that updating the job leaves running executions alone)*), per-run disk and memory,
  lost runs detected, a branch's image per run.
- Doesn't fix by itself: logs and re-execution (the container's disk is gone when it exits); needs
  phase 0's blob IO manager and compute logs.
- Costs:
  - The daemon needs an identity allowed to start, stop and read executions of one job. We don't
    have one. Whoever can start a job with an override can read its secrets, so scope it to that
    one job *(unverified: the role's exact actions)*.
  - Cold start: pulling a 5.4 GB image per execution *(unverified: time, and whether
    Consumption nodes cache it)*. Fine for builds; for small runs, keep them on the code server
    (below).
  - The shared input cache goes: each run pulls its inputs from the gateway. Within a run, stages
    share a container, so the connectors' cache still works.
  - More Postgres connections: each execution opens Dagster's and the build engine's *(check the
    flexible server's connection limit)*.
  - Code: a launcher of ~200 lines over the Azure REST API (`requests` with the managed identity's
    token, or `azure-mgmt-appcontainers`).

#### B2. Same, started by a scale rule instead of an identity

An event-triggered job with a KEDA scale rule (the `postgresql` scaler, or `metrics-api` against
an endpoint we serve) starts executions while launches are waiting; each execution claims one run
and executes it. The launcher only records the launch.

- Fixes the same as B, without an Azure identity: KEDA reads Postgres with a connection-string
  secret.
- Costs: a claim table and claim code, which must never hand one run to two executions (one
  guarded `UPDATE ... SKIP LOCKED`, tested under concurrency); no per-run override, so one job per size and a fixed image
  per job (no per-run branch images); stopping a run means the execution polls for cancellation;
  the health check reads a heartbeat we write. Polling adds ~30 s before a start *(unverified:
  KEDA scalers on ACA jobs in our environment)*.

### C. A Container Apps Job per step, through Pipes

Runs stay on the code server; each heavy op starts a job execution and waits, the step reporting
logs and materializations through Dagster Pipes (context and messages through the gateway). This
is what the `ar-dagster-runners` branch built (broker, Pipes relay).

- Fixes: isolation per step; per-step sizing; the same mechanism reaches on-prem machines (E).
- Doesn't fix: deploys still kill the orchestrating run worker on the code server, and with it
  the wait on the step (Pipes can't reattach without a launcher that resumes runs).
- Costs: the most code (a PipesClient, a message reader over our connectors, start or claim like
  B or B2); every op becomes a remote command; two places to read a run's logs. Our ops are one
  lifecycle call each, so remote steps fit, but a whole run per container already isolates
  builds, which are one product each.

### D. A runner pool scaled by queue length

The runner app scales from 1 to N replicas on queued plus running runs (an HTTP or `metrics-api`
scale rule on the app).

- Fixes: more runs at once without an identity.
- Doesn't fix: runs still share a replica (OOM blast radius); deploys still kill every run.
- Costs: scale-in kills a replica's running runs, since ACA doesn't know which replica is busy;
  the daemon reaches the code server through one TCP ingress, so which replica takes a launch,
  and whether its run stays there, is up to the load balancer *(unverified)*;
  `max_concurrent_runs` is global, so it must track replicas. Little code, most of the risk.

### E. Desktop and on-prem workers

A machine on citynet runs steps that need on-prem access. IT doesn't allow it to touch blob, and
it can't reach Postgres, so it can't run a run worker: it runs one step through Pipes, talking to
an HTTP relay inside the environment (the branch's broker).

- Fixes: ArcGIS and other on-prem sources.
- Costs: the relay (queue, leases, artifact transfer through it), a worker install on each
  machine, someone to keep the machines up. Only worth it for a real step that needs it.

### Summary

| | One OOM, one run | Deploys keep runs | Re-execute after loss | Per-run disk | Logs in UI | Idle cost | Needs |
|---|---|---|---|---|---|---|---|
| A. Bigger box | no | no | phase 0 | no | phase 0 | always-on node | nothing |
| B. Job per run | yes | yes | phase 0 | yes | phase 0 | ~0 | an identity |
| B2. Job per run, scaled | yes | yes | phase 0 | yes | phase 0 | ~0 | claim code |
| C. Job per step, Pipes | per step | no | phase 0 | yes | split | ~0 | most code |
| D. Scaled pool | no | no | phase 0 | no | phase 0 | 1 replica | scale-in story |
| E. Desktops | n/a | n/a | n/a | n/a | via Pipes | machines | relay |

## Recommendation

B, one job execution per run, with a launcher that routes by size: `small` runs stay subprocesses
of the code server (the default launcher, wrapped), `standard` and `large` runs get their own job
execution. B2 if we can't get the identity. Phase 0 first: it fixes logs, lost runs and
re-execution on today's runner, and B needs all of it anyway.

### Run state and re-execution
- Op outputs go through an IO manager on blob (a dcpy connector to the builds bucket,
  `dagster-io/{run id}/...`, swept with builds after 90 days). Outputs are small: locations and
  receipts.
- Every stage pulls its inputs from the stores, so a re-execution in a new container finds them.
  The run dir is scratch; it goes with the container, and the `lifecycle_run_dirs` sensor and
  `DAGSTER_RUN_DIR_KEEP_FAILED_SECONDS` go with phase 1.
- `run_retries` on, `retry_on_asset_or_op_failure: false`, max 1: a run whose worker died is
  retried once from the failed op; a run whose op failed isn't.
- The launcher's health check reads the execution's status; run monitoring marks the run failed
  with the execution's exit reason.

### Logs
- A compute log manager writing through a dcpy connector to the builds bucket
  (`dagster-compute-logs/`), uploading partial logs every 30 s, so a running transform shows
  progress. Captured logs then outlive the container.
- `python_logs` sends dcpy's loggers to the event log.

### Input caching
- Within a run, the connectors' cache (one container, all stages).
- Across runs, none in phase 1: each run pulls its inputs through the gateway. Measure CSCL's
  ~3 GB pull; if pulls dominate, an Azure Files share mounted as the input cache, written by
  download-then-rename *(unverified: Files performance from Consumption)*.

### Code refs and images
- The deploy puts the image digest in the code server's env; the launcher starts the execution with that
  digest and tags the run with it and its git SHA.
- Deploying updates the code server and the job's default image; running executions keep theirs.
- Later (SPEC Product builds > Later): a run from a branch is a run with another digest. The asset
  graph is still the deployed code server's; a branch changes what an op does, not which ops
  exist.

### Resource sizing per product
- The recipe's `runner.size` (`small`, `standard`, `large`), defaulting to `standard` for builds
  and `small` for everything else, becomes the run's `dagster/size` tag.
- The size sets the container's CPU and memory, and the env the tools read: `DUCKDB_MEMORY_LIMIT`
  at ~60% of memory, `DUCKDB_THREADS` at the CPU count. Recipes stop setting them.

### Failure isolation
- A run's container is its blast radius: an OOM or full disk ends that execution, the health
  check sees it, the run fails, other runs carry on.
- `small` runs on the code server still share it, but they're small; a code server OOM kills
  only small runs, and phase 0's sweep fails them (only runs it launched as subprocesses, never a
  job execution's).

## Phasing

### Phase 0: today's runner, no new Azure resources
- Blob IO manager; stages restartable from the stores alone.
- Compute logs to blob; `python_logs` for dcpy.
- On start, the runner fails every run still "Started" on its location: with one replica, none of
  them can be alive. Then `run_retries` retries them from the failed op.
- `runner.size` in recipes, driving the DuckDB caps (and nothing else yet).
- Fixes: stuck runs, re-execution after a deploy, logs, ad hoc caps. Not isolation.

### Phase 1: a job per run
- A `de-dagster-run` job (manual trigger), the routing launcher, health check, sizes `small` and
  `standard`.
- The code server shrinks (e.g. 1 CPU / 2 GiB); `max_concurrent_runs` goes to a cost cap (e.g. 6).
- Pass: two builds at once, one killed by memory, the other finishes; a deploy mid-build doesn't
  touch it; a run killed mid-transform re-executes from transform in a new container; logs of a
  finished run readable in the UI.
- Stack test: the compose stack can't run ACA jobs, so the launcher has a local backend (a
  container per run through the Docker socket, or a subprocess) behind the same interface, and
  the stack tests the hand-off, logs and retries through it.

### Phase 2: big products
- `large` for products that don't fit `standard`: a Dedicated profile in the environment, or an
  Azure Files scratch mount, decided by measuring GFT and CSCL in phase 1.
- An input cache share, if phase 1's pulls are slow.

### Phase 3: on-prem steps
- E for the first step that needs it, through Pipes and a relay. The branch's broker is the
  reference, not the starting point.

### Not doing
- A (pays always-on for little), C as the general model (code without fixing deploys), D (scale-in
  kills runs).

## Open questions

1. Can the Azure admins give `de-dagster` a managed identity allowed to start, stop and read
   executions of one job? If not, B2.
2. Compute logs: `dagster-aws`'s S3 compute log manager pointed at the gateway (no code, but a
   platform package), or our own on a dcpy connector (~150 lines)?
3. Which runs stay on the code server: all `small` (ingest, distribute, catalog, migrations,
   app_db), or everything in jobs once cold start is measured?
4. GFT and CSCL fit `standard` (4 CPU / 8 GiB / 8 GiB disk) alone, as measured on the shared
   runner (CSCL 26d: 33 min, once big inputs stay out of the cache). Is that enough margin, or do
   they get an Azure Files scratch mount anyway? The mount needs a private endpoint for the
   storage account's `file` subresource.
5. Automatic retry of runs whose worker died (once, from failure), or always by hand?
6. The cost cap: how many job executions at once?
7. Branch runs in phase 1 (a digest per run), or later?
8. The region: resources are named `e2` (East US 2) but an earlier decision said US West 2. Only
   matters for which profiles exist.

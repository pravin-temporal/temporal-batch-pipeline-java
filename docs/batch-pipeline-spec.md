# Keyed Batch Pipeline on Temporal — Implementation Spec (Java SDK)

> **Tags:** assumptions are **[A#]**; requirements this design places on downstream services are **[C#]**; the pipeline's own requirements are **[FR#]** / **[NFR#]**. References like "§7.4" are sections; "pitfall 11.1" is item 1 of section 11.

---

## 1. Problem and pattern

### 1.1 The problem
Many enterprise batch jobs are monolithic and all-or-nothing. A typical example: for every partition (an account, a tenant, a store) and every item (usually a date) in a range, call a service that produces raw data, then call a second service that transforms it for export. Today such a job:
- runs as one long process with little visibility while it runs;
- cannot recover from a failed state: one bad unit means rerunning everything;
- runs its stages strictly in sequence, so stage 2 waits for the slowest stage-1 unit;
- is triggered by an external scheduler (Control-M, Autosys, cron) that only sees "running" or "exit code".

### 1.2 The target shape
- Break the batch into **keyed units of work**: `partition × item`.
- Each unit flows through two downstream stages, **Extract** then **Transform**. Both are async jobs on external services that own the business logic. Temporal only orchestrates.
- **Per-unit pipelining:** a unit's Transform job starts as soon as its own Extract job succeeds, not when the whole batch has finished extracting.
- **Failure isolation:** a failed unit is retried on its own, from the stage that failed.
- **Operator in the loop:** when automatic retries are exhausted, a failure policy decides; an operator can retry, skip or abort.
- **Scheduler hand-off:** the external scheduler drives the batch through a small CLI with meaningful exit codes. Reruns never duplicate work.
- **SLA tracking** and live progress through search attributes and a Query.

### 1.3 Scheduler semantics (the release gate)
Many enterprises chain batch jobs in their scheduler, and this design supports that model directly:
- **`start` job:** considered done once every unit's Extract job has been **submitted**, not finished [A1].
- **`release` job:** triggered by the scheduler after `start` succeeds. It releases the Transform stage. Each unit's Transform then waits only for **its own** Extract job, so the two stages still form a per-unit pipeline.
- Callers that don't need the two-job hand-off use `cli run`, which starts (or attaches to) the batch, releases it and waits for the result. Callers that start the workflow without the CLI (a Temporal Schedule, another workflow, the UI) set `RunOptions.autoRelease = true` instead.

### 1.4 Why Temporal (and not the usual alternatives)
Java teams rebuilding a batch job like this usually consider the options below. The pattern needs four things: **durable per-unit state**, **waiting on external jobs** for seconds to minutes, **targeted recovery** of individual units, and **human decisions mid-batch**.

| Option | Where it falls short for this pattern | What Temporal provides instead |
|---|---|---|
| **Monolithic job** (today's shape) | All-or-nothing: one failed unit reruns the batch. Stages run strictly in sequence. Little visibility while it runs. | Per-unit state and retry from the failed stage; per-unit pipelining across stages; live progress via Query and search attributes. |
| **Spring Batch** | Built for chunked data processing inside one JVM. Restart works at step/chunk granularity from a job-repository database. Waiting on thousands of external async jobs means hand-written polling and state tables. No built-in way for an operator to send a typed decision to a running job. | Workflow code that waits on external jobs as ordinary code (long-poll activities, timers); restarts resume exactly where they stopped on any worker; operator actions are validated Updates. |
| **Queue + database state** (a home-grown orchestrator on a message broker) | Every concern is hand-built: per-unit state machine tables, retry and backoff, deduplication, timeouts, the hand-off between stages, operator tooling, visibility. Correctness under worker crashes is the team's problem. | Durable execution: state, timers, retries and the message/state consistency are provided by the platform. The team writes the state machine as plain Java. |
| **DAG scheduler** (e.g. Airflow) | Task-level DAGs with a static shape; fanning out to thousands of dynamic units and pipelining per unit is awkward. Python-centric. | Dynamic fan-out to child workflows, per-unit pipelines and event-driven waits in Java, with replay-tested code changes. |

The perf harness (section 10.3) makes the claims against the monolithic shape measurable. It runs the same workload through a minimal legacy-style runner and through the Temporal pipeline, then compares end-to-end time and recovery cost.

---

## 2. Downstream contract and assumptions

### 2.1 Downstream contract (what the pattern requires of each service)
The pattern relies on these properties. The mocks implement all of them. Before adopting the pattern against a real service, confirm each one.

| ID | Requirement |
|---|---|
| C1 | **Async jobs.** Submit returns a **job id** quickly; job status (`QUEUED`, `RUNNING`, `SUCCEEDED`, `FAILED`) can be polled. |
| C2 | **Idempotent per unit key.** A duplicate submit returns **HTTP 409** `{existingJobId, existingStatus}` while the latest job for the key is `QUEUED`, `RUNNING` or `SUCCEEDED`. A new submit is accepted (new job id) only if the latest job `FAILED`. |
| C3 | **Latest successful job wins.** `GET /jobs?unitKey=…&status=SUCCEEDED&latest=true` returns the latest successful job for a key. Downstream consumers read that job's output. |
| C4 | **Bulk status.** `POST /jobs/status {jobIds}` returns many statuses in one call. Without it, the poll activity falls back to per-job GETs. |
| C5 | **Stuck-job timeout.** The service eventually marks a job that never finishes as `FAILED`. Until it does, a resubmit is rejected (C2). |
| C6 | **Transform is per unit and names its input.** A Transform submit carries `sourceJobId` = the latest successful Extract job for the key, and is rejected with **422** if it isn't (C3). Same duplicate semantics as C2. |
| C7 | **Services queue work internally.** Their compute capacity (pods × threads) sets throughput. Submit and status APIs are light and absorb hundreds of requests per second. |

### 2.2 Assumptions

| ID | Assumption |
|---|---|
| A1 | **Scheduler semantics:** `start` is done once every unit is **submitted**; `release` is a separate, later job (section 1.3). |
| A2 | **SLA:** configurable; default **10 minutes** from `start` to the last unit finishing Transform. It includes the scheduler's hand-off gap between `start` and `release`. |
| A3 | Each downstream job (Extract or Transform) completes in **≤ ~2 s**. |
| A4 | **Illustrative volume:** 500 partitions × 40 items × 50 records = 20,000 units ≈ 1M records. The perf harness runs other shapes too. |
| A5 | **Planning:** a partition group expands to partitions through the catalog service. The sample planner expands `[startDate, endDate]` to business days (Mon–Fri) as item keys. `params` are passed through to the downstream services untouched. |
| A6 | Units **rejected at submission** (permanent 4xx) don't block `start`: it still reports success, with a warning exit code. Rejected units count as failed and go through the failure policy at batch end. |
| A7 | Default **failure policy** = `WAIT_FOR_OPERATOR`. |
| A8 | **Partition count ≤ 1,000** per batch in the main design. Larger batches need an extra slice level (section 10.2). |
| A9 | Targets the local dev server and **Temporal Cloud** (API key auth; namespace `<ns>.<accountId>`). |
| A10 | **No payload encryption.** Payloads carry ids and counts only. |
| A11 | **Observability is out of scope:** SLF4J, the Temporal UI, search attributes and the progress Query only. |
| A12 | **Legacy baseline:** the legacy runner (section 10.3) is a fair model of the monolithic shape, not a straw man. |

---

## 3. Scope

**In scope:** the per-unit pipeline, CLI, failure handling, operator actions, visibility, SLA tracking, mocks, perf harness and tests, on the dev server and Temporal Cloud.

**Out of scope:** metrics, dashboards and alerting (A11); payload encryption (A10); business logic inside the downstream services; deployment manifests.

---

## 4. Requirements

### 4.1 Functional

| ID | Requirement |
|---|---|
| FR1 | Accept a batch request: batch id, business (as-of) date, partition group, item range, pass-through params, run options. |
| FR2 | Expand the partition group to partitions and the range to item keys (A5). |
| FR3 | Submit one Extract job per unit (partition + item). Submission is parallel within limits. |
| FR4 | Report `start` complete as soon as every unit is **submitted** (A1), with a warning if any submission was permanently rejected (A6). |
| FR5 | After `release`, submit each unit's Transform job **as soon as its own Extract job has succeeded**, passing the latest successful Extract job id (C3, C6). |
| FR6 | A failed unit is retried at the job level without touching successful units. Retries resume from the failed stage: a unit whose Extract succeeded but whose Transform failed re-runs Transform only. |
| FR7 | After automatic retries are exhausted, apply the failure policy. Operators can retry failed units, skip them, or abort. |
| FR8 | Live progress per batch and per partition: counts by unit phase, stage, elapsed time, SLA status, sample of failed units. |
| FR9 | Batches searchable by batch id, business date, stage and SLA status; a batch's partitions with failures are searchable. |
| FR10 | Re-triggering `start` or `release` for the same batch never creates duplicate work. |
| FR11 | Persist a batch audit summary (counts, timings, failed units) at batch end. |

### 4.2 Non-functional

| ID | Requirement |
|---|---|
| NFR1 | Meet the SLA (A2) for the illustrative volume (A4), given enough downstream capacity (section 10.1). |
| NFR2 | Temporal adds negligible latency to the per-unit pipeline: Extract success → Transform submit ≤ ~1–2 s at p95 (bounded by the poll interval). |
| NFR3 | Survives worker crashes and restarts mid-batch with no lost or duplicated units (relies on C2). |
| NFR4 | Only identifiers, job ids and counts in payloads (2 MB payload limit). |
| NFR5 | Workflow histories stay well under ~10K events (hard limit 51,200 events / 50 MB). Pending children, activities and signals per workflow stay well under 2,000. |
| NFR6 | Deterministic workflow code, with replay tests in CI. |

---

## 5. Key decisions

### 5.1 Design decisions (ADR-lite)

| Decision | Choice | Why / rejected alternatives |
|---|---|---|
| Orchestration shape | **One `BatchPipelineWorkflow` per batch**, spanning both scheduler jobs. `start` = Update-With-Start that returns when all units are submitted. `release` = Update that releases Transform; the CLI then waits for the workflow result. | Two workflows (one per scheduler job) would need a cross-workflow hand-off of per-unit job ids and failure state. One workflow keeps each unit's lifecycle in one place. |
| Unit grouping | **Child workflow per partition** (`PartitionWorkflow`) owns the pipeline for all of that partition's items. | A workflow per unit (20K+ per run) multiplies cost and server load. A flat parent would blow past history and pending limits. Per-partition children give a searchable triage unit. |
| Activity granularity | **Per-partition batched activities:** `submitExtractJobs`, `pollJobStatuses` (long-poll), `submitTransformJobs`. | One activity per unit per stage would mean ~40K+ activities per run, with matching history and action cost. Batching is safe because both services reject duplicates (C2): a retried batch activity adopts existing job ids. Per-unit state still lives in the child and is visible via Query. |
| Waiting on async jobs | **Long-poll activity with heartbeats:** polls every ~500 ms inside the activity; returns on the first status change or after `pollMaxWait` (5 s). | Recommended pattern for frequent polling (well under a minute). Polling through workflow timers costs ~2–3× more history events and actions. Callbacks aren't assumed (C1). |
| Two retry layers | **Activity retries** cover transport failures (timeouts, 5xx, 429). **Job resubmission in the workflow** covers a job that finished `FAILED`. | They fail differently and need different limits; mixing them hides job failures behind transport retries. |
| Release gate | The child holds Extract-succeeded units until the parent forwards the `release` signal. After that, each unit flows to Transform independently. | Implements A1 exactly. |
| Parallelism control | (1) Window on **partitions in their submission phase** (not on open children; see pitfall 11.1). (2) Bounded HTTP parallelism inside submit activities. (3) Worker activity slots on the I/O task queue. | Compute throttling belongs to the services' own queues (C7); Temporal only protects their submit/status APIs. |
| Duplicate protection | Workflow ID `batch-{batchId}`. Conflict policy `USE_EXISTING`. Reuse policy `ALLOW_DUPLICATE_FAILED_ONLY`. Fixed Update IDs per scheduler job. | Covers scheduler reruns of both jobs (FR10). |
| Operator actions | Workflow **Update** `operatorAction` with a validator. | Synchronous accept/reject with a result; signals can't do that. |

### 5.2 Spring Boot decision
- **Worker → Spring Boot 4.x (Spring Framework 7) + `temporal-spring-boot-starter`.** Auto-discovery of `@WorkflowImpl` / `@ActivityImpl`, YAML-driven connection and worker config (including Temporal Cloud API key / mTLS), dependency injection in activities, and a test-server option.
- **Mock services → Spring Boot 4.x Web MVC**, as a separate process like real services.
- **Rule:** workflow implementations are **not** Spring beans. Configuration reaches workflows only through their input.

---

## 6. High-level design

### 6.1 Architecture
```mermaid
flowchart LR
  S1[Scheduler: start job] -->|cli start| CLI[batch-cli]
  S2[Scheduler: release job] -->|cli release| CLI
  CLI -->|Update-With-Start / Update / await result| TC[(Temporal Cloud namespace<br/>local: dev server)]
  subgraph W["batch-worker (Spring Boot — no business logic)"]
    OQ[TQ batch-orchestration<br/>workflows + planning/audit activities]
    IQ[TQ batch-external-io<br/>Extract + Transform submit/poll activities]
  end
  TC <--> OQ
  TC <--> IQ
  OQ --> CAT[Catalog mock]
  OQ --> AUD[Audit store mock]
  IQ -->|submit / bulk status / latest-successful| EX[Extract service mock<br/>async jobs, internal pool]
  EX --> DB[(Staging DB<br/>H2)]
  IQ -->|submit / bulk status| TR[Transform service mock<br/>async per-unit jobs]
  TR --> DB
```

### 6.2 Topology
```mermaid
flowchart TD
  P["BatchPipelineWorkflow<br/>id batch-{batchId}"] --> BP["buildWorkPlan"]
  P --> C1["PartitionWorkflow<br/>…-p-{partitionKey}"]
  P --> C2["PartitionWorkflow …"]
  C1 --> S1["submitExtractJobs(partition, items)"]
  C1 --> PL["pollJobStatuses (long-poll loop)"]
  C1 --> S2["submitTransformJobs(partition, ready items)"]
  P --> AU["recordBatchAudit"]
```

### 6.3 End-to-end sequence
```mermaid
sequenceDiagram
  participant S1 as Scheduler start job (CLI)
  participant P as BatchPipelineWorkflow
  participant A as PartitionWorkflow (×N)
  participant E as Extract service
  participant T as Transform service
  participant S2 as Scheduler release job (CLI)
  S1->>P: Update-With-Start awaitSubmitted (start run(req))
  P->>P: buildWorkPlan → partitions × items
  loop per partition (window on submitting partitions)
    P->>A: start child
    A->>E: submitExtractJobs → jobIds (409 ⇒ adopt existing)
    A-->>P: signal partitionSubmitted
  end
  P-->>S1: Update result: all submitted → exit 0
  Note over A,E: Extract jobs keep running, children long-poll status
  S2->>P: Update release
  P->>A: signal release (all open children)
  loop until every unit terminal
    A->>E: pollJobStatuses
    A->>T: submitTransformJobs for units whose Extract SUCCEEDED (sourceJobId)
    A->>T: pollJobStatuses
    A->>E: resubmit units whose Extract FAILED (≤ maxJobAttempts)
  end
  A-->>P: PartitionResult
  P->>P: failure policy (operator Update if needed), recordBatchAudit
  P-->>S2: workflow result → exit code
```

---

## 7. Workflow design

### 7.1 Batch stages
`PLANNING → SUBMITTING → SUBMITTED (awaiting release) → RELEASED → [AWAITING_OPERATOR ↔ RETRYING] → COMPLETED | COMPLETED_WITH_SKIPS | FAILED | ABORTED`

Each transition upserts `BatchStage` and updates in-memory progress.

### 7.2 Unit state machine (inside the partition child)
```
PENDING ─submit─▶ EXTRACT_SUBMITTED ─poll─▶ EXTRACT_SUCCEEDED ─(released)─submit─▶ TRANSFORM_SUBMITTED ─poll─▶ DONE
   │                   │ FAILED (attempt < max) ─▶ resubmit Extract           │ FAILED (attempt < max) ─▶ resubmit Transform
   │                   │ FAILED (attempt = max) ─▶ FAILED_EXTRACT             │ FAILED (attempt = max) ─▶ FAILED_TRANSFORM
   └ rejected (4xx) ─▶ REJECTED
   (EXTRACT_SUBMITTED or TRANSFORM_SUBMITTED for longer than unitHardTimeout ─▶ FAILED_TIMEOUT)
```
The hard timeout applies only while a job is in flight. A unit in `EXTRACT_SUCCEEDED` that is waiting for `release` doesn't age, so a slow scheduler hand-off can't time units out.
Terminal states: `DONE`, `FAILED_EXTRACT`, `FAILED_TRANSFORM`, `REJECTED`, `FAILED_TIMEOUT`, `SKIPPED`.
`DONE` records `extractJobId`, `transformJobId`, `recordsWritten`.

### 7.3 Parent workflow — `BatchPipelineWorkflow`
```text
run(req):
  validate(req)                              // non-retryable ApplicationFailure on bad input
  startMs = Workflow.currentTimeMillis()
  upsertSA(BatchBusinessDate, BatchStage=PLANNING, BatchSlaStatus=ON_TRACK)
  startSlaWatchdog()                         // section 7.6
  if req.options.autoRelease: releaseRequested = true
  plan = planning.buildWorkPlan(req)
  if plan.partitions.size() > maxPartitionsPerBatch (default 1,000) -> fail non-retryable "needs slice level" [A8]
  setStage(SUBMITTING)

  // Window = partitions still SUBMITTING (not open children). See pitfall 11.1.
  for p in plan.partitions (stable order):
     Workflow.await(() -> submitting < maxConcurrentPartitionSubmissions || abortRequested)
     if abortRequested: break
     startChild(p, items, released=false, attempt=0); submitting++
  Workflow.await(() -> submittedPartitions == plan.partitions.size() || abortRequested)
  if abortRequested: finish(ABORTED)
  submittedMs = now; setStage(SUBMITTED)                 // unblocks awaitSubmitted Update

  Workflow.await(() -> releaseRequested || abortRequested)
  if abortRequested: finish(ABORTED)
  releasedMs = now; setStage(RELEASED)
  for each open child: signal release (handle failure if child already closed — ignore)
  Workflow.await(() -> openChildren == 0)

  loop:                                       // failure policy, see 7.5
     if failedUnits == 0: break
     policy FAIL_BATCH -> finish(FAILED)
     policy PROCEED_WITH_PARTIAL -> skip all failed; break
     policy WAIT_FOR_OPERATOR -> setStage(AWAITING_OPERATOR)
        ok = Workflow.await(operatorWaitTimeout, () -> pendingAction != null)
        if !ok -> finish(FAILED)
        RETRY_FAILED_UNITS -> setStage(RETRYING); start retry children (attempt+1, released=true,
                              only the failed items, optionally filtered); await openChildren == 0; continue
        SKIP_FAILED_UNITS -> mark SKIPPED; break
        ABORT -> finish(ABORTED)

  finish(skipped > 0 ? COMPLETED_WITH_SKIPS : COMPLETED)

finish(stage):                                // every exit path ends here, including FAILED and ABORTED
  cancel SLA watchdog; set final slaStatus (MET/BREACHED); setStage(stage)
  if ABORTED: request cancellation of open children
  control.recordBatchAudit(...)              // FR11: audit every outcome, not only success
  Workflow.await(Workflow::isEveryHandlerFinished)   // let in-flight Updates return before closing
  return BatchResult
```
- **Child options:** id `batch-{batchId}-p-{partitionKey}` (retries: `…-r{attempt}`), task queue `batch-orchestration`, `ParentClosePolicy.REQUEST_CANCEL`, search attribute `PartitionUnitsFailed=0`.
- **Submission hand-off:** a first-attempt child (`attempt == 0`) signals `partitionSubmitted(PartitionSubmitReport)` to `Workflow.getInfo().getParentWorkflowId()` through an external stub. The parent decrements `submitting`, increments `submittedPartitions` and adds rejected counts; the handler is idempotent per partition key.
- **Child completion:** handle each child promise with `.handle(...)`: decrement `openChildren` and aggregate the `PartitionResult`. On `ChildWorkflowFailure`, count the child's non-DONE units as `FAILED_TIMEOUT`. If a first-attempt child closed without signalling (e.g. its submit activity ran out of retries), count the partition as submitted here, or `start` never returns.

### 7.4 Partition child — `PartitionWorkflow`
```text
run(in):                                          // in: batch, partitionKey, itemKeys, released, attempt, startPhase
  units = itemKeys -> UnitState(PENDING)
  // Phase 1: submit all Extract jobs (bulk; 409 => adopt existing; latest SUCCEEDED => Extract already done)
  outcomes = io.submitExtractJobs(partition, keys(PENDING units))
  apply outcomes  (ACCEPTED/EXISTING_ACTIVE -> EXTRACT_SUBMITTED; EXISTING_SUCCEEDED -> EXTRACT_SUCCEEDED; REJECTED -> REJECTED)
  if attempt == 0: signal parent partitionSubmitted(report)
  // Phase 2: pipeline loop
  while any unit non-terminal and !cancelled:
     if released:
        ready = units in EXTRACT_SUCCEEDED
        if ready non-empty: apply io.submitTransformJobs(partition, ready with sourceJobId)
     inFlight = units in EXTRACT_SUBMITTED or TRANSFORM_SUBMITTED
     if inFlight empty:                           // only EXTRACT_SUCCEEDED units left, waiting for release
        Workflow.await(() -> released); continue
     changes = io.pollJobStatuses(partition, extractIds(inFlight), transformIds(inFlight), maxWait=pollMaxWait)
     for each change:
        EXTRACT SUCCEEDED   -> EXTRACT_SUCCEEDED (record extractJobId, records)
        EXTRACT FAILED      -> attempts < maxJobAttempts ? resubmit via io.submitExtractJobs(...) : FAILED_EXTRACT
        TRANSFORM SUCCEEDED -> DONE
        TRANSFORM FAILED    -> attempts < maxJobAttempts ? resubmit via io.submitTransformJobs(...) : FAILED_TRANSFORM
     mark units in EXTRACT_SUBMITTED / TRANSFORM_SUBMITTED for longer than unitHardTimeout (default 5 min) FAILED_TIMEOUT [C5]
     if failure count changed: upsertSA(PartitionUnitsFailed)
  return PartitionResult(done, failed list, recordsWritten)
```
- Signal `release()` sets `released = true` (idempotent).
- Query `getProgress()` returns a `PartitionProgress`: counts by unit phase, records written, and a capped sample (≤ 100) of the units in non-terminal or failed states.
- The child never throws because of unit failures; it reports them.
- The Extract resubmit path must handle a 409 too. If the latest job for the key is already `SUCCEEDED` (an earlier attempt finished late), adopt it.

### 7.5 Failure policy and operator actions

| Policy | Behaviour once all children have finished with ≥ 1 failed unit |
|---|---|
| `WAIT_FOR_OPERATOR` (default, A7) | Stage `AWAITING_OPERATOR`; wait up to `operatorWaitTimeout` (default 60 min), then `FAILED`. The operator wait is longer than the SLA, so a batch that waits for an operator will usually end `BREACHED`; that is intended and visible in `BatchSlaStatus` (see pitfall 11.13). |
| `PROCEED_WITH_PARTIAL` | Mark failed units `SKIPPED`; `COMPLETED_WITH_SKIPS`. |
| `FAIL_BATCH` | `FAILED` immediately. |

`operatorAction(OperatorActionRequest)` Update:

| Action | Valid stages | Effect |
|---|---|---|
| `RETRY_FAILED_UNITS` (optional partition/item filter) | AWAITING_OPERATOR | Starts retry children for failed units only. Each resumes from its failed stage: Extract failures resubmit Extract; for Transform failures the child calls `resolveLatestSuccessfulExtractJobs` and goes straight to Transform (C3). Returns the number of units scheduled. |
| `SKIP_FAILED_UNITS` (reason required) | AWAITING_OPERATOR | Marks failed units `SKIPPED`; finishes `COMPLETED_WITH_SKIPS`. |
| `ABORT` (reason required) | any non-terminal stage | Finishes `ABORTED`; requests cancellation of open children. |

The validator rejects actions that aren't valid for the current stage, and `SKIP` / `ABORT` without a reason. `requestedBy` and `reason` are kept in state and written to the audit.

### 7.6 SLA watchdog
- Timers race the batch: at `slaWarnAt` (default 8 min) set `slaStatus = AT_RISK`; at `slaTarget` (default 10 min, A2) set `BREACHED`. Each change upserts `BatchSlaStatus` and logs a WARN. The watchdog **reports only**; it never fails the batch.
- Measured from workflow start. The result records `submittedMs`, `releasedMs` (exposes the scheduler hand-off delay), `lastUnitDoneMs` and `totalMs`.
- Implement as `Async.procedure` inside a `CancellationScope` that is cancelled in `finish`.

### 7.7 Scheduler-facing Updates on the parent

| Update | Behaviour | Update ID (dedupe on CLI retry) |
|---|---|---|
| `awaitSubmitted()` → `SubmitSummary` | Blocks (`Workflow.await`) until stage ≥ `SUBMITTED`, `ABORTED` or `FAILED`. Returns totals and rejected count. Read-only and idempotent. | `start-{batchId}` |
| `release()` → `ReleaseAck` | Validator rejects if the batch is terminal. Sets `releaseRequested = true` (idempotent; a second call returns the same ack). Accepted even before submission finishes; the release then takes effect once it does. | `release-{batchId}` |

---

## 8. Mock services (`mock-services`, one Spring Boot process, default port 8090)

Every endpoint is versioned with the `API-Version` request header, using Spring Framework 7's built-in API versioning (`spring.mvc.apiversion.*`). Paths carry no version. Requests without the header get version 1; unsupported versions get 400.

| Mock | Endpoints | Behaviour |
|---|---|---|
| **Catalog** | `GET /catalog/partition-groups/{group}/partitions` | Deterministic `P00001…`; size from config map or header `X-Mock-Partition-Count`; unknown group → 404. |
| **Extract** | `POST /extract/jobs` `{unitKey, params}` → 202 `{jobId}` / 409 `{existingJobId, existingStatus}` / 422; `POST /extract/jobs/status` `{jobIds}` → `[{jobId, status, recordsWritten, error}]`; `GET /extract/jobs?unitKey=&status=SUCCEEDED&latest=true` | Internal pool `pods × threadsPerPod` (default 16 × 8) with an unbounded queue (C7). Duration per job 0.5–2 s, scaled by a deterministic records-per-unit value (A3). Writes one idempotent summary row to `STG_EXTRACT`. Enforces C2. Server-side stuck-job timeout per C5 (default 60 s). |
| **Transform** | `POST /transform/jobs` `{unitKey, sourceJobId}` → 202 / 409 / 422; `POST /transform/jobs/status` | Same pool model and durations. Rejects with 422 if `sourceJobId` isn't the latest successful Extract job for the key (C6). Writes `STG_TRANSFORM`. |
| **Audit** | `PUT /audit/batches/{batchId}` | Upsert to `BATCH_AUDIT`. |
| **Stats** | `GET /mock/health`, `GET /mock/stats?batchId=` | Per-batch counts: jobs submitted, duplicates rejected, failures injected, peak queue depth, peak running, row counts. Feeds the perf report and chaos assertions. |

H2 tables (`jdbc:h2:mem:batch`), primary key `(batch_id, partition_key, item_key)` on both staging tables:
- `STG_EXTRACT (batch_id, partition_key, item_key, job_id, record_count, written_at)`
- `STG_TRANSFORM (batch_id, partition_key, item_key, job_id, source_job_id, record_count, written_at)`
- `BATCH_AUDIT (batch_id PK, final_stage, sla_status, unit counts, records_written, total_ms, summary_json, updated_at)`

Fault injection (config, `X-Mock-*` headers, or at runtime via `PUT /mock/faults`):
- `extract.failRate`, `transform.failRate` — job ends `FAILED`
- `extract.failPartitions`, `transform.failPartitions` — every job for these partitions ends `FAILED` until the fault is cleared (simulates a downstream defect that gets fixed; used by the recovery scenario S8)
- `extract.poisonPartitions` — always 422
- `extract.stuckPartitions` — job stays `RUNNING` until the stuck-job timeout
- `submit.http5xxRate` — transport failures on submit / status
- `extract.failAfterSubmitRate` — accepts the job, then returns 500 to the caller; proves 409 adoption on retry

`PUT /mock/faults` replaces the active fault set and `DELETE /mock/faults` clears it, so a harness can "fix" the downstream mid-run.

---

## 9. Configuration and deployment

### 9.1 Worker configuration
The worker's [`application.yml`](../batch-worker/src/main/resources/application.yml) targets the local dev server and never reads `TEMPORAL_*`; profile `cloud` ([`application-cloud.yml`](../batch-worker/src/main/resources/application-cloud.yml)) reads the address, namespace and API key from env vars. It declares both task queues with their slot counts and virtual threads on `batch-external-io`.
- **Long-poll slots:** every open partition holds one `pollJobStatuses` slot for up to `pollMaxWait`. The external-io worker needs at least (open partitions + submit headroom) activity slots across replicas, otherwise polls queue up and hand-off stalls (NFR2). Use virtual threads for the activity worker so 1,000+ blocking slots don't need 1,000+ platform threads.

### 9.2 Temporal Cloud
- Endpoint `<ns>.<accountId>.tmprl.cloud:7233`, namespace `<ns>.<accountId>`, API key auth (A9).
- Worker ↔ Temporal round trips sit on the critical path of every unit hand-off. Put workers in or near the namespace's cloud region, and measure latency before a perf run.
- No payload codec (A10): search-attribute values and inputs are visible to anyone with namespace access.

### 9.3 Search attributes

| Name | Type | On |
|---|---|---|
| `BatchBusinessDate` (yyyy-MM-dd), `BatchStage`, `BatchSlaStatus` | Keyword | parent |
| `PartitionUnitsFailed` | Int | child |

Identity needs no custom attributes: the parent is `WorkflowId = 'batch-{batchId}'`, and the built-in `RootWorkflowId` (server 1.24+) links every child, retry child and future slice level to it. Keep the custom set small; namespaces cap how many you can register.

Register them with `ops/register-search-attributes.sh` (`… cloud` for Temporal Cloud, which needs the Temporal CLI Cloud extension).

Triage queries:
- `RootWorkflowId='batch-B20260915' AND PartitionUnitsFailed > 0` (failing partitions of one batch)
- `BatchBusinessDate='2026-09-14'` (every batch for an as-of date; `BETWEEN` works for ranges)
- `BatchStage='AWAITING_OPERATOR'`
- `BatchSlaStatus IN ('AT_RISK','BREACHED')`

---

## 10. Capacity, limits and perf harness

### 10.1 Capacity model (A4 shape; illustrative)
- `U` = 20,000 units, `t` ≈ 1–2 s per job (A3), `Ce` / `Ct` = Extract / Transform concurrent job capacity.
- Extract stage ≈ `U × t / Ce`; Transform pipelines behind it ≈ `U × t / Ct`. End-to-end ≈ max of the two + release hand-off + pipeline tail (~one unit time + poll interval).
- With t = 2 s and ≤ ~8 min of processing (2 min margin under a 10-min SLA), `Ce` and `Ct` each need **≥ ~85** concurrent jobs. With t = 1 s, ≥ ~42.
- **The SLA is decided by downstream capacity, not by Temporal.** The structural gain Temporal brings is **per-unit pipelining** of Transform behind Extract, which an all-or-nothing design can't do. The mocks' 16 × 8 = 128 default is a demo choice.
- **Temporal Cloud actions (estimate, to validate with `perf`):** per run, roughly child starts (~500), signals (~1,000), Extract submits (~500), Transform submits (one per poll round that finds new Extract successes, up to ~5K), poll activities (≈ partitions × poll rounds, likely ~10K), heartbeats that reach the server, updates and job-level resubmits — on the order of 15–25K actions, mostly inside the SLA window. Check against the namespace's actions-per-second limit. Raising `pollMaxWait` reduces actions but slows hand-off.

### 10.2 Temporal limits
- **Parent:** all children are open at once (by design). Default pending-child limit is 2,000 and history should stay ≲ 10K events; each partition costs roughly 8–10 parent events (start + signals + completion), so **≤ 1,000 partitions per batch** (A8). Above that, add a `PartitionSliceWorkflow` level (parent → slices of ≤ 500 partitions → partitions).
- **Child:** 40 items → roughly 1 Extract submit + ~10–20 polls + ~10–20 Transform submits (one per round with new Extract successes) + 2 signals → a few hundred events.
- Payloads: ids and counts only. Failure lists are capped (pitfall 11.11).

### 10.3 Perf scenarios (`cli perf`)

| ID | Shape (partitions × items × records) | Purpose |
|---|---|---|
| S1 | 10 × 5 × 50 | Smoke |
| S2 | 500 × 40 × 50 ≈ 1M records | SLA run |
| S3 | S2 with mock capacity 8 × 8 vs 16 × 8 vs 32 × 8 | Shows the SLA follows downstream capacity |
| S4 | S2 + 1% Extract failures + 0.5% Transform failures | Cost of job-level retries |
| S5 | S2 with a 30 s gap between `start` and `release` | Hand-off sensitivity |
| S6 | 2,000 × 10 × 50 | Slice level |
| S7 | S2 shape, `--mode both` | **Pipelining gain:** the same workload through the legacy runner (stage barrier) and the Temporal pipeline, with identical mock capacity. |
| S8 | S2 shape, `--mode both`, `transform.failPartitions` = 1% of partitions | **Recovery cost.** Temporal: the batch reaches `AWAITING_OPERATOR`; the harness clears the fault and sends `RETRY_FAILED_UNITS`. Legacy: the run fails; the harness clears the fault and reruns everything. Compare time to a complete result and the number of downstream jobs executed. |

**Legacy runner** (`batch-cli`, package `com.demo.batch.legacy`, plain Java, no Temporal). A deliberately small model of the monolithic shape (A12):
- Plans the same units through the catalog mock.
- Submits every Extract job with the same bounded HTTP parallelism, then polls until **all** have finished (stage barrier).
- If any unit failed, the run fails (all-or-nothing). Otherwise it does the same for Transform.
- Recovery = a full rerun under a new run id, as a monolithic job would.
- It holds its state in memory, so a crash loses the run. That is the point of comparison, not something to fix.

The report (markdown + CSV) is built from `BatchResult` timings, `/mock/stats` and Temporal history data, with no metrics stack. It includes:
- **Timings:** `submittedMs`, `releasedMs`, `lastUnitDoneMs`, `totalMs`, pass/fail vs the SLA; units/s.
- **Retries:** job-level retries; 409 adoptions.
- **Downstream:** peak queue depth and running jobs; average Extract-success → Transform-submit lag (from mock timestamps).
- **Temporal cost:** parent history length; largest and average child history length; counts of child workflows, activities scheduled, signals and Updates; **estimated actions** derived from those counts. The harness gets them by describing the parent and children and counting history events after the run. Heartbeats aren't in history; the report says so. On Temporal Cloud, cross-check against the namespace's usage view.
- **Comparison (S7, S8):** legacy vs Temporal end-to-end time, time to a complete result after a failure, and downstream jobs executed (re-executed jobs are wasted work).
- **Environment:** worker config; Temporal target (dev server or Cloud region).

> **Caveat printed on every perf report:** results against local mocks validate the orchestration design and Temporal's overhead only. They say nothing about real downstream capacity; repeat the run against the real services, with workers near the Temporal Cloud region, before drawing SLA conclusions.

---

## 11. Design pitfalls (read before writing workflow code)

1. **Submission-window deadlock.** Children stay open until Transform finishes, which can't happen before `release`, which can't happen before every partition has submitted. A sliding window on *open children* therefore deadlocks once partitions > window. The window must count only **partitions still in their submission phase**. A unit test with `maxConcurrentPartitionSubmissions` < partitions covers this.
2. **Two retry layers hidden in one.** Activity retries (transport) and job resubmission (a job that ended `FAILED`) have different causes and limits. If a job failure is thrown as an activity error, transport retries silently eat the job-attempt budget, or vice versa.
3. **Workflow closes while an Update is in flight.** The scheduler's `awaitSubmitted` / `release` / operator Updates may still be running when the batch finishes. Always `Workflow.await(Workflow::isEveryHandlerFinished)` before returning.
4. **Rerunning a batch that already completed.** With `ALLOW_DUPLICATE_FAILED_ONLY`, `start` on a completed batch gets "already started". The CLI must catch that, describe the closed workflow and exit according to its final status, not error out or start a duplicate.
5. **A stuck unit hangs the batch.** Without a per-unit deadline, one job that never finishes keeps its child (and the batch) open forever. `unitHardTimeout` turns it into `FAILED_TIMEOUT` so the failure policy can act. Apply it only to units with a job in flight: units waiting for `release` must not age, or a slow scheduler hand-off times out healthy units.
6. **Long-poll slot starvation.** Every open partition holds a poll activity slot for up to `pollMaxWait`. Too few external-io slots means polls queue, and Extract → Transform hand-off latency grows with partition count. Size slots ≥ open partitions + headroom and use virtual threads.
7. **ScheduleToClose tighter than the SLA.** When workers are starved, queue time counts against ScheduleToClose and fails units that are actually fine.
8. **Signals to closed children.** `release` sent to a child that has already finished is expected. Handle the returned Promise and ignore the failure.
9. **Child → parent signal on retries.** Only first-attempt children (`attempt == 0`) report `partitionSubmitted`; the parent handler is idempotent per partition key, so a replayed or duplicated signal doesn't double-count.
10. **Child failure accounting.** If a child fails unexpectedly (`ChildWorkflowFailure`), count all of its non-DONE units as `FAILED_TIMEOUT`, or the batch totals won't add up. If it failed before sending `partitionSubmitted`, also count the partition as submitted, or `start` waits forever.
11. **Payload creep.** `PartitionResult` carries failed units only; the parent caps its in-memory failure list (2,000) and the Query sample (100). Full lists go to the audit store.
12. **The release hand-off sits on the SLA's critical path.** The scheduler's delay between `start` and `release` counts against the SLA. Measure it separately (`releasedMs`, scenario S5).
13. **Waiting for an operator breaches the SLA.** `operatorWaitTimeout` (60 min) is far longer than the SLA (10 min), so any batch that reaches `AWAITING_OPERATOR` will usually end `BREACHED`. That's correct: the SLA status reports the truth, and the watchdog never fails the batch. Make sure SLA alerting (when added) and on-call expectations account for it.
14. **Don't re-verify what job status already proves.** A "verify all units submitted / completed" activity that re-reads the downstream state duplicates the job status the workflow already tracks, adds actions and history, and can disagree with it. The downstream job status (C1, C3) is authoritative.
15. **Start-time options don't apply when attaching.** With `USE_EXISTING`, a start request for a running workflow attaches to it, and the new input (including `RunOptions`) is ignored. A command whose behaviour depends on its own start options, like a `run` that relies on `autoRelease`, silently does the wrong thing when someone already ran `start`. Express such behaviour as an explicit Update (`release`) instead.
16. **A workflow execution timeout is a safety net, not a control.** Parent and children have a 12h execution timeout so nothing runs forever. Business deadlines (SLA, unit hard timeout, operator wait) live in workflow logic, where they can report and recover; an execution timeout just terminates.

---

## 12. Production considerations (before adopting the pattern for real)

| Risk | Mitigation |
|---|---|
| Downstream capacity may not support the SLA at real volume (10.1) | Get real pods × threads and per-unit latency; run S3 against the real services. |
| A service doesn't meet the contract (C1–C7), e.g. no 409 on duplicates or batch-only Transform | Verify each item before design work. Without C2, retries can duplicate work. Without per-unit Transform (C6), the stage reverts to one job after all Extract units finish and the pipelining gain is lost. |
| Stuck jobs depend on a service-side timeout (C5) | Confirm the behaviour; otherwise operators must intervene. |
| No owner for `AWAITING_OPERATOR` | Name the on-call owner before go-live. |
| Action volume is driven by polling (10.1) | Size it from `perf` results; tune `pollMaxWait`; consider service callbacks later. |
| No observability in this version (A11) | Add SDK metrics, schedule-to-start and slot alerts, and SLA alerts before production load tests. |
| Temporal Cloud region vs. where workers and services run | Choose the region early; latency-test from the worker location. |

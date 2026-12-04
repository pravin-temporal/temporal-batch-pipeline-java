# CLAUDE.md — temporal-batch-pipeline-java

A large batch job rebuilt on Temporal (Java SDK): keyed units of work (**partition × item**) flow through two async downstream jobs, **Extract** then **Transform**, with per-unit pipelining, targeted retry, an operator in the loop, SLA tracking and a scheduler-facing CLI. The project must also *argue* for Temporal: spec §1.4 and the legacy comparison in §10.3.

**Source of truth:** [docs/batch-pipeline-spec.md](docs/batch-pipeline-spec.md) holds the design; this file holds working rules and the phase plan. If they disagree, the spec wins: point out the conflict and fix this file. **Before writing workflow code, read spec §7 (workflow design) and §11 (pitfalls).**

**Keep the project generic.** No customer, company or real product names (other than Temporal, Spring and the scheduler examples Control-M, Autosys, cron) in code, docs, comments, test data or commit messages. Customer material lives in the git-ignored `private/` folder; never commit it or quote it into tracked files.

## Layout

```
pom.xml          parent + aggregator: Java 21, Spring Boot parent, Temporal BOM
batch-common/    records, enums, workflow/activity interfaces, search-attribute keys (no Spring)
batch-worker/    Spring Boot worker: workflow impls, activity beans, HTTP clients, config
batch-cli/       picocli: ping | start | release | run | status | operator | perf (+ package legacy)
mock-services/   Spring Boot Web MVC on :8090: catalog, Extract, Transform, audit, stats, H2
ops/             register-search-attributes.sh, chaos.sh
```

## Working agreement

1. **Build in phases** (below). One phase at a time; stop for review at the end of each; tick the checklist below when accepted.
2. **No spec references in code or config:** no section numbers or IDs (`§7.3`, `[C2]`) in comments. Say why in plain words.
3. **Flag conflicts.** If the spec conflicts with an SDK or Spring constraint, stop and say so; don't work around it silently.
4. **Use the `temporal-developer` skill** for Temporal SDK questions.

## Stack and decisions

- **Versions:** Java 21; Temporal SDK + `temporal-spring-boot-starter` 1.41.1; Spring Boot 4.2.0 (Spring Framework 7.1.0); picocli 4.7.7; Maven 3.9.16 via `./mvnw`. CLI is plain Java (no Spring) with `ClientConfigProfile` from `io.temporal:temporal-envconfig`.
- **Null-safety:** every package has a `package-info.java` with JSpecify `@NullMarked`; mark nullable parameters, fields and returns `@Nullable`.
- **Jackson:** Temporal payloads use the SDK's default Jackson 2 converter (+ `jackson-datatype-jsr310`); don't opt into its Jackson 3 mode. Boot 4 uses Jackson 3 for HTTP JSON in the mocks. The two are wire-compatible.
- **HTTP in activities:** JDK `java.net.http.HttpClient`, sending `API-Version: 1`. **Mock APIs** use Spring Framework 7 API versioning by header (`version = "1"` on mappings), never a version in the path. **JDBC in mocks:** `JdbcClient`.
- **Run option defaults:** only in `RunOptions.defaults()` (`batch-common`); the CLI applies them with flag overrides. Spring config never supplies them.
- **CLI jar:** `batch-cli/target/batch-cli.jar` (shaded). Bad arguments exit 4, because picocli's default 2 means `ExitCodes.PARTIAL` here.
- **Tests:** JUnit 5, Mockito (loaded as a surefire `-javaagent`), AssertJ, `temporal-testing`.

## Coding rules

- **Determinism:** no `System.currentTimeMillis`, `Random`, `UUID.randomUUID`, threads, I/O or static mutable state in workflow code. Use `Workflow.currentTimeMillis()`, `Workflow.newRandom()`, `Workflow.randomUUID()`, `Async`, `Promise`, `Workflow.await`, `Workflow.newTimer`.
- **Ordered iteration** (`List`, `LinkedHashMap`, `TreeMap`) wherever order affects commands.
- **Workflows are not Spring beans:** no `@Autowired` / `@Value`; config arrives in the workflow input. Activities are `@Component @ActivityImpl(taskQueues = …)`; `ExternalJobActivities` only on `batch-external-io`.
- **All HTTP and JDBC in activities.**
- **Errors:** permanent → `ApplicationFailure.newNonRetryableFailure(msg, type)`; per-unit rejections are returned as data. Keep transport retries (activity retry policy) separate from job resubmission (workflow logic).
- **Heartbeat** in any activity that can run more than a few seconds, with a heartbeat timeout.
- **Queries and Update validators** don't change state.
- **Before a workflow method returns:** `Workflow.await(Workflow::isEveryHandlerFinished)`.
- **Signals to closed children** are expected: handle the Promise, ignore the failure.
- **Cancellation:** don't swallow `CanceledFailure`; clean up and rethrow.
- **Logging:** `Workflow.getLogger` in workflows, SLF4J elsewhere.
- **Payloads** carry ids, job ids and counts only; keep histories well under 10K events.
- **Changing workflow code** after histories exist: replay tests must pass; use `Workflow.getVersion` for incompatible changes.

## Commands

- `./mvnw verify` builds and runs unit tests.
- `temporal server start-dev` (UI :8233), then `ops/register-search-attributes.sh` (`… cloud` for Temporal Cloud).
- `java -jar mock-services/target/mock-services-0.1.0-SNAPSHOT.jar` (:8090; H2 console `/h2-console`, URL `jdbc:h2:mem:batch`, user `sa`).
- `java -jar batch-worker/target/batch-worker-0.1.0-SNAPSHOT.jar` (`--spring.profiles.active=cloud` for Cloud).
- `java -jar batch-cli/target/batch-cli.jar <command> --local`.
- **Never let local runs reach Temporal Cloud.** The shell may export `TEMPORAL_*` for a Cloud namespace. The worker's default profile ignores them, the ops script strips them locally, and CLI commands must use `--local` unless the user asks for Cloud.

## Git

- Never stage or commit: the maintainer reviews, stages and commits. Work directly on `main`.
- Never add secrets (`.env`, API keys, `*.pem`, `*.key`, `temporal.toml`) or `private/`. Example values go in `.env.example`.
- Replay histories in `**/src/test/resources/histories/` are committed on purpose.

## Phases

Scenarios S1–S8 are in spec §10.3.

- [ ] **P0 Scaffold:** modules, worker connecting to the dev server, mocks with the H2 schema, CLI `ping`, search-attribute script, Maven wrapper, CI, README quick start.
  *Done when* `./mvnw verify` passes, the mocks respond, the worker connects and the search attributes are registered.
- [ ] **P1 Happy-path pipeline:** records, interfaces, both workflows, all activities; `start`, `release`, `run`, `status`.
  *Done when* S1 shows: `start` exits 0 once every unit is submitted, before all Extract jobs finish; `release` exits 0; `STG_EXTRACT` and `STG_TRANSFORM` each have exactly 50 rows, and every `source_job_id` is the latest successful Extract job; mock timestamps show early units' Transform jobs starting before late Extract jobs finish; `run` completes S1 in one command, and also completes a batch that `start` created.
- [ ] **P2 Failure isolation and operators:** job-level resubmits, unit timeouts, failure policies, `operatorAction`, retry children that resume from the failed stage, audit, scheduler reruns.
  *Done when*, with failure injection: the batch reaches `AWAITING_OPERATOR`; `RETRY_FAILED_UNITS` reruns only failed units (no new jobs for `DONE` units) and Transform-failed units skip Extract; `SKIP_FAILED_UNITS` ends `COMPLETED_WITH_SKIPS`; rerunning `start` / `release` creates no duplicates; killing the worker mid-release and restarting it ends with exact row counts and no duplicate jobs.
- [ ] **P3 SLA tracking, perf and legacy comparison:** SLA watchdog, `perf` command and report (with Temporal cost numbers), legacy runner, runtime fault endpoint.
  *Done when* S2 completes with a report that includes history lengths and estimated actions; slowed mocks flip `BatchSlaStatus` to `AT_RISK`, then `BREACHED`; S3 shows runtime following downstream capacity; S7 reports legacy vs Temporal end-to-end time; S8 shows Temporal re-running only the failed units' jobs while legacy re-runs all of them, with time to a complete result for both.
- [ ] **P4 Temporal Cloud profile:** `cloud` worker profile, env-driven CLI connection, Cloud search-attribute registration.
  *Done when* S1 and S2 run against a Cloud namespace with config changes only, and the perf report records the region.
- [ ] **P5 Slice level:** `PartitionSliceWorkflow` for > 1,000 partitions.
  *Done when* S6 completes and the parent history stays under 10K events.

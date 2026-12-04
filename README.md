# temporal-batch-pipeline-java

A large batch job rebuilt on [Temporal](https://temporal.io) with the Java SDK.

Many enterprise batch jobs are monolithic: slow, opaque while running, and one failure means rerunning everything. Here the batch is split into **keyed units of work** (partition × item, e.g. account × date), and Temporal drives each unit through two async downstream jobs, **Extract** then **Transform**.

## The pattern

- **Fan out:** one child workflow per partition keeps histories and pending-work limits bounded.
- **Async jobs:** submit to a downstream service, then long-poll its status. Services own the business logic.
- **Idempotent by key:** a resubmit adopts the existing job instead of duplicating it, so retries and reruns are safe.
- **Per-unit pipelining:** a unit starts Transform as soon as its own Extract succeeds.
- **Failure isolation:** a failed unit is retried alone, from the stage that failed.
- **Operator in the loop:** when retries run out, an operator can retry, skip or abort.
- **Scheduler friendly:** a CLI for Control-M, Autosys or cron, with a release gate between stages and meaningful exit codes.
- **Visibility:** search attributes, a progress Query and an SLA watchdog.
- **Measured:** a perf harness compares the pipeline with a legacy-style runner and reports Temporal's own cost.

## Why Temporal

The pattern needs durable per-unit state, waits on thousands of external jobs, targeted recovery and human decisions mid-batch. A monolithic job, Spring Batch, a queue + database orchestrator or a DAG scheduler each cover part of that; the rest is hand-built. [Spec §1.4](docs/batch-pipeline-spec.md#14-why-temporal-and-not-the-usual-alternatives) compares them, and the [full spec](docs/batch-pipeline-spec.md) has the design.

## Repository layout

```
pom.xml           parent + aggregator (Java and dependency versions for all modules)
batch-common/     workflow and update IDs, task queues, search-attribute keys (no Spring)
batch-worker/     Spring Boot Temporal worker (no business logic)
mock-services/    mock catalog, Extract and Transform services, audit store and stats (H2)
ops/              search-attribute registration
docs/             design spec
```

## Prerequisites

- Java 21 (Spring Boot 4; Maven comes with `./mvnw`)
- [Temporal CLI](https://docs.temporal.io/cli) for the local dev server

## Quick start (local)

```bash
# 1. Build and run the unit tests
./mvnw verify

# 2. Start a local Temporal dev server (UI on http://localhost:8233)
temporal server start-dev

# 3. Register the search attributes (idempotent)
ops/register-search-attributes.sh

# 4. Start the mock downstream services (port 8090) in their own terminal
java -jar mock-services/target/mock-services-0.1.0-SNAPSHOT.jar
curl -s localhost:8090/mock/health

# 5. Check that the worker connects (logs "Connected to Temporal")
java -jar batch-worker/target/batch-worker-0.1.0-SNAPSHOT.jar
```

The mocks' H2 data is at http://localhost:8090/h2-console (JDBC URL `jdbc:h2:mem:batch`, user `sa`, no password).

### Temporal Cloud

Local runs ignore any exported `TEMPORAL_*` variables. For Cloud, export the variables in [.env.example](.env.example), then:

- worker: `--spring.profiles.active=cloud`
- search attributes: `ops/register-search-attributes.sh cloud` (needs the [Temporal CLI Cloud extension](https://docs.temporal.io/cli/setup-cli#install-the-temporal-cloud-extension) and namespace-admin rights)

## Contributing

Coding rules and working agreements are in [CLAUDE.md](CLAUDE.md), which Claude Code loads automatically.

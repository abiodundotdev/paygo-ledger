# paygo-ledger

An **event-sourced ledger microservice for pay-as-you-go device financing**, written in C# on .NET 10. Mobile-money payments arrive from **Kafka**, and every ledger event and device-state change is published back to Kafka through a transactional outbox.

Customers take a device (a solar kit, a smartphone) for a small deposit and pay for it in small amounts, often daily, by mobile money. Each payment buys days of use. When the paid days run out the device locks itself; when the price is fully paid the device is released for good. This service is the system of record for those accounts: it takes payments, decides how many days each one buys, answers "should this device be unlocked today?", and keeps a full, replayable history of every change.

## Why event sourcing

A lending ledger has to answer questions that a single "current balance" row cannot:

- *Why* is this customer locked today? Which payment, reversal or rule caused it?
- What did the account look like on 3 March, before the chargeback arrived?
- Can a new projection (a collections view, a risk feature) be built from history that already happened?

So the service never stores state directly. Every change is an immutable event in an append-only stream per account, and state is rebuilt by replaying the stream:

| Event | Meaning |
|---|---|
| `AccountOpened` | Plan created: device price, deposit, daily rate, currency. The deposit buys the first days. |
| `PaymentApplied` | A payment was applied: amount, days bought, money carried to the next payment, new paid-through date. |
| `PaymentReversed` | A mobile-money chargeback: the amount and the days it bought are removed. |
| `AccountPaidOff` | The price is fully paid; the device is released. |

```mermaid
flowchart LR
    MM[Mobile-money webhook] -->|POST /accounts/id/payments| API
    API --> AGG[PaygoAccount aggregate]
    AGG -->|new events| ES[(ledger_events<br/>append-only)]
    ES -->|same transaction| RM[(account_summaries<br/>read model)]
    DEV[Device / SMS token service] -->|GET /devices/serial/state| RM
    API -->|OTLP traces + metrics| OTEL[OpenTelemetry Collector]
```

## Design decisions

**Aggregate as a pure state machine.** `PaygoAccount` has no database code. Commands (`Open`, `ApplyPayment`, `ReversePayment`) check business rules against current state and *return* events; `Apply(event)` is the only place state changes. That makes the rules trivial to unit test and guarantees that replaying history produces exactly the same state.

**Idempotent payments.** Mobile-money providers retry webhooks. The provider's payment reference is the idempotency key: a payment whose reference is already on the stream returns `{"duplicate": true}` with the current account and writes nothing. The same applies to reversals.

**No lost money.** A payment that does not buy a whole day is not rounded away: the remainder is carried and added to the next payment (`CarriedRemainder`). The final payment never takes more than is owed, so overpayment on the last instalment is not swallowed.

**Fair credit after a lock.** If a device has been locked for ten days and the customer pays, the new days start from today, not from the old paid-through date, so nobody pays for days they could not use.

**Optimistic concurrency.** `ledger_events` has a unique index on `(StreamId, Version)`. A writer appends with the version it read; if another request appended first, the store raises `ConcurrencyConflictException`. `LedgerService` then reloads the stream and re-applies the payment (up to 5 attempts with jitter), so parallel payments are each credited exactly once. No row locks, no lost updates.

**Inline projection.** The `account_summaries` read model is updated in the same database transaction as the append, so `/devices/{serial}/state` is a single indexed read and is never ahead of or behind the event stream.

**Errors as RFC 7807.** Rule violations return `422` and concurrency conflicts `409`, both as `application/problem+json`.

**Observability.** OpenTelemetry tracing and metrics are exported over OTLP. Besides HTTP metrics, the service publishes business counters: `paygo.payments.applied` (by currency), `paygo.payments.duplicate` and `paygo.accounts.paid_off`. `/health/live` and `/health/ready` (database and Kafka) back the Kubernetes probes.

**Testable time.** Every "today" comes from an injected `TimeProvider`, so tests move the clock with `FakeTimeProvider` instead of sleeping.

## API

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/accounts` | Open an account (`customerId`, `deviceSerial`, `devicePrice`, `deposit`, `dailyRate`, `currency`) |
| `GET` | `/accounts/{id}` | Current state, rebuilt from events, including today's device state |
| `GET` | `/accounts/{id}/events` | Full event history |
| `POST` | `/accounts/{id}/payments` | Apply a payment (`reference`, `amount`); idempotent on `reference` |
| `POST` | `/accounts/{id}/payments/{reference}/reversal` | Reverse a charged-back payment |
| `GET` | `/devices/{serial}/state` | `Unlocked`, `Locked` or `Released`, for the device or SMS token service |
| `GET` | `/health/live`, `/health/ready` | Liveness; readiness (database and Kafka) |
| `GET` | `/openapi/v1.json` | OpenAPI document |

Example:

```bash
curl -X POST localhost:8080/accounts -H 'Content-Type: application/json' \
  -d '{"customerId":"cus-1","deviceSerial":"SN-001","devicePrice":20000,"deposit":2000,"dailyRate":100,"currency":"KES"}'

curl -X POST localhost:8080/accounts/<id>/payments -H 'Content-Type: application/json' \
  -d '{"reference":"MPESA-QWE123","amount":350}'
```


## Kafka

| Topic | Direction | Key | Events |
|---|---|---|---|
| `mobile-money.payments` | consumed | device serial | confirmed mobile-money collections (transaction id, device serial or account id, amount, currency) |
| `paygo.ledger-events` | produced (outbox) | account id | `AccountOpened`, `PaymentApplied`, `PaymentReversed`, `AccountPaidOff` |
| `paygo.device-state` | produced (outbox) | device serial | paid-through date and status whenever they change, for the device-management service to unlock, lock or release |
| `mobile-money.payments.DLT` | produced on failure | device serial | unknown devices and currency mismatches (the suspense-account queue), malformed messages |

The provider's transaction id is the payment reference, so a redelivered payment is never credited twice. Outbox rows are written in the same transaction as the events. The shared Kafka layer (`Infrastructure/Kafka.cs`) handles commit-after-processing, retries, dead-lettering, `traceparent` propagation and SASL settings for managed Kafka.

## Concurrency control

| Race | Protection |
|---|---|
| Two payments for one device at the same second | **Optimistic concurrency on the stream.** The unique `(stream_id, version)` index allows only one writer per version, across every replica. The loser reloads and re-applies (`LedgerService`, up to 5 attempts). |
| A payment redelivered by the provider or by Kafka | The account rejects a reference it has already applied. |
| Ordering | Payments are keyed by device serial, so one consumer handles a device's payments in order. |

## Observability

| Signal | How |
|---|---|
| Traces | OpenTelemetry, exported over OTLP to the collector and on to Jaeger. ASP.NET Core, HttpClient, EF Core and Kafka produce/consume spans; the W3C trace context is written to Kafka message headers and read back by consumers, so one trace follows a message across services. |
| Metrics | System.Diagnostics.Metrics meters exported over OTLP: ASP.NET Core, runtime and the business counters listed above, available in Prometheus through the collector. |
| Logs | Structured JSON console logs with trace and span ids (scopes included). |
| Health | `/health/live` and `/health/ready` (database and Kafka checks), used by the Kubernetes probes. |
| Application Insights | Set `APPLICATIONINSIGHTS_CONNECTION_STRING` and traces, metrics and logs are also exported to Azure Monitor. |
| Dashboards and alerts | Grafana dashboard and Prometheus SLO burn-rate alerts (see SLOs, alerting and on-call). |

## Azure

The service runs on Kafka by default and on **Azure Service Bus** when configured: the same handlers, outbox and idempotency rules, a different broker. `deploy/azure` holds the **Terraform** for a full Azure environment.

| Piece | Azure resource | Notes |
|---|---|---|
| Messaging | Azure Service Bus (Standard) topics and subscriptions | Duplicate detection on every topic (MessageId = event id, so an outbox re-publish is dropped); subscriptions dead-letter after 5 deliveries |
| Compute | AKS with workload identity, zone-spread autoscaling node pool | The pod signs in to Service Bus with a managed identity; local auth is disabled, so there are no connection strings to leak |
| Database | Azure Database for PostgreSQL Flexible Server 16 | Private access only, 14-day backups |
| Telemetry | Application Insights (workspace-based) on Log Analytics | Traces, metrics and logs exported through the Azure Monitor OpenTelemetry exporter |

How the transport switch works (`src/PaygoLedger.Api/Infrastructure/ServiceBus.cs`):
- `ServiceBus:FullyQualifiedNamespace` (Azure, managed identity through `DefaultAzureCredential`) or `ServiceBus:ConnectionString` (local emulator) turns Service Bus on; with neither set, Kafka stays in charge.
- Publishing: `ServiceBusEventProducer` sets MessageId to the event id and the partition key to the aggregate id, so one aggregate's messages stay in order.
- Consuming: peek-lock with explicit settlement. A handled message is completed; an unreadable or invalid one is dead-lettered at once with the reason; a transient failure (database down, timeout) is abandoned, so Service Bus redelivers it and dead-letters it after `MaxDeliveryCount`.
- Tests cover each settlement outcome and the switch itself (`ServiceBusTransportTests`).

Deploy:

```bash
cd deploy/azure
terraform init
terraform apply -var subscription_id=<id> -var postgres_password=<secret>
# then: annotate deploy/azure/service-account.yaml with the workload_identity_client_id output and set
# ServiceBus__FullyQualifiedNamespace and APPLICATIONINSIGHTS_CONNECTION_STRING on the deployment
```

## SLOs, alerting and on-call

| SLO | Target | Alert |
|---|---|---|
| Availability | 99.9% of requests succeed (non-5xx) over 30 days | `ErrorBudgetFastBurn` pages when the error budget burns 14.4x too fast over 1 hour and 5 minutes; `ErrorBudgetSlowBurn` opens a ticket at 6x over 6 hours and 30 minutes |
| Latency | 95% of requests within 500 ms | `LatencyP95High` after 10 minutes above |

- Rules: `deploy/observability/alerts.yml` (multi-window burn-rate alerts, as in the Google SRE workbook), loaded by Prometheus in Docker Compose.
- Dashboard: **Grafana** at http://localhost:3000 after `docker compose up`, provisioned from `deploy/observability/grafana` (request rate, 5xx ratio against the budget, p95 latency by route, business events).
- Runbook: [`docs/runbook.md`](docs/runbook.md) gives the first steps for each alert, how to find a failing request's trace, how to roll back and how to replay dead-lettered messages safely.

## Production readiness

- **Graceful shutdown:** in-flight requests and messages finish before the process stops; consumers commit and leave the group cleanly.
- **Containers:** multi-stage Dockerfile, non-root user, read-only root filesystem, all Linux capabilities dropped.
- **Kubernetes:** Deployment with liveness and readiness probes, resource requests and limits, a PodDisruptionBudget, and a HorizontalPodAutoscaler (`deploy/k8s`).
- **Configuration:** everything environment-specific comes from environment variables or a Secret; nothing sensitive is committed.
- **Database migrations:** EF Core model with explicit precision, unique indexes and concurrency tokens.
- **Infrastructure as code:** Terraform for Azure in `deploy/azure`, checked with `terraform fmt` and `terraform validate` in CI.
- **CI:** build and test on every push and pull request, Docker image build, CodeQL code scanning, and Dependabot for dependency, Action and base-image updates.
- **Repository hygiene:** `SECURITY.md`, `CHANGELOG.md`, `Makefile`, `.editorconfig`, `.dockerignore`, MIT licence.

## Run it

```bash
make up        # or: docker compose up --build
```

| Service | Address |
|---|---|
| This service | http://localhost:8080 (OpenAPI at `/openapi/v1.json`) |
| Kafka (from the host) | localhost:9094 |
| Kafka UI | http://localhost:8090 |
| Jaeger (traces) | http://localhost:16686 |
| Prometheus (metrics) | http://localhost:9090 |

Compose also starts PostgreSQL where the service needs it, creates the Kafka topics with 6 partitions each, and runs an OpenTelemetry collector.

```bash
dotnet test
```

## Tests

- **Domain tests** cover the money rules: deposit days, carried remainders, retried references, credit after a lock, payoff without overcharging, reversals and invalid plans.
- **API tests** run the real HTTP pipeline with `WebApplicationFactory` against a SQLite database. They cover the payment flow, idempotency, problem responses, the concurrency guard, the health checks, 8 parallel payments to one device (all credited, versions gap-free), and Kafka mobile-money payments matched by device serial, with unknown devices dead-lettered and events published to the ledger and device-state topics.

## Project layout

```
src/PaygoLedger.Domain        events, the PaygoAccount aggregate and its rules (no dependencies)
src/PaygoLedger.Api           minimal API endpoints, EF Core event store, read model, metrics, Program.cs
tests/PaygoLedger.Tests       xUnit domain and API tests
deploy/k8s                    Deployment, Service and HorizontalPodAutoscaler
.github/workflows/ci.yml      restore, build, test with coverage, Docker build
```

## Next steps

- Snapshots for very long streams (load the latest snapshot, then replay only newer events).
- Publish events to Azure Service Bus or Kafka through a transactional outbox, so collections and notifications can react.
- Schema migrations with EF Core migrations instead of `EnsureCreated`.

## Licence

MIT

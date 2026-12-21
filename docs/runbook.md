# paygo-ledger runbook

First steps for any alert:
1. Open the **paygo-ledger** dashboard in Grafana (http://localhost:3000 locally, or the Azure Managed Grafana workspace) and find when it started and which routes are affected.
2. Pick a failing request's trace in Jaeger or Application Insights (Transaction search). Every log line carries the trace id, so the logs for that request are one query away.
3. Check the dead-letter queues: `<topic>.DLT` in Kafka UI, or the subscription's dead-letter queue in Azure Service Bus Explorer. Each dead-lettered message carries the error, the original topic and the attempt count.
4. Check the last deployment: `kubectl rollout history deployment/paygo-ledger`. If the alert started with it, roll back with `kubectl rollout undo deployment/paygo-ledger` and investigate afterwards.

## ErrorBudgetFastBurn
More than 1.44% of requests are failing (14.4x the 0.1% budget), over both the last hour and the last 5 minutes. At this rate the 30-day budget is gone in about two days. Page the on-call engineer.
- Database: `/health/ready` reports the database check; look for connection pool exhaustion or lock timeouts in the logs.
- Broker: the readiness check includes Kafka when it is configured; Service Bus failures show as `Service Bus error` log lines.
- A bad release: roll back first (step 4).

## ErrorBudgetSlowBurn
More than 0.6% of requests are failing over 6 hours. Not urgent, but the budget will run out in about ten days: open a ticket, find the failing route on the dashboard and fix it in normal working hours.

## LatencyP95High
The slowest 5% of requests take more than 500 ms for 10 minutes.
- Look at the slowest traces: a database span usually shows the query or the lock wait (concurrent operations on one record wait for each other by design).
- Check CPU throttling and pod count: `kubectl top pods`, and the HorizontalPodAutoscaler or KEDA scaler status.

## Replaying dead-lettered messages
Fix the cause first. Then move the messages back to the source topic or subscription. Handlers are idempotent (inbox or idempotency keys), so a message that was partly applied before it failed is safe to replay.

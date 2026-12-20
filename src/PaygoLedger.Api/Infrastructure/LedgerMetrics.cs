using System.Diagnostics.Metrics;

namespace PaygoLedger.Api.Infrastructure;

/// <summary>Business metrics exported over OpenTelemetry (OTLP), e.g. to Prometheus and Grafana.</summary>
public sealed class LedgerMetrics
{
    public const string MeterName = "PaygoLedger";
    private readonly Counter<long> _payments;
    private readonly Counter<long> _duplicates;
    private readonly Counter<long> _paidOff;
    private readonly Counter<long> _retries;

    public LedgerMetrics(IMeterFactory factory)
    {
        var meter = factory.Create(MeterName);
        _payments = meter.CreateCounter<long>("paygo.payments.applied");
        _duplicates = meter.CreateCounter<long>("paygo.payments.duplicate");
        _paidOff = meter.CreateCounter<long>("paygo.accounts.paid_off");
        _retries = meter.CreateCounter<long>("paygo.concurrency.retries");
    }

    public void PaymentApplied(string currency) => _payments.Add(1, new KeyValuePair<string, object?>("currency", currency));
    public void DuplicatePayment() => _duplicates.Add(1);
    public void AccountPaidOff() => _paidOff.Add(1);
    public void ConcurrencyRetry() => _retries.Add(1);
}

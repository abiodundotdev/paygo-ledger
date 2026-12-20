using PaygoLedger.Domain;

namespace PaygoLedger.Api.Infrastructure;

/// <summary>
/// Applies payments (from the API or Kafka) to an account stream with optimistic concurrency.
///
/// Each append states the version it read. If another payment was appended in between, the store raises
/// ConcurrencyConflictException (the unique (stream, version) index is the final guard, even across replicas). The
/// payment is then re-applied to the reloaded account, up to MaxAttempts with jitter. Two payments for one device
/// sent at the same second are both credited, each exactly once, and the stream versions stay gap-free.
/// </summary>
public sealed class LedgerService(IEventStore store, TimeProvider clock, LedgerMetrics metrics, ILogger<LedgerService> log)
{
    public const int MaxAttempts = 5;

    public sealed record Applied(bool Duplicate, PaygoAccount Account);

    public async Task<Applied?> ApplyPaymentAsync(Guid accountId, string reference, decimal amount, CancellationToken ct)
    {
        for (var attempt = 1; ; attempt++)
        {
            var history = await store.LoadAsync(accountId, ct);
            if (history.Count == 0) return null;
            var account = PaygoAccount.Rehydrate(history);
            var events = account.ApplyPayment(reference, amount, clock.GetUtcNow());
            if (events.Count == 0) { metrics.DuplicatePayment(); return new(true, account); }
            try
            {
                await store.AppendAsync(accountId, account.Version, events, ct);
            }
            catch (ConcurrencyConflictException) when (attempt < MaxAttempts)
            {
                metrics.ConcurrencyRetry();
                log.LogInformation("Account {AccountId} changed concurrently; re-applying {Reference} (attempt {Attempt})", accountId, reference, attempt);
                await Task.Delay(TimeSpan.FromMilliseconds(Random.Shared.Next(5, 25) * attempt), ct);
                continue;
            }
            foreach (var e in events) account.Apply(e);
            metrics.PaymentApplied(account.Currency);
            if (account.Status == AccountStatus.PaidOff) metrics.AccountPaidOff();
            return new(false, account);
        }
    }
}

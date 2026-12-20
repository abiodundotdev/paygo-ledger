using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using PaygoLedger.Domain;

namespace PaygoLedger.Api.Infrastructure;

/// <summary>A confirmed mobile-money collection. Customers usually pay against the device serial (the "account number" they type).</summary>
public sealed record MobileMoneyPayment(string TransactionId, string? DeviceSerial, Guid? AccountId, decimal Amount, string Currency, DateTimeOffset ReceivedAt);

/// <summary>
/// Consumes mobile-money.payments and credits the account. Idempotent on the provider's transaction id (the
/// account rejects a reference it has already applied). An unknown device or a currency mismatch is parked on the
/// dead-letter topic for the payments team to match by hand, the usual "suspense account" process.
/// </summary>
public sealed class MobileMoneyHandler(LedgerService ledger, LedgerDbContext db, IEventStore store) : IMessageHandler
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    public async Task HandleAsync(string topic, string key, string payload, CancellationToken ct)
    {
        var p = JsonSerializer.Deserialize<MobileMoneyPayment>(payload, Json) ?? throw new NonRetryableMessageException("Empty message");
        if (string.IsNullOrWhiteSpace(p.TransactionId) || p.Amount <= 0) throw new NonRetryableMessageException("Payment needs a transaction id and a positive amount.");

        var accountId = p.AccountId ?? (await db.Summaries.AsNoTracking().FirstOrDefaultAsync(s => s.DeviceSerial == p.DeviceSerial, ct))?.AccountId
            ?? throw new NonRetryableMessageException($"No account for device {p.DeviceSerial}.");
        var history = await store.LoadAsync(accountId, ct);
        if (history.Count == 0) throw new NonRetryableMessageException($"Unknown account {accountId}.");
        var currency = PaygoAccount.Rehydrate(history).Currency;
        if (!string.Equals(currency, p.Currency, StringComparison.OrdinalIgnoreCase))
            throw new NonRetryableMessageException($"Payment currency {p.Currency} does not match account currency {currency}.");
        try
        {
            await ledger.ApplyPaymentAsync(accountId, p.TransactionId, p.Amount, ct);
        }
        catch (LedgerRuleException e)
        {
            throw new NonRetryableMessageException(e.Message, e);
        }
    }
}

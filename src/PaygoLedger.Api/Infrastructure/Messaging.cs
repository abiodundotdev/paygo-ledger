using Microsoft.EntityFrameworkCore;

namespace PaygoLedger.Api.Infrastructure;

/// <summary>
/// Polls the outbox and publishes pending messages to Kafka in order. Order is kept per key: if one message for a
/// key fails, later messages for that key wait for the next pass, so consumers never see one account's events out
/// of order. Failures back off (2s, 4s, 8s ...); after MaxAttempts a message is parked for an operator.
/// Delivery is at-least-once, so consumers must be idempotent on the event-id header.
/// </summary>
public sealed class OutboxDispatcher(IServiceScopeFactory scopes, TimeProvider clock, ILogger<OutboxDispatcher> log) : BackgroundService
{
    public const int MaxAttempts = 8;
    public static TimeSpan PollInterval { get; set; } = TimeSpan.FromSeconds(1);

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try { await DispatchPendingAsync(ct); }
            catch (Exception ex) when (ex is not OperationCanceledException) { log.LogError(ex, "Outbox pass failed"); }
            await Task.Delay(PollInterval, clock, ct).ContinueWith(_ => { });
        }
    }

    public async Task<int> DispatchPendingAsync(CancellationToken ct)
    {
        using var scope = scopes.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<LedgerDbContext>();
        var producer = scope.ServiceProvider.GetRequiredService<IEventProducer>();
        var now = clock.GetUtcNow();
        var pending = await db.Outbox.Where(m => m.DispatchedAt == null && m.Attempts < MaxAttempts).OrderBy(m => m.Id).Take(100).ToListAsync(ct);
        var blockedKeys = new HashSet<string>();
        var sent = 0;
        foreach (var m in pending)
        {
            if (blockedKeys.Contains(m.Key)) continue;
            if (m.NextAttemptAt is { } next && next > now) { blockedKeys.Add(m.Key); continue; }
            try
            {
                await producer.ProduceAsync(m.Topic, m.Key, m.Payload, m.MessageId, m.Type, ct);
                m.DispatchedAt = clock.GetUtcNow();
                sent++;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                blockedKeys.Add(m.Key);
                m.Attempts++;
                m.LastError = ex.Message.Length > 1000 ? ex.Message[..1000] : ex.Message;
                m.NextAttemptAt = clock.GetUtcNow().AddSeconds(Math.Pow(2, m.Attempts));
                log.LogWarning(ex, "Publishing {MessageId} failed (attempt {Attempt})", m.MessageId, m.Attempts);
            }
        }
        await db.SaveChangesAsync(ct);
        return sent;
    }
}

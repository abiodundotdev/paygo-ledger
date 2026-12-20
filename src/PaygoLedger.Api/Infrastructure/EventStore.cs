using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using PaygoLedger.Domain;

namespace PaygoLedger.Api.Infrastructure;

/// <summary>One row per event. (StreamId, Version) is unique, which gives optimistic concurrency for free.</summary>
public sealed class StoredEvent
{
    public long Id { get; set; }
    public Guid StreamId { get; set; }
    public int Version { get; set; }
    public string Type { get; set; } = "";
    public string Data { get; set; } = "";
    public DateTimeOffset OccurredAt { get; set; }
}

/// <summary>Read model kept in step with the stream inside the same transaction (an inline projection).</summary>
public sealed class AccountSummary
{
    public Guid AccountId { get; set; }
    public string CustomerId { get; set; } = "";
    public string DeviceSerial { get; set; } = "";
    public decimal Outstanding { get; set; }
    public DateOnly PaidThrough { get; set; }
    public string Status { get; set; } = "";
    public int Version { get; set; }
}

/// <summary>Transactional outbox: rows are written in the same transaction as the events they announce.</summary>
public sealed class OutboxMessage
{
    public long Id { get; set; }
    public Guid MessageId { get; set; }
    public string Type { get; set; } = "";
    public string Topic { get; set; } = "";
    public string Key { get; set; } = "";
    public string Payload { get; set; } = "";
    public DateTimeOffset CreatedAt { get; set; }
    public DateTimeOffset? DispatchedAt { get; set; }
    public int Attempts { get; set; }
    public DateTimeOffset? NextAttemptAt { get; set; }
    public string? LastError { get; set; }
}

public sealed class LedgerTopics
{
    public string LedgerEvents { get; set; } = "paygo.ledger-events";
    public string DeviceState { get; set; } = "paygo.device-state";
}

public sealed class LedgerDbContext(DbContextOptions<LedgerDbContext> options) : DbContext(options)
{
    public DbSet<StoredEvent> Events => Set<StoredEvent>();
    public DbSet<AccountSummary> Summaries => Set<AccountSummary>();
    public DbSet<OutboxMessage> Outbox => Set<OutboxMessage>();

    protected override void OnModelCreating(ModelBuilder b)
    {
        b.Entity<StoredEvent>(e =>
        {
            e.ToTable("ledger_events");
            e.HasIndex(x => new { x.StreamId, x.Version }).IsUnique();
            e.Property(x => x.Type).HasMaxLength(64);
        });
        b.Entity<AccountSummary>(e =>
        {
            e.ToTable("account_summaries");
            e.HasKey(x => x.AccountId);
            e.HasIndex(x => x.DeviceSerial);
            e.Property(x => x.Outstanding).HasPrecision(18, 2);
        });
        b.Entity<OutboxMessage>(e =>
        {
            e.ToTable("outbox_messages");
            e.HasIndex(x => x.DispatchedAt);
            e.HasIndex(x => x.MessageId).IsUnique();
        });
    }
}

public sealed class ConcurrencyConflictException(Guid streamId, int expected)
    : Exception($"Stream {streamId} changed after version {expected}; reload and retry.");

public interface IEventStore
{
    Task<IReadOnlyList<LedgerEvent>> LoadAsync(Guid streamId, CancellationToken ct);
    Task AppendAsync(Guid streamId, int expectedVersion, IReadOnlyList<LedgerEvent> events, CancellationToken ct);
}

/// <summary>
/// Event store on EF Core. AppendAsync writes, in one transaction: the new events, the read-model summary, and outbox
/// rows for Kafka (every ledger event, plus a device-state message when the paid-through date or status changed).
/// </summary>
public sealed class EfEventStore(LedgerDbContext db, LedgerTopics topics) : IEventStore
{
    private static readonly Dictionary<string, Type> Types = new[]
    {
        typeof(AccountOpened), typeof(PaymentApplied), typeof(PaymentReversed), typeof(AccountPaidOff),
    }.ToDictionary(t => t.Name);

    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    public async Task<IReadOnlyList<LedgerEvent>> LoadAsync(Guid streamId, CancellationToken ct)
    {
        var rows = await db.Events.AsNoTracking().Where(e => e.StreamId == streamId)
            .OrderBy(e => e.Version).ToListAsync(ct);
        return rows.Select(r => (LedgerEvent)JsonSerializer.Deserialize(r.Data, Types[r.Type], Json)!).ToList();
    }

    public async Task AppendAsync(Guid streamId, int expectedVersion, IReadOnlyList<LedgerEvent> events, CancellationToken ct)
    {
        if (events.Count == 0) return;
        await using var tx = await db.Database.BeginTransactionAsync(ct);
        var current = await db.Events.Where(e => e.StreamId == streamId).MaxAsync(e => (int?)e.Version, ct) ?? 0;
        if (current != expectedVersion) throw new ConcurrencyConflictException(streamId, expectedVersion);

        var version = expectedVersion;
        foreach (var e in events)
            db.Events.Add(new StoredEvent
            {
                StreamId = streamId, Version = ++version, Type = e.GetType().Name,
                Data = JsonSerializer.Serialize(e, e.GetType(), Json), OccurredAt = e.OccurredAt,
            });

        // Inline projection: replay the full stream (history + new events) and upsert the summary.
        var history = (await LoadAsync(streamId, ct)).Concat(events);
        var account = PaygoAccount.Rehydrate(history);
        var summary = await db.Summaries.FindAsync([streamId], ct);
        var deviceChanged = summary is null || summary.PaidThrough != account.PaidThrough || summary.Status != account.Status.ToString();
        if (summary is null) db.Summaries.Add(summary = new AccountSummary { AccountId = streamId });
        summary.CustomerId = account.CustomerId; summary.DeviceSerial = account.DeviceSerial;
        summary.Outstanding = account.Outstanding; summary.PaidThrough = account.PaidThrough;
        summary.Status = account.Status.ToString(); summary.Version = account.Version;

        var now = events[^1].OccurredAt;
        foreach (var e in events)
            Outbox(topics.LedgerEvents, streamId.ToString(), e.GetType().Name, JsonSerializer.Serialize(e, e.GetType(), Json), now);
        if (deviceChanged) // the device-management service turns this into an unlock token or a lock command
            Outbox(topics.DeviceState, account.DeviceSerial, "DeviceStateChanged", JsonSerializer.Serialize(new
            {
                accountId = streamId, account.DeviceSerial, paidThrough = account.PaidThrough, status = account.Status.ToString(),
                released = account.Status == AccountStatus.PaidOff,
            }, Json), now);

        try
        {
            await db.SaveChangesAsync(ct);
            await tx.CommitAsync(ct);
        }
        catch (DbUpdateException) // unique (StreamId, Version) violated by a concurrent writer
        {
            throw new ConcurrencyConflictException(streamId, expectedVersion);
        }
        finally
        {
            db.ChangeTracker.Clear();
        }
    }

    private void Outbox(string topic, string key, string type, string payload, DateTimeOffset at) =>
        db.Outbox.Add(new OutboxMessage { MessageId = Guid.NewGuid(), Topic = topic, Key = key, Type = type, Payload = payload, CreatedAt = at });
}

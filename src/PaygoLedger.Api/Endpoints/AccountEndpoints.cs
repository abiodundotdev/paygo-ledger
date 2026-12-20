using Microsoft.EntityFrameworkCore;
using PaygoLedger.Api.Infrastructure;
using PaygoLedger.Domain;

namespace PaygoLedger.Api.Endpoints;

public sealed record OpenAccountRequest(string CustomerId, string DeviceSerial, decimal DevicePrice, decimal Deposit, decimal DailyRate, string Currency);
public sealed record PaymentRequest(string Reference, decimal Amount);
public sealed record AccountView(Guid Id, string CustomerId, string DeviceSerial, string Currency, decimal DevicePrice,
    decimal TotalPaid, decimal Outstanding, decimal DailyRate, DateOnly PaidThrough, string Status, string DeviceState, int Version);
public sealed record PaymentResult(bool Duplicate, AccountView Account);

public static class AccountEndpoints
{
    public static void MapAccountEndpoints(this IEndpointRouteBuilder app)
    {
        var g = app.MapGroup("/accounts").WithTags("Accounts");

        g.MapPost("/", async (OpenAccountRequest r, IEventStore store, TimeProvider clock, CancellationToken ct) =>
        {
            var id = Guid.NewGuid();
            var opened = PaygoAccount.Open(id, r.CustomerId, r.DeviceSerial, r.DevicePrice, r.Deposit, r.DailyRate, r.Currency, clock.GetUtcNow());
            await store.AppendAsync(id, 0, [opened], ct);
            return Results.Created($"/accounts/{id}", View(PaygoAccount.Rehydrate([opened]), clock));
        });

        g.MapGet("/{id:guid}", async (Guid id, IEventStore store, TimeProvider clock, CancellationToken ct) =>
        {
            var history = await store.LoadAsync(id, ct);
            return history.Count == 0 ? Results.NotFound() : Results.Ok(View(PaygoAccount.Rehydrate(history), clock));
        });

        g.MapGet("/{id:guid}/events", async (Guid id, IEventStore store, CancellationToken ct) =>
        {
            var history = await store.LoadAsync(id, ct);
            return history.Count == 0 ? Results.NotFound() : Results.Ok(history.Select(e => new { type = e.GetType().Name, e.OccurredAt, data = (object)e }));
        });

        // Mobile-money webhooks retry, so the provider reference is the idempotency key.
        g.MapPost("/{id:guid}/payments", async (Guid id, PaymentRequest r, LedgerService ledger, TimeProvider clock, CancellationToken ct) =>
            await ledger.ApplyPaymentAsync(id, r.Reference, r.Amount, ct) is { } applied
                ? Results.Ok(new PaymentResult(applied.Duplicate, View(applied.Account, clock)))
                : Results.NotFound());

        g.MapPost("/{id:guid}/payments/{reference}/reversal", async (Guid id, string reference, IEventStore store, TimeProvider clock, CancellationToken ct) =>
        {
            var history = await store.LoadAsync(id, ct);
            if (history.Count == 0) return Results.NotFound();
            var account = PaygoAccount.Rehydrate(history);
            var events = account.ReversePayment(reference, clock.GetUtcNow());
            await store.AppendAsync(id, account.Version, events, ct);
            foreach (var e in events) account.Apply(e);
            return Results.Ok(View(account, clock));
        });

        // Devices poll this (or receive it by SMS token) to decide whether to stay unlocked.
        app.MapGet("/devices/{serial}/state", async (string serial, LedgerDbContext db, TimeProvider clock, CancellationToken ct) =>
        {
            var s = await db.Summaries.AsNoTracking().FirstOrDefaultAsync(x => x.DeviceSerial == serial, ct);
            if (s is null) return Results.NotFound();
            var today = DateOnly.FromDateTime(clock.GetUtcNow().UtcDateTime);
            var state = s.Status == nameof(AccountStatus.PaidOff) ? DeviceState.Released : today <= s.PaidThrough ? DeviceState.Unlocked : DeviceState.Locked;
            return Results.Ok(new { serial, state = state.ToString(), s.PaidThrough });
        }).WithTags("Devices");
    }

    private static AccountView View(PaygoAccount a, TimeProvider clock) =>
        new(a.Id, a.CustomerId, a.DeviceSerial, a.Currency, a.DevicePrice, a.TotalPaid, a.Outstanding, a.DailyRate, a.PaidThrough,
            a.Status.ToString(), a.DeviceStateOn(DateOnly.FromDateTime(clock.GetUtcNow().UtcDateTime)).ToString(), a.Version);
}

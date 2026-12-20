using System.Net;
using System.Net.Http.Json;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Time.Testing;
using PaygoLedger.Api.Endpoints;
using PaygoLedger.Api.Infrastructure;
using PaygoLedger.Domain;

namespace PaygoLedger.Tests;

public sealed record SentEvent(string Topic, string Key, string Payload, string Type);

public sealed class FakeProducer : IEventProducer
{
    public System.Collections.Concurrent.ConcurrentQueue<SentEvent> Sent { get; } = new();
    public Task ProduceAsync(string topic, string key, string payload, Guid eventId, string eventType, CancellationToken ct,
        IReadOnlyDictionary<string, string>? extraHeaders = null)
    {
        Sent.Enqueue(new(topic, key, payload, eventType));
        return Task.CompletedTask;
    }
}

public sealed class LedgerApiFactory : WebApplicationFactory<Program>
{
    public FakeTimeProvider Clock { get; } = new(new DateTimeOffset(2026, 1, 1, 9, 0, 0, TimeSpan.Zero));
    public FakeProducer Producer { get; } = new();
    private readonly string _db = Path.Combine(Path.GetTempPath(), $"paygo-{Guid.NewGuid():N}.db");

    protected override void ConfigureWebHost(IWebHostBuilder builder)
    {
        builder.UseSetting("Database:Provider", "Sqlite");
        builder.UseSetting("ConnectionStrings:Ledger", $"Data Source={_db}");
        builder.UseSetting("Outbox:Enabled", "false");
        builder.ConfigureServices(s =>
        {
            s.RemoveAll<TimeProvider>(); s.AddSingleton<TimeProvider>(Clock);
            s.RemoveAll<IEventProducer>(); s.AddSingleton<IEventProducer>(Producer);
        });
    }
}

public class ApiTests(LedgerApiFactory factory) : IClassFixture<LedgerApiFactory>
{
    private readonly HttpClient _http = factory.CreateClient();

    private async Task<AccountView> OpenAsync(string serial)
    {
        var res = await _http.PostAsJsonAsync("/accounts", new OpenAccountRequest("cus-9", serial, 5_000m, 500m, 50m, "NGN"));
        Assert.Equal(HttpStatusCode.Created, res.StatusCode);
        return (await res.Content.ReadFromJsonAsync<AccountView>())!;
    }

    [Fact]
    public async Task Payment_flow_updates_account_and_device_state()
    {
        var acc = await OpenAsync("SN-API-1");
        var pay = await _http.PostAsJsonAsync($"/accounts/{acc.Id}/payments", new PaymentRequest("ref-1", 150m));
        var result = (await pay.Content.ReadFromJsonAsync<PaymentResult>())!;
        Assert.False(result.Duplicate);
        Assert.Equal(4_350m, result.Account.Outstanding);

        var retry = (await (await _http.PostAsJsonAsync($"/accounts/{acc.Id}/payments", new PaymentRequest("ref-1", 150m))).Content.ReadFromJsonAsync<PaymentResult>())!;
        Assert.True(retry.Duplicate);
        Assert.Equal(4_350m, retry.Account.Outstanding);

        var device = await _http.GetFromJsonAsync<Dictionary<string, object>>("/devices/SN-API-1/state");
        Assert.Equal("Unlocked", device!["state"].ToString());

        var events = await _http.GetFromJsonAsync<List<Dictionary<string, object>>>($"/accounts/{acc.Id}/events");
        Assert.Equal(["AccountOpened", "PaymentApplied"], events!.Select(e => e["type"].ToString()));
    }

    [Fact]
    public async Task Business_rule_violations_return_problem_details()
    {
        var res = await _http.PostAsJsonAsync("/accounts", new OpenAccountRequest("cus-9", "SN-BAD", 100m, 500m, 50m, "NGN"));
        Assert.Equal(HttpStatusCode.UnprocessableEntity, res.StatusCode);
        Assert.Equal("application/problem+json", res.Content.Headers.ContentType?.MediaType);
    }

    [Fact]
    public async Task Stale_writer_gets_a_concurrency_conflict()
    {
        var acc = await OpenAsync("SN-API-2");
        using var scope = factory.Services.CreateScope();
        var store = scope.ServiceProvider.GetRequiredService<IEventStore>();
        var history = await store.LoadAsync(acc.Id, default);
        var a = PaygoAccount.Rehydrate(history);
        await store.AppendAsync(acc.Id, a.Version, a.ApplyPayment("first", 50m, factory.Clock.GetUtcNow()), default);
        await Assert.ThrowsAsync<ConcurrencyConflictException>(() =>
            store.AppendAsync(acc.Id, a.Version, a.ApplyPayment("second", 50m, factory.Clock.GetUtcNow()), default));
    }

    [Fact]
    public async Task Health_endpoints_report_healthy()
    {
        Assert.Equal(HttpStatusCode.OK, (await _http.GetAsync("/health/live")).StatusCode);
        Assert.Equal(HttpStatusCode.OK, (await _http.GetAsync("/health/ready")).StatusCode);
    }

    [Fact]
    public async Task Parallel_payments_to_one_device_are_all_credited_once_with_no_version_gaps()
    {
        var acc = await OpenAsync("SN-RACE");
        var tasks = Enumerable.Range(1, 8).Select(i => _http.PostAsJsonAsync($"/accounts/{acc.Id}/payments", new PaymentRequest($"race-{i}", 100m))).ToList();
        foreach (var t in tasks) Assert.Equal(HttpStatusCode.OK, (await t).StatusCode);

        var view = (await _http.GetFromJsonAsync<AccountView>($"/accounts/{acc.Id}"))!;
        Assert.Equal(500m + 8 * 100m, view.TotalPaid);
        using var scope = factory.Services.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<LedgerDbContext>();
        var versions = db.Events.Where(e => e.StreamId == acc.Id).Select(e => e.Version).OrderBy(v => v).ToList();
        Assert.Equal(Enumerable.Range(1, versions.Count), versions);
    }

    [Fact]
    public async Task Mobile_money_payments_from_kafka_are_credited_by_device_serial_and_published()
    {
        var acc = await OpenAsync("SN-MM-1");
        var worker = factory.Services.GetRequiredService<KafkaConsumerWorker<MobileMoneyHandler>>();
        var msg = """{"transactionId":"MPESA-QX1","deviceSerial":"SN-MM-1","amount":150,"currency":"NGN","receivedAt":"2026-01-01T10:00:00Z"}""";
        Assert.Equal(ProcessOutcome.Handled, await worker.ProcessAsync("mobile-money.payments", "SN-MM-1", msg, null, default));
        Assert.Equal(ProcessOutcome.Handled, await worker.ProcessAsync("mobile-money.payments", "SN-MM-1", msg, null, default)); // redelivered
        Assert.Equal(650m, (await _http.GetFromJsonAsync<AccountView>($"/accounts/{acc.Id}"))!.TotalPaid);

        var unknown = """{"transactionId":"MPESA-QX2","deviceSerial":"SN-NOPE","amount":150,"currency":"NGN","receivedAt":"2026-01-01T10:00:00Z"}""";
        Assert.Equal(ProcessOutcome.DeadLettered, await worker.ProcessAsync("mobile-money.payments", "SN-NOPE", unknown, null, default));

        await factory.Services.GetRequiredService<OutboxDispatcher>().DispatchPendingAsync(default);
        Assert.Contains(factory.Producer.Sent, e => e.Topic == "paygo.ledger-events" && e.Key == acc.Id.ToString() && e.Type == "PaymentApplied");
        Assert.Contains(factory.Producer.Sent, e => e.Topic == "paygo.device-state" && e.Key == "SN-MM-1");
        Assert.Single(factory.Producer.Sent, e => e.Topic == "mobile-money.payments.DLT");
    }
}

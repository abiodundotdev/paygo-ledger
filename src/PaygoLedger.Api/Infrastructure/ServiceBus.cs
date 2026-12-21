using System.Collections.Concurrent;
using System.Text.Json;
using Azure.Identity;
using Azure.Messaging.ServiceBus;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace PaygoLedger.Api.Infrastructure;

/// <summary>
/// Azure Service Bus settings. Set ConnectionString (local, emulator) or FullyQualifiedNamespace (Azure, signed in with
/// the pod's managed identity through AKS workload identity, no secrets). When either is set, Service Bus replaces
/// Kafka as the transport: the same handlers, the same outbox, a different broker.
/// </summary>
public sealed class ServiceBusOptions
{
    public string? ConnectionString { get; set; }
    public string? FullyQualifiedNamespace { get; set; }
    public string SubscriptionName { get; set; } = "paygo-ledger";
    public int MaxConcurrentCalls { get; set; } = 8;
    public int PrefetchCount { get; set; } = 20;
    public bool Enabled => !string.IsNullOrWhiteSpace(ConnectionString) || !string.IsNullOrWhiteSpace(FullyQualifiedNamespace);

    public ServiceBusClient CreateClient() => !string.IsNullOrWhiteSpace(ConnectionString)
        ? new ServiceBusClient(ConnectionString)
        : new ServiceBusClient(FullyQualifiedNamespace, new DefaultAzureCredential());
}

/// <summary>
/// Publishes to Service Bus topics. MessageId is the event id, so Service Bus duplicate detection (enabled on every topic
/// in deploy/azure) drops a message the outbox publishes twice. The partition key keeps one aggregate's messages together.
/// </summary>
public sealed class ServiceBusEventProducer(ServiceBusClient client) : IEventProducer, IAsyncDisposable
{
    private readonly ConcurrentDictionary<string, ServiceBusSender> _senders = new();

    public Task ProduceAsync(string topic, string key, string payload, Guid eventId, string eventType, CancellationToken ct,
        IReadOnlyDictionary<string, string>? extraHeaders = null)
    {
        var message = new ServiceBusMessage(payload)
        {
            MessageId = eventId.ToString(), Subject = eventType, ContentType = "application/json", PartitionKey = key,
        };
        message.ApplicationProperties["key"] = key;
        if (extraHeaders is not null)
            foreach (var (name, value) in extraHeaders) message.ApplicationProperties[name] = value;
        return _senders.GetOrAdd(topic, client.CreateSender).SendMessageAsync(message, ct);
    }

    public async ValueTask DisposeAsync()
    {
        foreach (var sender in _senders.Values) await sender.DisposeAsync();
    }
}

public enum Settlement { Complete, DeadLetter, Abandon }

public sealed record SettlementDecision(Settlement Settlement, string? Reason = null);

/// <summary>
/// Consumes Service Bus topic subscriptions with peek-lock and explicit settlement:
/// handled → Complete; unreadable or invalid (retrying cannot help) → DeadLetter at once with the reason;
/// anything else (database down, timeout) → Abandon, so Service Bus redelivers and dead-letters by itself after the
/// subscription's MaxDeliveryCount. Handlers are the same IMessageHandler classes the Kafka consumer uses.
/// </summary>
public sealed class ServiceBusConsumerWorker<THandler>(
    IServiceScopeFactory scopes, ServiceBusOptions options, string[] topics, ILogger<ServiceBusConsumerWorker<THandler>> log)
    : BackgroundService where THandler : IMessageHandler
{
    public async Task<SettlementDecision> ProcessAsync(string topic, string key, string body, CancellationToken ct)
    {
        using var scope = scopes.CreateScope();
        try
        {
            await scope.ServiceProvider.GetRequiredService<THandler>().HandleAsync(topic, key, body, ct);
            return new(Settlement.Complete);
        }
        catch (Exception e) when (e is NonRetryableMessageException or JsonException)
        {
            return new(Settlement.DeadLetter, e.Message);
        }
        catch (Exception e) when (e is not OperationCanceledException)
        {
            log.LogWarning(e, "Handling a message from {Topic} failed; abandoning it for redelivery", topic);
            return new(Settlement.Abandon, e.Message);
        }
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await using var client = options.CreateClient();
        var processors = new List<ServiceBusProcessor>();
        foreach (var topic in topics)
        {
            var processor = client.CreateProcessor(topic, options.SubscriptionName, new ServiceBusProcessorOptions
            {
                AutoCompleteMessages = false, MaxConcurrentCalls = options.MaxConcurrentCalls, PrefetchCount = options.PrefetchCount,
            });
            processor.ProcessMessageAsync += async args =>
            {
                var m = args.Message;
                var key = m.ApplicationProperties.TryGetValue("key", out var k) ? k?.ToString() ?? "" : m.PartitionKey ?? "";
                var decision = await ProcessAsync(topic, key, m.Body.ToString(), args.CancellationToken);
                switch (decision.Settlement)
                {
                    case Settlement.Complete: await args.CompleteMessageAsync(m, args.CancellationToken); break;
                    case Settlement.DeadLetter:
                        await args.DeadLetterMessageAsync(m, "NonRetryable", decision.Reason, args.CancellationToken); break;
                    default: await args.AbandonMessageAsync(m, cancellationToken: args.CancellationToken); break;
                }
            };
            processor.ProcessErrorAsync += args =>
            {
                log.LogError(args.Exception, "Service Bus error on {Entity} ({Source})", args.EntityPath, args.ErrorSource);
                return Task.CompletedTask;
            };
            processors.Add(processor);
            await processor.StartProcessingAsync(stoppingToken);
        }
        try { await Task.Delay(Timeout.Infinite, stoppingToken); }
        catch (OperationCanceledException) { }
        foreach (var p in processors) { await p.StopProcessingAsync(); await p.DisposeAsync(); }
    }
}

public static class ServiceBusRegistration
{
    /// <summary>
    /// Call after AddKafkaMessaging. When Service Bus is configured it becomes the transport for both publishing and
    /// consuming; otherwise nothing changes and Kafka stays in charge.
    /// </summary>
    public static IServiceCollection AddServiceBusTransport<THandler>(this IServiceCollection services, IConfiguration config, params string[] topics)
        where THandler : class, IMessageHandler
    {
        var options = config.GetSection("ServiceBus").Get<ServiceBusOptions>() ?? new ServiceBusOptions();
        services.AddSingleton(options);
        services.TryAddScoped<THandler>();
        services.AddSingleton(sp => new ServiceBusConsumerWorker<THandler>(
            sp.GetRequiredService<IServiceScopeFactory>(), options, topics, sp.GetRequiredService<ILogger<ServiceBusConsumerWorker<THandler>>>()));
        if (!options.Enabled) return services;

        services.TryAddSingleton(_ => options.CreateClient());
        services.Replace(ServiceDescriptor.Singleton<IEventProducer>(sp => new ServiceBusEventProducer(sp.GetRequiredService<ServiceBusClient>())));
        if (config["ServiceBus:ConsumersEnabled"] != "false")
            services.AddHostedService(sp => sp.GetRequiredService<ServiceBusConsumerWorker<THandler>>());
        return services;
    }
}

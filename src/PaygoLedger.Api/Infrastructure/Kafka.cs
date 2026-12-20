using System.Diagnostics;
using System.Text;
using Confluent.Kafka;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace PaygoLedger.Api.Infrastructure;

/// <summary>
/// Kafka settings ("Kafka" section). With no BootstrapServers the service runs without a broker: events are logged
/// instead of sent and no consumer starts (local runs and tests). The SASL settings let the same code run against a
/// managed broker, for example Confluent Cloud or Azure Event Hubs' Kafka endpoint (SecurityProtocol SaslSsl,
/// SaslMechanism Plain).
/// </summary>
public sealed class KafkaOptions
{
    public string? BootstrapServers { get; set; }
    public string ClientId { get; set; } = "paygo-ledger";
    public string GroupId { get; set; } = "paygo-ledger";
    public string? SecurityProtocol { get; set; }
    public string? SaslMechanism { get; set; }
    public string? SaslUsername { get; set; }
    public string? SaslPassword { get; set; }
    public int MaxAttempts { get; set; } = 5;
    public bool Enabled => !string.IsNullOrWhiteSpace(BootstrapServers);

    internal T Apply<T>(T c) where T : ClientConfig
    {
        c.BootstrapServers = BootstrapServers;
        c.ClientId = ClientId;
        if (SecurityProtocol is not null) c.SecurityProtocol = Enum.Parse<Confluent.Kafka.SecurityProtocol>(SecurityProtocol, true);
        if (SaslMechanism is not null) c.SaslMechanism = Enum.Parse<Confluent.Kafka.SaslMechanism>(SaslMechanism, true);
        c.SaslUsername = SaslUsername;
        c.SaslPassword = SaslPassword;
        return c;
    }
}

/// <summary>W3C trace context over Kafka headers, so one trace follows a request through every service it touches.</summary>
public static class KafkaTelemetry
{
    public const string SourceName = "paygo-ledger.Kafka";
    public static readonly ActivitySource Source = new(SourceName);

    public static void Inject(Activity? activity, Headers headers)
    {
        if (activity?.Id is null) return;
        headers.Add("traceparent", Encoding.UTF8.GetBytes(activity.Id));
        if (!string.IsNullOrEmpty(activity.TraceStateString)) headers.Add("tracestate", Encoding.UTF8.GetBytes(activity.TraceStateString));
    }

    public static ActivityContext Extract(Headers? headers)
    {
        if (headers is null || !headers.TryGetLastBytes("traceparent", out var parent)) return default;
        string? state = headers.TryGetLastBytes("tracestate", out var s) ? Encoding.UTF8.GetString(s) : null;
        return ActivityContext.TryParse(Encoding.UTF8.GetString(parent), state, out var ctx) ? ctx : default;
    }

    public static string? Header(Headers? headers, string name) =>
        headers is not null && headers.TryGetLastBytes(name, out var b) ? Encoding.UTF8.GetString(b) : null;
}

public interface IEventProducer
{
    /// <summary>Publishes one event. The key decides the partition, so all events with one key stay in order.</summary>
    Task ProduceAsync(string topic, string key, string payload, Guid eventId, string eventType, CancellationToken ct,
        IReadOnlyDictionary<string, string>? extraHeaders = null);
}

/// <summary>Idempotent producer (acks=all, enable.idempotence): a retried send is never written twice to a partition.</summary>
public sealed class KafkaEventProducer : IEventProducer, IDisposable
{
    private readonly IProducer<string, string> _producer;

    public KafkaEventProducer(KafkaOptions options) =>
        _producer = new ProducerBuilder<string, string>(options.Apply(new ProducerConfig
        {
            EnableIdempotence = true, Acks = Acks.All, LingerMs = 5, MessageTimeoutMs = 30_000,
        })).Build();

    public async Task ProduceAsync(string topic, string key, string payload, Guid eventId, string eventType, CancellationToken ct,
        IReadOnlyDictionary<string, string>? extraHeaders = null)
    {
        using var activity = KafkaTelemetry.Source.StartActivity($"{topic} publish", ActivityKind.Producer);
        activity?.SetTag("messaging.system", "kafka");
        activity?.SetTag("messaging.destination.name", topic);
        activity?.SetTag("messaging.kafka.message.key", key);
        activity?.SetTag("messaging.message.id", eventId.ToString());
        var headers = new Headers
        {
            { "event-id", Encoding.UTF8.GetBytes(eventId.ToString()) },
            { "event-type", Encoding.UTF8.GetBytes(eventType) },
        };
        if (extraHeaders is not null) foreach (var (k, v) in extraHeaders) headers.Add(k, Encoding.UTF8.GetBytes(v));
        KafkaTelemetry.Inject(activity, headers);
        await _producer.ProduceAsync(topic, new Message<string, string> { Key = key, Value = payload, Headers = headers }, ct);
    }

    public void Dispose()
    {
        _producer.Flush(TimeSpan.FromSeconds(10));
        _producer.Dispose();
    }
}

/// <summary>Used when no broker is configured: logs instead of sending.</summary>
public sealed class LoggingEventProducer(ILogger<LoggingEventProducer> log) : IEventProducer
{
    public Task ProduceAsync(string topic, string key, string payload, Guid eventId, string eventType, CancellationToken ct,
        IReadOnlyDictionary<string, string>? extraHeaders = null)
    {
        log.LogInformation("Kafka disabled; would publish {EventType} {EventId} to {Topic} with key {Key}", eventType, eventId, topic, key);
        return Task.CompletedTask;
    }
}

/// <summary>Thrown by a handler for a message that retrying can never fix (bad data, unknown entity): it goes straight to the dead-letter topic.</summary>
public sealed class NonRetryableMessageException(string message, Exception? inner = null) : Exception(message, inner);

public interface IMessageHandler
{
    Task HandleAsync(string topic, string key, string payload, CancellationToken ct);
}

public enum ProcessOutcome { Handled, DeadLettered }

/// <summary>
/// Consumes topics for one handler. Offsets are committed only after the handler has finished (at-least-once), so
/// handlers must be idempotent. Transient failures are retried with exponential back-off; a non-retryable failure,
/// a malformed message, or MaxAttempts failures send the message to "&lt;topic&gt;.DLT" with the error in a header, so one
/// bad message never blocks its partition. Each handler call runs in its own DI scope and its own consumer span,
/// linked to the producer's trace.
/// </summary>
public sealed class KafkaConsumerWorker<THandler>(
    KafkaOptions options, string[] topics, IServiceScopeFactory scopes, IEventProducer deadLetters,
    ILogger<KafkaConsumerWorker<THandler>> log) : BackgroundService where THandler : IMessageHandler
{
    public static TimeSpan BaseDelay { get; set; } = TimeSpan.FromMilliseconds(200);

    protected override Task ExecuteAsync(CancellationToken stop) =>
        Task.Factory.StartNew(() => RunAsync(stop), stop, TaskCreationOptions.LongRunning, TaskScheduler.Default).Unwrap();

    private async Task RunAsync(CancellationToken stop)
    {
        var config = options.Apply(new ConsumerConfig
        {
            GroupId = options.GroupId, EnableAutoCommit = false, AutoOffsetReset = AutoOffsetReset.Earliest,
            PartitionAssignmentStrategy = PartitionAssignmentStrategy.CooperativeSticky,
        });
        using var consumer = new ConsumerBuilder<string, string>(config).Build();
        consumer.Subscribe(topics);
        log.LogInformation("Consuming {Topics} as group {Group}", string.Join(",", topics), options.GroupId);
        try
        {
            while (!stop.IsCancellationRequested)
            {
                ConsumeResult<string, string>? r;
                try { r = consumer.Consume(stop); }
                catch (ConsumeException e) { log.LogError(e, "Consume failed"); continue; }
                catch (OperationCanceledException) { break; }
                if (r?.Message is null) continue;
                await ProcessAsync(r.Topic, r.Message.Key ?? "", r.Message.Value, r.Message.Headers, stop);
                consumer.Commit(r);
            }
        }
        finally
        {
            consumer.Close(); // leave the group cleanly so partitions move to other replicas at once
        }
    }

    public async Task<ProcessOutcome> ProcessAsync(string topic, string key, string payload, Headers? headers, CancellationToken ct)
    {
        for (var attempt = 1; ; attempt++)
        {
            using var activity = KafkaTelemetry.Source.StartActivity($"{topic} process", ActivityKind.Consumer, KafkaTelemetry.Extract(headers));
            activity?.SetTag("messaging.system", "kafka");
            activity?.SetTag("messaging.destination.name", topic);
            activity?.SetTag("messaging.kafka.message.key", key);
            activity?.SetTag("messaging.consumer.group.name", options.GroupId);
            try
            {
                using var scope = scopes.CreateScope();
                await scope.ServiceProvider.GetRequiredService<THandler>().HandleAsync(topic, key, payload, ct);
                return ProcessOutcome.Handled;
            }
            catch (Exception ex) when (ex is NonRetryableMessageException or System.Text.Json.JsonException || attempt >= options.MaxAttempts)
            {
                activity?.SetStatus(ActivityStatusCode.Error, ex.Message);
                log.LogError(ex, "Dead-lettering message from {Topic} with key {Key} after {Attempt} attempt(s)", topic, key, attempt);
                var eventId = Guid.TryParse(KafkaTelemetry.Header(headers, "event-id"), out var id) ? id : Guid.NewGuid();
                await deadLetters.ProduceAsync($"{topic}.DLT", key, payload, eventId, KafkaTelemetry.Header(headers, "event-type") ?? "unknown", ct,
                    new Dictionary<string, string> { ["error"] = ex.GetType().Name + ": " + ex.Message, ["original-topic"] = topic, ["attempts"] = attempt.ToString() });
                return ProcessOutcome.DeadLettered;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                activity?.SetStatus(ActivityStatusCode.Error, ex.Message);
                log.LogWarning(ex, "Attempt {Attempt} failed for {Topic} key {Key}; retrying", attempt, topic, key);
                await Task.Delay(BaseDelay * Math.Pow(2, attempt - 1), ct);
            }
        }
    }
}

/// <summary>Readiness check: the broker answers a metadata request within 3 seconds.</summary>
public sealed class KafkaHealthCheck(KafkaOptions options) : IHealthCheck
{
    public Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken ct = default)
    {
        try
        {
            using var admin = new AdminClientBuilder(options.Apply(new AdminClientConfig())).Build();
            var meta = admin.GetMetadata(TimeSpan.FromSeconds(3));
            return Task.FromResult(HealthCheckResult.Healthy($"{meta.Brokers.Count} broker(s)"));
        }
        catch (Exception e)
        {
            return Task.FromResult(HealthCheckResult.Unhealthy("Kafka unreachable", e));
        }
    }
}

public static class KafkaRegistration
{
    public static IServiceCollection AddKafkaMessaging(this IServiceCollection services, IConfiguration config)
    {
        var options = config.GetSection("Kafka").Get<KafkaOptions>() ?? new KafkaOptions();
        services.AddSingleton(options);
        if (options.Enabled)
        {
            services.AddSingleton<IEventProducer>(_ => new KafkaEventProducer(options));
            services.AddHealthChecks().AddCheck<KafkaHealthCheck>("kafka", tags: ["ready"]);
        }
        else services.AddSingleton<IEventProducer, LoggingEventProducer>();
        return services;
    }

    /// <summary>Registers the handler, and a consumer for it when a broker is configured.</summary>
    public static IServiceCollection AddKafkaConsumer<THandler>(this IServiceCollection services, IConfiguration config, params string[] topics)
        where THandler : class, IMessageHandler
    {
        services.AddScoped<THandler>();
        services.AddSingleton(sp => new KafkaConsumerWorker<THandler>(sp.GetRequiredService<KafkaOptions>(), topics,
            sp.GetRequiredService<IServiceScopeFactory>(), sp.GetRequiredService<IEventProducer>(), sp.GetRequiredService<ILogger<KafkaConsumerWorker<THandler>>>()));
        var options = config.GetSection("Kafka").Get<KafkaOptions>() ?? new KafkaOptions();
        if (options.Enabled && config["Kafka:ConsumersEnabled"] != "false")
            services.AddHostedService(sp => sp.GetRequiredService<KafkaConsumerWorker<THandler>>());
        return services;
    }
}

using System.Text.Json;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using PaygoLedger.Api.Infrastructure;

namespace PaygoLedger.Tests;

public class ServiceBusTransportTests
{
    public sealed class ProbeHandler : IMessageHandler
    {
        public Task HandleAsync(string topic, string key, string payload, CancellationToken ct)
        {
            if (payload == "poison") throw new NonRetryableMessageException("invalid message");
            if (payload == "down") throw new TimeoutException("database timeout");
            JsonDocument.Parse(payload).Dispose(); // unreadable JSON throws JsonException
            return Task.CompletedTask;
        }
    }

    private static ServiceBusConsumerWorker<ProbeHandler> Worker()
    {
        var sp = new ServiceCollection().AddScoped<ProbeHandler>().BuildServiceProvider();
        return new(sp.GetRequiredService<IServiceScopeFactory>(), new ServiceBusOptions(), ["mobile-money.payments"], NullLogger<ServiceBusConsumerWorker<ProbeHandler>>.Instance);
    }

    [Fact]
    public async Task Messages_are_completed_dead_lettered_or_abandoned_by_outcome()
    {
        var w = Worker();
        Assert.Equal(Settlement.Complete, (await w.ProcessAsync("mobile-money.payments", "k", "{}", default)).Settlement);
        Assert.Equal(Settlement.DeadLetter, (await w.ProcessAsync("mobile-money.payments", "k", "poison", default)).Settlement);
        Assert.Equal(Settlement.DeadLetter, (await w.ProcessAsync("mobile-money.payments", "k", "{broken", default)).Settlement);
        var transient = await w.ProcessAsync("mobile-money.payments", "k", "down", default);
        Assert.Equal(Settlement.Abandon, transient.Settlement); // Service Bus redelivers, then dead-letters after MaxDeliveryCount
    }

    [Fact]
    public void Service_Bus_replaces_Kafka_only_when_configured()
    {
        static IEventProducer Producer(Dictionary<string, string?> settings)
        {
            var config = new ConfigurationBuilder().AddInMemoryCollection(settings).Build();
            var services = new ServiceCollection().AddLogging();
            services.AddKafkaMessaging(config);
            services.AddServiceBusTransport<ProbeHandler>(config, "mobile-money.payments");
            return services.BuildServiceProvider().GetRequiredService<IEventProducer>();
        }
        Assert.IsType<ServiceBusEventProducer>(Producer(new()
        {
            ["ServiceBus:ConnectionString"] = "Endpoint=sb://example.servicebus.windows.net/;SharedAccessKeyName=test;SharedAccessKey=dGVzdA==",
            ["ServiceBus:ConsumersEnabled"] = "false",
        }));
        Assert.IsNotType<ServiceBusEventProducer>(Producer(new()));
    }
}

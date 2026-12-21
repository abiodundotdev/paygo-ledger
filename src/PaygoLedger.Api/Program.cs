using Azure.Monitor.OpenTelemetry.Exporter;
using Microsoft.AspNetCore.Diagnostics;
using Microsoft.EntityFrameworkCore;
using OpenTelemetry.Logs;
using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;
using OpenTelemetry.Trace;
using PaygoLedger.Api.Endpoints;
using PaygoLedger.Api.Infrastructure;
using PaygoLedger.Domain;

var builder = WebApplication.CreateBuilder(args);

var cs = builder.Configuration.GetConnectionString("Ledger") ?? "Host=localhost;Database=paygo;Username=paygo;Password=paygo";
builder.Services.AddDbContext<LedgerDbContext>(o =>
{
    if (builder.Configuration["Database:Provider"] == "Sqlite") o.UseSqlite(cs); else o.UseNpgsql(cs);
});
builder.Services.AddSingleton(builder.Configuration.GetSection("Kafka:Topics").Get<LedgerTopics>() ?? new LedgerTopics());
builder.Services.AddScoped<IEventStore, EfEventStore>();
builder.Services.AddScoped<LedgerService>();
builder.Services.AddKafkaMessaging(builder.Configuration);
builder.Services.AddKafkaConsumer<MobileMoneyHandler>(builder.Configuration, builder.Configuration["Kafka:Topics:MobileMoney"] ?? "mobile-money.payments");
builder.Services.AddServiceBusTransport<MobileMoneyHandler>(builder.Configuration, "mobile-money.payments"); // Azure Service Bus when configured
builder.Services.AddSingleton<OutboxDispatcher>();
if (builder.Configuration["Outbox:Enabled"] != "false")
    builder.Services.AddHostedService(sp => sp.GetRequiredService<OutboxDispatcher>());
builder.Services.AddSingleton(TimeProvider.System);
builder.Services.AddSingleton<LedgerMetrics>();
builder.Services.AddProblemDetails();
builder.Services.AddOpenApi();
builder.Services.AddHealthChecks().AddDbContextCheck<LedgerDbContext>("database", tags: ["ready"]);

// Telemetry: traces (HTTP, Kafka publish and consume), metrics (HTTP, .NET runtime, ledger counters) and logs over OTLP.
builder.Logging.AddJsonConsole(o => o.IncludeScopes = true);
builder.Logging.AddOpenTelemetry(o => { o.IncludeFormattedMessage = true; o.IncludeScopes = true; });
// Application Insights: set APPLICATIONINSIGHTS_CONNECTION_STRING and traces, metrics and logs are exported there too.
var appInsights = builder.Configuration["APPLICATIONINSIGHTS_CONNECTION_STRING"];
builder.Services.AddOpenTelemetry()
    .ConfigureResource(r => r.AddService("paygo-ledger", serviceVersion: "1.0.0"))
    .WithTracing(t => { t.AddAspNetCoreInstrumentation().AddHttpClientInstrumentation().AddSource(KafkaTelemetry.SourceName).AddSource("Azure.Messaging.ServiceBus.*").AddOtlpExporter(); if (!string.IsNullOrWhiteSpace(appInsights)) t.AddAzureMonitorTraceExporter(o => o.ConnectionString = appInsights); })
    .WithMetrics(m => { m.AddAspNetCoreInstrumentation().AddHttpClientInstrumentation().AddRuntimeInstrumentation().AddMeter(LedgerMetrics.MeterName).AddOtlpExporter(); if (!string.IsNullOrWhiteSpace(appInsights)) m.AddAzureMonitorMetricExporter(o => o.ConnectionString = appInsights); })
    .WithLogging(l => { l.AddOtlpExporter(); if (!string.IsNullOrWhiteSpace(appInsights)) l.AddAzureMonitorLogExporter(o => o.ConnectionString = appInsights); });

var app = builder.Build();

// Business-rule and concurrency failures become RFC 7807 problem responses instead of 500s.
app.UseExceptionHandler(e => e.Run(async ctx =>
{
    var ex = ctx.Features.Get<IExceptionHandlerFeature>()?.Error;
    var (status, title) = ex switch
    {
        LedgerRuleException => (StatusCodes.Status422UnprocessableEntity, "Ledger rule violated"),
        ConcurrencyConflictException => (StatusCodes.Status409Conflict, "Concurrent update"),
        _ => (StatusCodes.Status500InternalServerError, "Unexpected error"),
    };
    ctx.Response.StatusCode = status;
    await Results.Problem(title: title, detail: status == 500 ? null : ex?.Message, statusCode: status).ExecuteAsync(ctx);
}));

using (var scope = app.Services.CreateScope())
    scope.ServiceProvider.GetRequiredService<LedgerDbContext>().Database.EnsureCreated();

app.MapOpenApi();
app.MapHealthChecks("/health/live", new() { Predicate = _ => false });
app.MapHealthChecks("/health/ready", new() { Predicate = c => c.Tags.Contains("ready") });
app.MapAccountEndpoints();
app.Run();

public partial class Program;

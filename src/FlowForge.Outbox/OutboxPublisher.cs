using System.Diagnostics;
using Confluent.Kafka;
using FlowForge.Telemetry;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace FlowForge.Outbox;

public sealed class OutboxPublisher<TDbContext>(
    IServiceScopeFactory scopes,
    IProducer<string, string> producer,
    IOptions<OutboxPublisherOptions> options,
    ILogger<OutboxPublisher<TDbContext>> logger)
    : BackgroundService
    where TDbContext : DbContext, IOutboxDbContext
{
    private const int BatchSize = 100;
    private static readonly TimeSpan PollInterval = TimeSpan.FromMilliseconds(500);

    // Counting pending rows every poll would double the query load; every 5 s is enough for a gauge.
    private static readonly TimeSpan PendingCountInterval = TimeSpan.FromSeconds(5);
    private long _lastPendingCount = Stopwatch.GetTimestamp();

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var timer = new PeriodicTimer(PollInterval);

        try
        {
            while (await timer.WaitForNextTickAsync(stoppingToken))
            {
                await PublishBatchAsync(stoppingToken);
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            logger.LogInformation("Outbox publisher is stopping.");
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Outbox publisher stopped unexpectedly.");
        }
    }

    private async Task PublishBatchAsync(CancellationToken ct)
    {
        try
        {
            using var scope = scopes.CreateScope();
            var db = scope.ServiceProvider.GetRequiredService<TDbContext>();
            var batch = await db.OutboxMessages
                .Where(message => message.PublishedAt == null)
                .OrderBy(message => message.OccurredAt)
                .Take(BatchSize)
                .ToListAsync(ct);

            foreach (var message in batch)
            {
                var published = await PublishMessageAsync(message, ct);
                if (!published)
                {
                    break;
                }
            }

            await db.SaveChangesAsync(ct);

            if (Stopwatch.GetElapsedTime(_lastPendingCount) >= PendingCountInterval)
            {
                _lastPendingCount = Stopwatch.GetTimestamp();
                FlowForgeTelemetry.SetOutboxPending(
                    await db.OutboxMessages.CountAsync(message => message.PublishedAt == null, ct));
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Outbox publisher batch failed.");
        }
    }

    private async Task<bool> PublishMessageAsync(OutboxMessage message, CancellationToken ct)
    {
        // Child of the span that wrote the event, so the time an event waited in the outbox
        // shows up as the gap between that span and this one.
        using var activity = FlowForgeTelemetry.StartFromTraceParent(
            $"publish {message.EventType}",
            ActivityKind.Producer,
            ReadTraceParent(message));
        activity?.SetTag("messaging.system", "kafka");
        activity?.SetTag("messaging.destination.name", message.Topic ?? options.Value.Topic);
        activity?.SetTag(FlowForgeTelemetry.Tags.EventType, message.EventType);
        activity?.SetTag(FlowForgeTelemetry.Tags.MessageId, message.Id);
        activity?.SetTag(FlowForgeTelemetry.Tags.RunId, message.AggregateId);

        try
        {
            await producer.ProduceAsync(
                message.Topic ?? options.Value.Topic,
                new Message<string, string>
                {
                    Key = message.AggregateId.ToString(),
                    Value = message.Payload.RootElement.GetRawText()
                },
                ct);

            message.PublishedAt = DateTimeOffset.UtcNow;
            return true;
        }
        catch (ProduceException<string, string> ex)
        {
            message.AttemptCount++;
            activity.RecordException(ex);
            logger.LogError(
                ex,
                "Publishing outbox message {MessageId} failed for event {EventType}. Attempt {AttemptCount}.",
                message.Id,
                message.EventType,
                message.AttemptCount);
            return false;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            message.AttemptCount++;
            activity.RecordException(ex);
            logger.LogError(
                ex,
                "Publishing outbox message {MessageId} failed for event {EventType}. Attempt {AttemptCount}.",
                message.Id,
                message.EventType,
                message.AttemptCount);
            return false;
        }
    }

    private static string? ReadTraceParent(OutboxMessage message)
    {
        return message.Payload.RootElement.TryGetProperty("traceParent", out var traceParent)
            && traceParent.ValueKind == System.Text.Json.JsonValueKind.String
                ? traceParent.GetString()
                : null;
    }
}

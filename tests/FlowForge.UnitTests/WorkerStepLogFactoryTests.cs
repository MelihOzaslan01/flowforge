using System.Text.Json;
using FlowForge.Worker.Kafka;

namespace FlowForge.UnitTests;

public sealed class WorkerStepLogFactoryTests
{
    [Fact]
    public void Creates_structured_log_payload_for_job_logs_topic()
    {
        var runId = Guid.NewGuid();
        var startedAt = DateTimeOffset.Parse("2026-06-11T08:00:00Z");
        var finishedAt = startedAt.AddMilliseconds(1250);

        var json = WorkerStepLogFactory.CreateJson(
            runId,
            2,
            "TransformData",
            "Information",
            "worker-1",
            "Step 2 completed.",
            3,
            finishedAt,
            startedAt);

        using var payloadDocument = JsonDocument.Parse(json);
        var payload = payloadDocument.RootElement;
        Assert.Equal(runId, payload.GetProperty("runId").GetGuid());
        Assert.Equal(2, payload.GetProperty("stepNo").GetInt32());
        Assert.Equal("TransformData", payload.GetProperty("stepType").GetString());
        Assert.Equal("Information", payload.GetProperty("level").GetString());
        Assert.Equal("worker-1", payload.GetProperty("workerId").GetString());
        Assert.Equal("Step 2 completed.", payload.GetProperty("message").GetString());
        Assert.Equal(3, payload.GetProperty("attempt").GetInt32());
        Assert.Equal(1250, payload.GetProperty("durationMs").GetInt64());
        Assert.Equal(finishedAt, payload.GetProperty("timestamp").GetDateTimeOffset());
        Assert.Equal(JsonValueKind.Null, payload.GetProperty("traceId").ValueKind);
    }

    [Fact]
    public void Includes_trace_and_span_ids_for_kibana_to_grafana_correlation()
    {
        var json = WorkerStepLogFactory.CreateJson(
            Guid.NewGuid(),
            1,
            "HttpRequest",
            "Warning",
            "worker-2",
            "Step 1 failed.",
            1,
            DateTimeOffset.UtcNow,
            traceId: "0af7651916cd43dd8448eb211c80319c",
            spanId: "b7ad6b7169203331");

        using var payloadDocument = JsonDocument.Parse(json);
        Assert.Equal("0af7651916cd43dd8448eb211c80319c", payloadDocument.RootElement.GetProperty("traceId").GetString());
        Assert.Equal("b7ad6b7169203331", payloadDocument.RootElement.GetProperty("spanId").GetString());
    }
}

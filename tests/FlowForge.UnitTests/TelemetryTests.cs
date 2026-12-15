using System.Diagnostics;
using System.Diagnostics.Metrics;
using FlowForge.Contracts;
using FlowForge.Telemetry;

namespace FlowForge.UnitTests;

// Activity and Meter listeners are process-wide, so these tests must not run in parallel
// with others that start FlowForge activities.
[Collection(TelemetryCollection.Name)]
public sealed class TelemetryTests
{
    [Fact]
    public void Envelope_captures_current_w3c_activity_as_traceparent()
    {
        using var listener = ListenToFlowForge();
        using var activity = FlowForgeTelemetry.ActivitySource.StartActivity("test");

        var envelope = EventEnvelope.From(new JobRunCompleted(Guid.NewGuid()));

        Assert.NotNull(activity);
        Assert.Equal(activity.Id, envelope.TraceParent);
    }

    [Fact]
    public void Envelope_without_current_activity_has_no_traceparent()
    {
        Assert.Null(Activity.Current);

        var envelope = EventEnvelope.From(new JobRunCompleted(Guid.NewGuid()));

        Assert.Null(envelope.TraceParent);
    }

    [Fact]
    public void Explicit_traceparent_wins_over_current_activity()
    {
        using var listener = ListenToFlowForge();
        using var activity = FlowForgeTelemetry.ActivitySource.StartActivity("test");
        const string explicitParent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";

        var envelope = EventEnvelope.From(new JobRunCompleted(Guid.NewGuid()), traceParent: explicitParent);

        Assert.Equal(explicitParent, envelope.TraceParent);
    }

    [Fact]
    public void Span_started_from_envelope_traceparent_continues_the_trace()
    {
        using var listener = ListenToFlowForge();
        const string traceParent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";

        using var activity = FlowForgeTelemetry.StartFromTraceParent("process StepCompleted", ActivityKind.Consumer, traceParent);

        Assert.NotNull(activity);
        Assert.Equal("0af7651916cd43dd8448eb211c80319c", activity.TraceId.ToHexString());
        Assert.Equal("b7ad6b7169203331", activity.ParentSpanId.ToHexString());
        Assert.Equal(ActivityKind.Consumer, activity.Kind);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("not-a-traceparent")]
    public void Missing_or_invalid_traceparent_starts_a_new_trace(string? traceParent)
    {
        using var listener = ListenToFlowForge();

        using var activity = FlowForgeTelemetry.StartFromTraceParent("process", ActivityKind.Consumer, traceParent);

        Assert.NotNull(activity);
        Assert.Null(activity.ParentId);
    }

    [Fact]
    public void Step_attempt_records_counter_and_duration_with_step_type_and_outcome()
    {
        var measurements = new List<(string Instrument, double Value, Dictionary<string, object?> Tags)>();
        using var meterListener = new MeterListener();
        meterListener.InstrumentPublished = (instrument, listener) =>
        {
            if (instrument.Meter.Name == FlowForgeTelemetry.SourceName)
            {
                listener.EnableMeasurementEvents(instrument);
            }
        };
        meterListener.SetMeasurementEventCallback<long>((instrument, value, tags, _) =>
            measurements.Add((instrument.Name, value, ToDictionary(tags))));
        meterListener.SetMeasurementEventCallback<double>((instrument, value, tags, _) =>
            measurements.Add((instrument.Name, value, ToDictionary(tags))));
        meterListener.Start();

        FlowForgeTelemetry.RecordStepAttempt(StepTypes.HttpRequest, "failed", TimeSpan.FromMilliseconds(1500));
        FlowForgeTelemetry.RecordRunFinished("Completed");

        var count = Assert.Single(measurements, m => m.Instrument == "flowforge.steps");
        Assert.Equal(1, count.Value);
        Assert.Equal(StepTypes.HttpRequest, count.Tags["step_type"]);
        Assert.Equal("failed", count.Tags["outcome"]);

        var duration = Assert.Single(measurements, m => m.Instrument == "flowforge.step.duration");
        Assert.Equal(1.5, duration.Value);

        var run = Assert.Single(measurements, m => m.Instrument == "flowforge.runs");
        Assert.Equal("Completed", run.Tags["status"]);
    }

    [Fact]
    public void Outbox_pending_gauge_reports_latest_value()
    {
        long? observed = null;
        using var meterListener = new MeterListener();
        meterListener.InstrumentPublished = (instrument, listener) =>
        {
            if (instrument.Meter.Name == FlowForgeTelemetry.SourceName && instrument.Name == "flowforge.outbox.pending")
            {
                listener.EnableMeasurementEvents(instrument);
            }
        };
        meterListener.SetMeasurementEventCallback<long>((_, value, _, _) => observed = value);
        meterListener.Start();

        FlowForgeTelemetry.SetOutboxPending(7);
        meterListener.RecordObservableInstruments();

        Assert.Equal(7, observed);
    }

    private static ActivityListener ListenToFlowForge()
    {
        var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == FlowForgeTelemetry.SourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded
        };
        ActivitySource.AddActivityListener(listener);
        return listener;
    }

    private static Dictionary<string, object?> ToDictionary(ReadOnlySpan<KeyValuePair<string, object?>> tags)
    {
        var result = new Dictionary<string, object?>();
        foreach (var tag in tags)
        {
            result[tag.Key] = tag.Value;
        }

        return result;
    }
}

[CollectionDefinition(Name, DisableParallelization = true)]
public sealed class TelemetryCollection
{
    public const string Name = "telemetry";
}

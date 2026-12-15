using System.Diagnostics;
using System.Diagnostics.Metrics;

namespace FlowForge.Telemetry;

// One ActivitySource and one Meter for all FlowForge services, so a run's spans and
// metrics share names whichever process produced them.
public static class FlowForgeTelemetry
{
    public const string SourceName = "FlowForge";

    public static readonly ActivitySource ActivitySource = new(SourceName, "1.0.0");
    public static readonly Meter Meter = new(SourceName, "1.0.0");

    // Each step attempt, tagged step_type and outcome (completed | failed | compensated).
    // Exported to Prometheus as flowforge_steps_total and flowforge_step_duration_seconds.
    private static readonly Counter<long> Steps = Meter.CreateCounter<long>(
        "flowforge.steps",
        unit: "{step}",
        description: "Step attempts by step type and outcome.");

    private static readonly Histogram<double> StepDuration = Meter.CreateHistogram<double>(
        "flowforge.step.duration",
        unit: "s",
        description: "Step attempt duration by step type and outcome.");

    private static readonly Counter<long> Runs = Meter.CreateCounter<long>(
        "flowforge.runs",
        unit: "{run}",
        description: "Job runs that reached a final status.");

    private static long _outboxPending;

    // Unpublished outbox rows in this process's database. A growing value means events are
    // committed but not reaching Kafka: the failure mode the outbox exists to absorb.
    private static readonly ObservableGauge<long> OutboxPending = Meter.CreateObservableGauge(
        "flowforge.outbox.pending",
        () => Interlocked.Read(ref _outboxPending),
        unit: "{message}",
        description: "Outbox messages not yet published to Kafka.");

    public static class Tags
    {
        public const string RunId = "flowforge.run_id";
        public const string JobName = "flowforge.job_name";
        public const string StepNo = "flowforge.step_no";
        public const string StepType = "flowforge.step_type";
        public const string Attempt = "flowforge.attempt";
        public const string EventType = "flowforge.event_type";
        public const string MessageId = "flowforge.message_id";
        public const string WorkerId = "flowforge.worker_id";
    }

    public static void RecordStepAttempt(string stepType, string outcome, TimeSpan duration)
    {
        var tags = new TagList { { "step_type", stepType }, { "outcome", outcome } };
        Steps.Add(1, tags);
        StepDuration.Record(duration.TotalSeconds, tags);
    }

    public static void RecordRunFinished(string status)
    {
        Runs.Add(1, new KeyValuePair<string, object?>("status", status));
    }

    public static void SetOutboxPending(long count)
    {
        Interlocked.Exchange(ref _outboxPending, count);
    }

    // Continues the trace carried in an event envelope. Without a valid traceparent the
    // span starts a new trace, so a message from an untraced producer is still visible.
    public static Activity? StartFromTraceParent(string name, ActivityKind kind, string? traceParent)
    {
        var parent = ActivityContext.TryParse(traceParent, null, out var context) ? context : default;
        return ActivitySource.StartActivity(name, kind, parent);
    }

    public static void RecordException(this Activity? activity, Exception exception)
    {
        if (activity is null)
        {
            return;
        }

        activity.SetStatus(ActivityStatusCode.Error, exception.Message);
        activity.AddException(exception);
    }
}

using FlowForge.Contracts;

namespace FlowForge.Worker.Steps;

public sealed record StepContext(Guid RunId, JobStepDefinition Step);

public interface IStepHandler
{
    IReadOnlyCollection<string> SupportedStepTypes { get; }

    Task RunAsync(StepContext context, CancellationToken ct);

    Task CompensateAsync(StepContext context, CancellationToken ct);
}

// Thrown when repeating the step cannot change the outcome (bad config, 4xx, blocked host).
// The retry pipeline skips straight to failure so compensation starts without wasted attempts.
public sealed class NonRetryableStepException(string message, Exception? innerException = null)
    : Exception(message, innerException);

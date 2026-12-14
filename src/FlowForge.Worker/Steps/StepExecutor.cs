using FlowForge.Contracts;

namespace FlowForge.Worker.Steps;

// Routes a step to the handler registered for its step_type. Adding a step type means
// registering a new IStepHandler; the consumer, retry and saga code stay untouched.
public sealed class StepExecutor
{
    private readonly Dictionary<string, IStepHandler> _handlers = new(StringComparer.Ordinal);

    public StepExecutor(IEnumerable<IStepHandler> handlers)
    {
        foreach (var handler in handlers)
        {
            foreach (var stepType in handler.SupportedStepTypes)
            {
                if (!_handlers.TryAdd(stepType, handler))
                {
                    throw new InvalidOperationException($"More than one handler is registered for step_type '{stepType}'.");
                }
            }
        }
    }

    public Task RunAsync(Guid runId, JobStepDefinition step, CancellationToken ct)
    {
        return Resolve(step).RunAsync(new StepContext(runId, step), ct);
    }

    public Task CompensateAsync(Guid runId, JobStepDefinition step, CancellationToken ct)
    {
        return Resolve(step).CompensateAsync(new StepContext(runId, step), ct);
    }

    private IStepHandler Resolve(JobStepDefinition step)
    {
        return _handlers.TryGetValue(step.StepType, out var handler)
            ? handler
            : throw new NonRetryableStepException($"Unknown step_type '{step.StepType}'.");
    }
}

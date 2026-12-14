using System.Text.Json;
using FlowForge.Contracts;
using FlowForge.Worker.Steps;

namespace FlowForge.UnitTests;

public sealed class StepExecutorTests
{
    [Fact]
    public async Task Executor_routes_run_and_compensate_to_handler_for_step_type()
    {
        var http = new RecordingHandler(StepTypes.HttpRequest);
        var simulated = new RecordingHandler(StepTypes.ExtractData, StepTypes.NotifyUsers);
        var executor = new StepExecutor([http, simulated]);
        var runId = Guid.NewGuid();

        await executor.RunAsync(runId, CreateStep(StepTypes.HttpRequest), CancellationToken.None);
        await executor.RunAsync(runId, CreateStep(StepTypes.NotifyUsers), CancellationToken.None);
        await executor.CompensateAsync(runId, CreateStep(StepTypes.ExtractData), CancellationToken.None);

        Assert.Equal([$"run:{StepTypes.HttpRequest}"], http.Calls);
        Assert.Equal([$"run:{StepTypes.NotifyUsers}", $"compensate:{StepTypes.ExtractData}"], simulated.Calls);
        Assert.All(http.Contexts.Concat(simulated.Contexts), context => Assert.Equal(runId, context.RunId));
    }

    [Fact]
    public async Task Unknown_step_type_is_not_retryable()
    {
        var executor = new StepExecutor([new RecordingHandler(StepTypes.ExtractData)]);

        var ex = await Assert.ThrowsAsync<NonRetryableStepException>(() =>
            executor.RunAsync(Guid.NewGuid(), CreateStep("SendFax"), CancellationToken.None));

        Assert.Contains("SendFax", ex.Message);
    }

    [Fact]
    public void Two_handlers_for_the_same_step_type_are_rejected()
    {
        Assert.Throws<InvalidOperationException>(() => new StepExecutor(
        [
            new RecordingHandler(StepTypes.HttpRequest),
            new RecordingHandler(StepTypes.HttpRequest)
        ]));
    }

    private static JobStepDefinition CreateStep(string stepType)
    {
        return new JobStepDefinition(Guid.NewGuid(), 1, stepType, JsonSerializer.SerializeToElement(new { }), 0);
    }

    private sealed class RecordingHandler(params string[] stepTypes) : IStepHandler
    {
        public List<string> Calls { get; } = [];
        public List<StepContext> Contexts { get; } = [];

        public IReadOnlyCollection<string> SupportedStepTypes => stepTypes;

        public Task RunAsync(StepContext context, CancellationToken ct)
        {
            Calls.Add($"run:{context.Step.StepType}");
            Contexts.Add(context);
            return Task.CompletedTask;
        }

        public Task CompensateAsync(StepContext context, CancellationToken ct)
        {
            Calls.Add($"compensate:{context.Step.StepType}");
            Contexts.Add(context);
            return Task.CompletedTask;
        }
    }
}

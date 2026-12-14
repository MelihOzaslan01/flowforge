using Microsoft.Extensions.DependencyInjection;

namespace FlowForge.Worker.Steps;

public static class StepServiceCollectionExtensions
{
    // Shared by Program.cs and the integration test host so both run the same handler set.
    public static IServiceCollection AddStepHandlers(this IServiceCollection services)
    {
        services.AddSingleton<IStepHandler, SimulatedStepHandler>();
        services.AddScoped<StepExecutor>();
        return services;
    }
}

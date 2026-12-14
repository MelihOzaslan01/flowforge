using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;

namespace FlowForge.Worker.Steps;

public static class StepServiceCollectionExtensions
{
    // Shared by Program.cs and the integration test host so both run the same handler set.
    public static IServiceCollection AddStepHandlers(this IServiceCollection services, IConfiguration configuration)
    {
        services.Configure<HttpStepOptions>(configuration.GetSection(HttpStepOptions.SectionName));

        // Redirects are not followed: a redirect to a host outside AllowedHosts would
        // bypass the allow-list. A 3xx is reported as an unexpected status instead.
        services.AddHttpClient(HttpRequestStepHandler.HttpClientName)
            // Each step sets its own timeout_ms; the client-wide 100 s default would cut it short.
            .ConfigureHttpClient(client => client.Timeout = Timeout.InfiniteTimeSpan)
            .ConfigurePrimaryHttpMessageHandler(() => new SocketsHttpHandler
            {
                AllowAutoRedirect = false,
                PooledConnectionLifetime = TimeSpan.FromMinutes(5)
            });

        services.AddSingleton<IStepHandler, SimulatedStepHandler>();
        services.AddSingleton<IStepHandler, HttpRequestStepHandler>();
        services.AddScoped<StepExecutor>();
        return services;
    }
}

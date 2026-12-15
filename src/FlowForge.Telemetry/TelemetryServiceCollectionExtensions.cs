using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using OpenTelemetry;
using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;
using OpenTelemetry.Trace;

namespace FlowForge.Telemetry;

public static class TelemetryServiceCollectionExtensions
{
    public const string OtlpEndpointKey = "OTEL_EXPORTER_OTLP_ENDPOINT";

    // Telemetry is opt-in: with no OTLP endpoint configured (unit and integration tests, k8s)
    // no provider or exporter is registered at all.
    public static IHostApplicationBuilder AddFlowForgeTelemetry(
        this IHostApplicationBuilder builder,
        string serviceName,
        Action<TracerProviderBuilder>? configureTracing = null,
        Action<MeterProviderBuilder>? configureMetrics = null)
    {
        if (string.IsNullOrWhiteSpace(builder.Configuration[OtlpEndpointKey]))
        {
            return builder;
        }

        builder.Services.AddOpenTelemetry()
            .ConfigureResource(resource => resource
                .AddService(serviceName, serviceInstanceId: Environment.MachineName))
            .WithTracing(tracing =>
            {
                tracing
                    // Npgsql is deliberately not traced: the outbox publishers poll twice a second
                    // and every poll would become its own root trace, burying the run traces.
                    .AddSource(FlowForgeTelemetry.SourceName)
                    .AddHttpClientInstrumentation();
                configureTracing?.Invoke(tracing);
            })
            .WithMetrics(metrics =>
            {
                metrics
                    .AddMeter(FlowForgeTelemetry.SourceName)
                    // The SDK's default buckets (0, 5, 10, 25 … 10000) assume milliseconds; step
                    // durations are seconds, from a 10 ms HTTP call to a 5 min timeout.
                    .AddView("flowforge.step.duration", new ExplicitBucketHistogramConfiguration
                    {
                        Boundaries = [0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300]
                    })
                    .AddHttpClientInstrumentation()
                    .AddRuntimeInstrumentation();
                configureMetrics?.Invoke(metrics);
            })
            // Reads OTEL_EXPORTER_OTLP_ENDPOINT / _PROTOCOL from the environment.
            .UseOtlpExporter();

        return builder;
    }
}

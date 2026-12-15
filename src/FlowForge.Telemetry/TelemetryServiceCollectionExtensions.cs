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

    // Telemetry is opt-in: with no OTLP endpoint configured nothing is registered, so tests,
    // k8s and a plain `docker compose up` pay no exporter cost and log no export errors.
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
                    .AddHttpClientInstrumentation()
                    .AddRuntimeInstrumentation();
                configureMetrics?.Invoke(metrics);
            })
            // Reads OTEL_EXPORTER_OTLP_ENDPOINT / _PROTOCOL from the environment.
            .UseOtlpExporter();

        return builder;
    }
}

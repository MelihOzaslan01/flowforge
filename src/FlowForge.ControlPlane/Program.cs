using FlowForge.ControlPlane.Data;
using FlowForge.ControlPlane.Dashboard;
using FlowForge.ControlPlane.Features.Jobs;
using FlowForge.ControlPlane.Components;
using FlowForge.ControlPlane.Projection;
using FlowForge.Outbox;
using FlowForge.Telemetry;
using Microsoft.AspNetCore.Diagnostics.HealthChecks;
using Microsoft.EntityFrameworkCore;
using MudBlazor.Services;
using OpenTelemetry.Metrics;
using OpenTelemetry.Trace;

var builder = WebApplication.CreateBuilder(args);

builder.AddFlowForgeTelemetry(
    "flowforge-controlplane",
    tracing => tracing.AddAspNetCoreInstrumentation(options =>
        // Blazor's SignalR circuit and static assets would add a trace per request with no run in it.
        options.Filter = context => !IsUntracedPath(context.Request.Path)),
    metrics => metrics.AddAspNetCoreInstrumentation());

builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();
builder.Services.AddHealthChecks()
    .AddCheck<ControlDbHealthCheck>("control_db", tags: ["ready"]);
builder.Services.AddMudServices();
builder.Services.AddRazorComponents()
    .AddInteractiveServerComponents();
builder.Services.Configure<ProjectionKafkaOptions>(builder.Configuration.GetSection("Kafka"));
builder.Services.AddDbContext<ControlPlaneDbContext>(options =>
    options.UseNpgsql(builder.Configuration.GetConnectionString("ControlDb")));
builder.Services.AddDbContextFactory<ControlPlaneDbContext>(options =>
    options.UseNpgsql(builder.Configuration.GetConnectionString("ControlDb")));
builder.Services.AddDbContextFactory<WorkerReadDbContext>(options =>
    options.UseNpgsql(builder.Configuration.GetConnectionString("WorkerDb")));
builder.Services.AddScoped<JobRunStarter>();
builder.Services.AddScoped<DashboardQueries>();
builder.Services.AddOutboxPublisher<ControlPlaneDbContext>(builder.Configuration.GetSection("Kafka"));
builder.Services.AddHostedService<JobRunProjectionConsumer>();

var app = builder.Build();

app.UseSwagger();
app.UseSwaggerUI();
app.UseStaticFiles();
app.UseAntiforgery();

await MigrateAndSeedAsync(app, app.Lifetime.ApplicationStopping);

app.MapJobEndpoints();
app.MapHealthChecks("/healthz", new HealthCheckOptions
{
    Predicate = _ => false
});
app.MapHealthChecks("/readyz", new HealthCheckOptions
{
    Predicate = check => check.Tags.Contains("ready")
});
app.MapRazorComponents<App>()
    .AddInteractiveServerRenderMode();

app.Run();

static async Task MigrateAndSeedAsync(WebApplication app, CancellationToken ct)
{
    var logger = app.Services.GetRequiredService<ILoggerFactory>().CreateLogger("Startup");

    while (!ct.IsCancellationRequested)
    {
        try
        {
            using var scope = app.Services.CreateScope();
            var db = scope.ServiceProvider.GetRequiredService<ControlPlaneDbContext>();
            await db.Database.MigrateAsync(ct);
            await ControlPlaneSeeder.SeedAsync(db, app.Configuration["Seed:HttpDemoUrl"], ct);
            return;
        }
        catch (Exception ex) when (!ct.IsCancellationRequested)
        {
            logger.LogError(ex, "ControlPlane database is not ready. Retrying in 5 seconds.");
            await Task.Delay(TimeSpan.FromSeconds(5), ct);
        }
    }
}

static bool IsUntracedPath(PathString path)
{
    return path.StartsWithSegments("/_blazor")
        || path.StartsWithSegments("/_framework")
        || path.StartsWithSegments("/_content")
        || path.StartsWithSegments("/swagger")
        || path.StartsWithSegments("/readyz")
        || Path.HasExtension(path.Value);
}

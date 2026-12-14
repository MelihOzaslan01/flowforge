using System.Net;
using System.Net.Http.Headers;
using System.Text;
using FlowForge.Contracts;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace FlowForge.Worker.Steps;

public sealed class HttpRequestStepHandler(
    IHttpClientFactory httpClientFactory,
    IOptionsMonitor<HttpStepOptions> options,
    ILogger<HttpRequestStepHandler> logger) : IStepHandler
{
    public const string HttpClientName = "flowforge-http-step";
    public const string IdempotencyKeyHeader = "Idempotency-Key";

    private const int MaxErrorBodyChars = 500;

    public IReadOnlyCollection<string> SupportedStepTypes { get; } = [StepTypes.HttpRequest];

    public Task RunAsync(StepContext context, CancellationToken ct)
    {
        var config = ParseConfig(context.Step);
        return SendAsync(config, $"{context.RunId}:{context.Step.StepNo}", context, "run", ct);
    }

    public Task CompensateAsync(StepContext context, CancellationToken ct)
    {
        var config = ParseConfig(context.Step);
        if (config.Compensate is null)
        {
            logger.LogInformation(
                "Step {StepNo} of run {RunId} has no compensate request; nothing to undo.",
                context.Step.StepNo,
                context.RunId);
            return Task.CompletedTask;
        }

        return SendAsync(config.Compensate, $"{context.RunId}:{context.Step.StepNo}:compensate", context, "compensate", ct);
    }

    private static HttpRequestStepConfig ParseConfig(JobStepDefinition step)
    {
        return HttpRequestStepConfig.TryParse(step.Config, out var config, out var error)
            ? config
            : throw new NonRetryableStepException($"Invalid HttpRequest config for step {step.StepNo}: {error}");
    }

    private async Task SendAsync(
        HttpRequestStepConfig config,
        string idempotencyKey,
        StepContext context,
        string phase,
        CancellationToken ct)
    {
        if (!options.CurrentValue.IsHostAllowed(config.Url.Host))
        {
            throw new NonRetryableStepException(
                $"Host '{config.Url.Host}' is not in Steps:Http:AllowedHosts.");
        }

        using var request = CreateRequest(config, idempotencyKey);
        using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        timeoutCts.CancelAfter(config.Timeout);

        logger.LogInformation(
            "HTTP {Phase} for run {RunId}, step {StepNo}: {Method} {Url}.",
            phase,
            context.RunId,
            context.Step.StepNo,
            config.Method,
            config.Url);

        HttpResponseMessage response;
        try
        {
            var client = httpClientFactory.CreateClient(HttpClientName);
            response = await client.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, timeoutCts.Token);
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            // Our own timeout, not a shutdown: transient, so let the retry pipeline try again.
            throw new TimeoutException($"{config.Method} {config.Url} timed out after {config.Timeout.TotalMilliseconds:0} ms.");
        }

        using (response)
        {
            var status = (int)response.StatusCode;
            if (config.IsExpectedStatus(status))
            {
                logger.LogInformation(
                    "HTTP {Phase} for run {RunId}, step {StepNo} returned {StatusCode}.",
                    phase,
                    context.RunId,
                    context.Step.StepNo,
                    status);
                return;
            }

            var body = await ReadErrorBodyAsync(response, ct);
            var message = $"{config.Method} {config.Url} returned {status} {response.ReasonPhrase}. {body}".TrimEnd();

            if (IsTransient(response.StatusCode))
            {
                throw new HttpRequestException(message, null, response.StatusCode);
            }

            throw new NonRetryableStepException(message);
        }
    }

    private static HttpRequestMessage CreateRequest(HttpRequestStepConfig config, string idempotencyKey)
    {
        var request = new HttpRequestMessage(config.Method, config.Url);

        if (config.Body is { } body)
        {
            request.Content = new StringContent(
                body.GetRawText(),
                Encoding.UTF8,
                "application/json");
        }

        foreach (var (name, value) in config.Headers)
        {
            // Content-* headers belong to the content object, not the request.
            if (!request.Headers.TryAddWithoutValidation(name, value))
            {
                request.Content ??= new ByteArrayContent([]);
                request.Content.Headers.Remove(name);
                request.Content.Headers.TryAddWithoutValidation(name, value);
            }
        }

        // Delivery is at-least-once, so the same step can be sent twice. A stable key per
        // run and step lets the receiving API recognize the repeat; a user-supplied key wins.
        if (!request.Headers.Contains(IdempotencyKeyHeader))
        {
            request.Headers.Add(IdempotencyKeyHeader, idempotencyKey);
        }

        request.Headers.UserAgent.Add(new ProductInfoHeaderValue("FlowForge", "1.0"));
        return request;
    }

    private static bool IsTransient(HttpStatusCode statusCode)
    {
        var status = (int)statusCode;
        return status >= 500 || statusCode is HttpStatusCode.RequestTimeout or HttpStatusCode.TooManyRequests;
    }

    private static async Task<string> ReadErrorBodyAsync(HttpResponseMessage response, CancellationToken ct)
    {
        try
        {
            var text = await response.Content.ReadAsStringAsync(ct);
            return text.Length <= MaxErrorBodyChars ? text : text[..MaxErrorBodyChars] + "…";
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return string.Empty;
        }
    }
}

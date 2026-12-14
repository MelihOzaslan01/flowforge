using System.Net;
using System.Text.Json;
using FlowForge.Contracts;
using FlowForge.Worker.Steps;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace FlowForge.UnitTests;

public sealed class HttpRequestStepHandlerTests
{
    private static readonly Guid RunId = Guid.Parse("11111111-2222-3333-4444-555555555555");

    [Fact]
    public async Task Run_sends_method_url_headers_body_and_idempotency_key()
    {
        var server = new StubServer(HttpStatusCode.Created);
        var handler = CreateHandler(server);

        await handler.RunAsync(CreateContext(new
        {
            method = "post",
            url = "https://api.example.com/orders",
            headers = new Dictionary<string, string> { ["X-Source"] = "flowforge" },
            body = new { orderId = 42 }
        }), CancellationToken.None);

        var request = Assert.Single(server.Requests);
        Assert.Equal(HttpMethod.Post, request.Method);
        Assert.Equal("https://api.example.com/orders", request.Url);
        Assert.Equal("flowforge", request.Headers["X-Source"]);
        Assert.Equal($"{RunId}:2", request.Headers[HttpRequestStepHandler.IdempotencyKeyHeader]);
        Assert.Equal("""{"orderId":42}""", request.Body);
        Assert.Equal("application/json; charset=utf-8", request.ContentType);
    }

    [Fact]
    public async Task User_supplied_idempotency_key_is_kept()
    {
        var server = new StubServer(HttpStatusCode.OK);

        await CreateHandler(server).RunAsync(CreateContext(new
        {
            url = "https://api.example.com/ping",
            headers = new Dictionary<string, string> { ["Idempotency-Key"] = "custom" }
        }), CancellationToken.None);

        Assert.Equal("custom", Assert.Single(server.Requests).Headers[HttpRequestStepHandler.IdempotencyKeyHeader]);
    }

    [Theory]
    [InlineData(HttpStatusCode.InternalServerError)]
    [InlineData(HttpStatusCode.ServiceUnavailable)]
    [InlineData(HttpStatusCode.RequestTimeout)]
    [InlineData(HttpStatusCode.TooManyRequests)]
    public async Task Transient_status_throws_retryable_exception(HttpStatusCode status)
    {
        var handler = CreateHandler(new StubServer(status));

        var ex = await Assert.ThrowsAsync<HttpRequestException>(() =>
            handler.RunAsync(CreateContext(new { url = "https://api.example.com/x" }), CancellationToken.None));

        Assert.Equal(status, ex.StatusCode);
    }

    [Theory]
    [InlineData(HttpStatusCode.BadRequest)]
    [InlineData(HttpStatusCode.NotFound)]
    [InlineData(HttpStatusCode.Found)]
    public async Task Client_error_or_redirect_is_not_retryable_and_includes_body(HttpStatusCode status)
    {
        var handler = CreateHandler(new StubServer(status, "order 42 does not exist"));

        var ex = await Assert.ThrowsAsync<NonRetryableStepException>(() =>
            handler.RunAsync(CreateContext(new { url = "https://api.example.com/x" }), CancellationToken.None));

        Assert.Contains(((int)status).ToString(), ex.Message);
        Assert.Contains("order 42 does not exist", ex.Message);
    }

    [Fact]
    public async Task Expected_status_overrides_default_2xx_rule()
    {
        var handler = CreateHandler(new StubServer(HttpStatusCode.NotFound));

        await handler.RunAsync(CreateContext(new
        {
            method = "DELETE",
            url = "https://api.example.com/orders/42",
            expected_status = new[] { 204, 404 }
        }), CancellationToken.None);
    }

    [Fact]
    public async Task Slow_response_times_out_as_retryable()
    {
        var handler = CreateHandler(new StubServer(HttpStatusCode.OK) { Delay = TimeSpan.FromSeconds(5) });

        await Assert.ThrowsAsync<TimeoutException>(() =>
            handler.RunAsync(CreateContext(new { url = "https://api.example.com/slow", timeout_ms = 50 }), CancellationToken.None));
    }

    [Fact]
    public async Task Shutdown_cancellation_is_not_reported_as_timeout()
    {
        var handler = CreateHandler(new StubServer(HttpStatusCode.OK) { Delay = TimeSpan.FromSeconds(5) });
        using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(50));

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            handler.RunAsync(CreateContext(new { url = "https://api.example.com/slow" }), cts.Token));
    }

    [Fact]
    public async Task Host_outside_allow_list_is_blocked_without_sending()
    {
        var server = new StubServer(HttpStatusCode.OK);
        var handler = CreateHandler(server, "api.example.com");

        var ex = await Assert.ThrowsAsync<NonRetryableStepException>(() =>
            handler.RunAsync(CreateContext(new { url = "http://169.254.169.254/latest/meta-data" }), CancellationToken.None));

        Assert.Contains("169.254.169.254", ex.Message);
        Assert.Empty(server.Requests);
    }

    [Fact]
    public async Task Invalid_config_is_not_retryable()
    {
        var handler = CreateHandler(new StubServer(HttpStatusCode.OK));

        await Assert.ThrowsAsync<NonRetryableStepException>(() =>
            handler.RunAsync(CreateContext(new { method = "GET" }), CancellationToken.None));
    }

    [Fact]
    public async Task Compensate_sends_compensate_request_with_its_own_idempotency_key()
    {
        var server = new StubServer(HttpStatusCode.NoContent);

        await CreateHandler(server).CompensateAsync(CreateContext(new
        {
            method = "POST",
            url = "https://api.example.com/orders",
            compensate = new { method = "DELETE", url = "https://api.example.com/orders/42" }
        }), CancellationToken.None);

        var request = Assert.Single(server.Requests);
        Assert.Equal(HttpMethod.Delete, request.Method);
        Assert.Equal("https://api.example.com/orders/42", request.Url);
        Assert.Equal($"{RunId}:2:compensate", request.Headers[HttpRequestStepHandler.IdempotencyKeyHeader]);
    }

    [Fact]
    public async Task Compensate_without_compensate_request_does_nothing()
    {
        var server = new StubServer(HttpStatusCode.OK);

        await CreateHandler(server).CompensateAsync(
            CreateContext(new { url = "https://api.example.com/orders" }),
            CancellationToken.None);

        Assert.Empty(server.Requests);
    }

    private static HttpRequestStepHandler CreateHandler(StubServer server, params string[] allowedHosts)
    {
        var options = new HttpStepOptions { AllowedHosts = allowedHosts.Length == 0 ? ["*"] : [.. allowedHosts] };
        return new HttpRequestStepHandler(
            new StubHttpClientFactory(server),
            new StaticOptionsMonitor<HttpStepOptions>(options),
            NullLogger<HttpRequestStepHandler>.Instance);
    }

    private static StepContext CreateContext(object config)
    {
        var step = new JobStepDefinition(
            Guid.NewGuid(),
            2,
            StepTypes.HttpRequest,
            JsonSerializer.SerializeToElement(config),
            3);
        return new StepContext(RunId, step);
    }

    private sealed record RecordedRequest(
        HttpMethod Method,
        string Url,
        Dictionary<string, string> Headers,
        string? Body,
        string? ContentType);

    private sealed class StubServer(HttpStatusCode status, string responseBody = "") : HttpMessageHandler
    {
        public List<RecordedRequest> Requests { get; } = [];
        public TimeSpan Delay { get; init; } = TimeSpan.Zero;

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct)
        {
            Requests.Add(new RecordedRequest(
                request.Method,
                request.RequestUri!.ToString(),
                request.Headers.ToDictionary(header => header.Key, header => string.Join(",", header.Value)),
                request.Content is null ? null : await request.Content.ReadAsStringAsync(ct),
                request.Content?.Headers.ContentType?.ToString()));

            if (Delay > TimeSpan.Zero)
            {
                await Task.Delay(Delay, ct);
            }

            return new HttpResponseMessage(status) { Content = new StringContent(responseBody) };
        }
    }

    private sealed class StubHttpClientFactory(HttpMessageHandler handler) : IHttpClientFactory
    {
        public HttpClient CreateClient(string name) => new(handler, disposeHandler: false);
    }

    private sealed class StaticOptionsMonitor<T>(T value) : IOptionsMonitor<T>
    {
        public T CurrentValue => value;
        public T Get(string? name) => value;
        public IDisposable? OnChange(Action<T, string?> listener) => null;
    }
}

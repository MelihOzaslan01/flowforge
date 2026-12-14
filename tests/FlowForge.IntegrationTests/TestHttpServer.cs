using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;

namespace FlowForge.IntegrationTests;

public sealed record ReceivedRequest(string Method, string Path, string? IdempotencyKey, string Body);

// Minimal in-process HTTP endpoint for HttpRequest step tests: records every request and
// answers with the status configured for its path (200 by default).
public sealed class TestHttpServer : IAsyncDisposable
{
    private readonly HttpListener _listener = new();
    private readonly ConcurrentDictionary<string, int> _statusByPath = new(StringComparer.OrdinalIgnoreCase);
    private readonly Task _loop;

    public TestHttpServer()
    {
        Port = GetFreePort();
        _listener.Prefixes.Add($"http://localhost:{Port}/");
        _listener.Start();
        _loop = Task.Run(AcceptLoopAsync);
    }

    public int Port { get; }

    public ConcurrentQueue<ReceivedRequest> Requests { get; } = new();

    public string Url(string path) => $"http://localhost:{Port}{path}";

    public void Respond(string path, int statusCode) => _statusByPath[path] = statusCode;

    public async ValueTask DisposeAsync()
    {
        _listener.Stop();
        _listener.Close();
        try
        {
            await _loop;
        }
        catch (Exception ex) when (ex is HttpListenerException or ObjectDisposedException)
        {
        }
    }

    private async Task AcceptLoopAsync()
    {
        while (_listener.IsListening)
        {
            HttpListenerContext context;
            try
            {
                context = await _listener.GetContextAsync();
            }
            catch (Exception ex) when (ex is HttpListenerException or ObjectDisposedException or InvalidOperationException)
            {
                return;
            }

            using var reader = new StreamReader(context.Request.InputStream);
            var body = await reader.ReadToEndAsync();
            var path = context.Request.Url!.AbsolutePath;
            Requests.Enqueue(new ReceivedRequest(
                context.Request.HttpMethod,
                path,
                context.Request.Headers["Idempotency-Key"],
                body));

            context.Response.StatusCode = _statusByPath.TryGetValue(path, out var status) ? status : 200;
            context.Response.Close();
        }
    }

    private static int GetFreePort()
    {
        using var socket = new TcpListener(IPAddress.Loopback, 0);
        socket.Start();
        return ((IPEndPoint)socket.LocalEndpoint).Port;
    }
}

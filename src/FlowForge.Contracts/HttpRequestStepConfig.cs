using System.Diagnostics.CodeAnalysis;
using System.Text.Json;

namespace FlowForge.Contracts;

// Parsed form of an HttpRequest step's config. Lives in Contracts so the ControlPlane
// rejects a bad config at job creation with the same rules the worker enforces at run time.
public sealed record HttpRequestStepConfig(
    HttpMethod Method,
    Uri Url,
    IReadOnlyDictionary<string, string> Headers,
    JsonElement? Body,
    TimeSpan Timeout,
    IReadOnlyList<int> ExpectedStatus,
    HttpRequestStepConfig? Compensate)
{
    public static readonly TimeSpan DefaultTimeout = TimeSpan.FromSeconds(30);
    public static readonly TimeSpan MaxTimeout = TimeSpan.FromMinutes(5);

    private static readonly HashSet<string> AllowedMethods = new(StringComparer.OrdinalIgnoreCase)
    {
        "GET", "POST", "PUT", "PATCH", "DELETE", "HEAD"
    };

    // Empty means "any 2xx".
    public bool IsExpectedStatus(int statusCode)
    {
        return ExpectedStatus.Count == 0
            ? statusCode is >= 200 and <= 299
            : ExpectedStatus.Contains(statusCode);
    }

    public static bool TryParse(
        JsonElement config,
        [NotNullWhen(true)] out HttpRequestStepConfig? result,
        [NotNullWhen(false)] out string? error)
    {
        return TryParse(config, allowCompensate: true, "config", out result, out error);
    }

    private static bool TryParse(
        JsonElement config,
        bool allowCompensate,
        string path,
        [NotNullWhen(true)] out HttpRequestStepConfig? result,
        [NotNullWhen(false)] out string? error)
    {
        result = null;

        if (config.ValueKind != JsonValueKind.Object)
        {
            error = $"{path} must be a JSON object.";
            return false;
        }

        if (!TryGetString(config, "url", out var urlText) || string.IsNullOrWhiteSpace(urlText))
        {
            error = $"{path}.url is required.";
            return false;
        }

        if (!Uri.TryCreate(urlText, UriKind.Absolute, out var url)
            || (url.Scheme != Uri.UriSchemeHttp && url.Scheme != Uri.UriSchemeHttps))
        {
            error = $"{path}.url must be an absolute http or https URL.";
            return false;
        }

        var methodText = "GET";
        if (config.TryGetProperty("method", out var methodElement))
        {
            if (methodElement.ValueKind != JsonValueKind.String || !AllowedMethods.Contains(methodElement.GetString()!))
            {
                error = $"{path}.method must be one of {string.Join(", ", AllowedMethods)}.";
                return false;
            }

            methodText = methodElement.GetString()!;
        }

        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        if (config.TryGetProperty("headers", out var headersElement))
        {
            if (headersElement.ValueKind != JsonValueKind.Object)
            {
                error = $"{path}.headers must be an object of string values.";
                return false;
            }

            foreach (var header in headersElement.EnumerateObject())
            {
                if (header.Value.ValueKind != JsonValueKind.String || string.IsNullOrWhiteSpace(header.Name))
                {
                    error = $"{path}.headers.{header.Name} must be a string.";
                    return false;
                }

                headers[header.Name] = header.Value.GetString()!;
            }
        }

        JsonElement? body = null;
        if (config.TryGetProperty("body", out var bodyElement) && bodyElement.ValueKind != JsonValueKind.Null)
        {
            // Clone so the config outlives the JsonDocument it was read from.
            body = bodyElement.Clone();
        }

        var timeout = DefaultTimeout;
        if (config.TryGetProperty("timeout_ms", out var timeoutElement))
        {
            if (!timeoutElement.TryGetInt32(out var timeoutMs)
                || timeoutMs <= 0
                || TimeSpan.FromMilliseconds(timeoutMs) > MaxTimeout)
            {
                error = $"{path}.timeout_ms must be between 1 and {(int)MaxTimeout.TotalMilliseconds}.";
                return false;
            }

            timeout = TimeSpan.FromMilliseconds(timeoutMs);
        }

        var expectedStatus = new List<int>();
        if (config.TryGetProperty("expected_status", out var statusElement))
        {
            if (statusElement.ValueKind != JsonValueKind.Array)
            {
                error = $"{path}.expected_status must be an array of HTTP status codes.";
                return false;
            }

            foreach (var item in statusElement.EnumerateArray())
            {
                if (!item.TryGetInt32(out var code) || code is < 100 or > 599)
                {
                    error = $"{path}.expected_status must contain status codes between 100 and 599.";
                    return false;
                }

                expectedStatus.Add(code);
            }
        }

        HttpRequestStepConfig? compensate = null;
        if (config.TryGetProperty("compensate", out var compensateElement)
            && compensateElement.ValueKind != JsonValueKind.Null)
        {
            if (!allowCompensate)
            {
                error = $"{path}.compensate cannot be nested.";
                return false;
            }

            if (!TryParse(compensateElement, allowCompensate: false, $"{path}.compensate", out compensate, out error))
            {
                return false;
            }
        }

        result = new HttpRequestStepConfig(
            new HttpMethod(methodText.ToUpperInvariant()),
            url,
            headers,
            body,
            timeout,
            expectedStatus,
            compensate);
        error = null;
        return true;
    }

    private static bool TryGetString(JsonElement config, string name, out string? value)
    {
        value = null;
        if (!config.TryGetProperty(name, out var element) || element.ValueKind != JsonValueKind.String)
        {
            return false;
        }

        value = element.GetString();
        return true;
    }
}

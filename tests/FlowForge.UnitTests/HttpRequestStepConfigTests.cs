using System.Text.Json;
using FlowForge.Contracts;
using FlowForge.Worker.Steps;

namespace FlowForge.UnitTests;

public sealed class HttpRequestStepConfigTests
{
    [Fact]
    public void Minimal_config_defaults_to_get_30s_timeout_and_any_2xx()
    {
        Assert.True(HttpRequestStepConfig.TryParse(Json(new { url = "https://api.example.com" }), out var config, out _));

        Assert.Equal(HttpMethod.Get, config.Method);
        Assert.Equal(TimeSpan.FromSeconds(30), config.Timeout);
        Assert.True(config.IsExpectedStatus(204));
        Assert.False(config.IsExpectedStatus(404));
        Assert.Null(config.Compensate);
    }

    [Theory]
    [InlineData("""{}""", "config.url is required")]
    [InlineData("""{"url":"/relative"}""", "absolute http or https")]
    [InlineData("""{"url":"ftp://files.example.com"}""", "absolute http or https")]
    [InlineData("""{"url":"https://a.example.com","method":"TRACE"}""", "config.method")]
    [InlineData("""{"url":"https://a.example.com","headers":{"X":1}}""", "config.headers.X")]
    [InlineData("""{"url":"https://a.example.com","timeout_ms":0}""", "config.timeout_ms")]
    [InlineData("""{"url":"https://a.example.com","timeout_ms":600000}""", "config.timeout_ms")]
    [InlineData("""{"url":"https://a.example.com","expected_status":[700]}""", "config.expected_status")]
    [InlineData("""{"url":"https://a.example.com","compensate":{"method":"DELETE"}}""", "config.compensate.url")]
    [InlineData("""{"url":"https://a.example.com","compensate":{"url":"https://a.example.com","compensate":{"url":"https://a.example.com"}}}""", "cannot be nested")]
    [InlineData("""[]""", "must be a JSON object")]
    public void Invalid_config_is_rejected_with_a_pointer_to_the_field(string json, string expectedError)
    {
        Assert.False(HttpRequestStepConfig.TryParse(JsonDocument.Parse(json).RootElement, out _, out var error));
        Assert.Contains(expectedError, error);
    }

    [Theory]
    [InlineData("api.example.com", "api.example.com", true)]
    [InlineData("API.Example.com", "api.example.com", true)]
    [InlineData("other.example.com", "api.example.com", false)]
    [InlineData("a.b.example.com", "*.example.com", true)]
    [InlineData("example.com", "*.example.com", false)]
    [InlineData("evilexample.com", "*.example.com", false)]
    [InlineData("anything.local", "*", true)]
    public void Allow_list_matches_exact_hosts_and_subdomain_wildcards(string host, string pattern, bool allowed)
    {
        Assert.Equal(allowed, new HttpStepOptions { AllowedHosts = [pattern] }.IsHostAllowed(host));
    }

    [Fact]
    public void Empty_allow_list_denies_every_host()
    {
        Assert.False(new HttpStepOptions().IsHostAllowed("api.example.com"));
    }

    private static JsonElement Json(object value) => JsonSerializer.SerializeToElement(value);
}

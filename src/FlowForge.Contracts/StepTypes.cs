namespace FlowForge.Contracts;

public static class StepTypes
{
    public const string ExtractData = "ExtractData";
    public const string TransformData = "TransformData";
    public const string GenerateReport = "GenerateReport";
    public const string NotifyUsers = "NotifyUsers";
    public const string HttpRequest = "HttpRequest";

    public static readonly IReadOnlySet<string> Simulated = new HashSet<string>(StringComparer.Ordinal)
    {
        ExtractData,
        TransformData,
        GenerateReport,
        NotifyUsers
    };

    // ControlPlane validates against this list so an unknown type is rejected at job creation,
    // not discovered by a worker mid-run.
    public static readonly IReadOnlySet<string> All = new HashSet<string>(Simulated, StringComparer.Ordinal)
    {
        HttpRequest
    };
}

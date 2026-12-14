namespace FlowForge.Worker.Steps;

// Bound from "Steps:Http". The worker calls URLs that API users write into job configs,
// and the API has no authentication, so outbound hosts are allow-listed. Empty denies all.
public sealed class HttpStepOptions
{
    public const string SectionName = "Steps:Http";

    // Exact host ("api.example.com"), subdomain wildcard ("*.example.com") or "*" for any host.
    public List<string> AllowedHosts { get; set; } = [];

    public bool IsHostAllowed(string host)
    {
        foreach (var entry in AllowedHosts)
        {
            var pattern = entry.Trim();
            if (pattern == "*")
            {
                return true;
            }

            if (pattern.StartsWith("*.", StringComparison.Ordinal))
            {
                if (host.EndsWith(pattern[1..], StringComparison.OrdinalIgnoreCase))
                {
                    return true;
                }

                continue;
            }

            if (string.Equals(host, pattern, StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return false;
    }
}

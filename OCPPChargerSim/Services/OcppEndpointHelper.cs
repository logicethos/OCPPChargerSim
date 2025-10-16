using System;

namespace OcppWeb.Services;

public static class OcppEndpointHelper
{
    public static Uri EnsureChargeBoxIdentity(string url, string? identity)
    {
        if (string.IsNullOrWhiteSpace(url))
        {
            throw new ArgumentException("URL must be provided", nameof(url));
        }

        var uri = new Uri(url, UriKind.Absolute);
        if (string.IsNullOrWhiteSpace(identity))
        {
            return uri;
        }

        var unescapedIdentity = Uri.UnescapeDataString(identity);
        var lastSegment = GetLastSegment(uri);
        if (string.Equals(lastSegment, unescapedIdentity, StringComparison.OrdinalIgnoreCase))
        {
            return uri;
        }

        var builder = new UriBuilder(uri);
        var path = builder.Path ?? string.Empty;
        if (!path.EndsWith("/", StringComparison.Ordinal))
        {
            path += "/";
        }

        path += Uri.EscapeDataString(unescapedIdentity);
        builder.Path = path;
        return builder.Uri;
    }

    private static string GetLastSegment(Uri uri)
    {
        var segments = uri.AbsolutePath.Split('/', StringSplitOptions.RemoveEmptyEntries);
        if (segments.Length == 0)
        {
            return string.Empty;
        }

        return Uri.UnescapeDataString(segments[^1]);
    }
}

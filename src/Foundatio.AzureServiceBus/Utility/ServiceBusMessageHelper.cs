using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;

namespace Foundatio.AzureServiceBus.Utility;

/// <summary>
/// Internal helper methods for Azure Service Bus message handling.
/// </summary>
internal static class ServiceBusMessageHelper
{
    public static string? FormatPropertyValue(object? value) =>
        value is null ? null : Convert.ToString(value, CultureInfo.InvariantCulture);

    public const string TraceParentPropertyName = "traceparent";
    private const string DiagnosticIdPropertyName = "Diagnostic-Id";

    /// <summary>
    /// Gets the W3C traceparent the SDK wrote as <c>Diagnostic-Id</c> when the message has no <c>traceparent</c> property of its own,
    /// so a message sent by a producer that only uses the SDK's tracing continues its trace. Returns <c>null</c> otherwise.
    /// </summary>
    public static string? GetFallbackTraceParent(IEnumerable<KeyValuePair<string, object>> applicationProperties)
    {
        string? diagnosticId = null;
        foreach (var property in applicationProperties)
        {
            if (String.Equals(property.Key, TraceParentPropertyName, StringComparison.OrdinalIgnoreCase))
                return null;

            if (String.Equals(property.Key, DiagnosticIdPropertyName, StringComparison.OrdinalIgnoreCase))
                diagnosticId = FormatPropertyValue(property.Value);
        }

        return !String.IsNullOrEmpty(diagnosticId) && ActivityContext.TryParse(diagnosticId, null, out _) ? diagnosticId : null;
    }

    /// <summary>
    /// Determines if the property is an SDK-added diagnostic property that should be filtered out.
    /// Azure Service Bus SDK adds Diagnostic-Id for internal distributed tracing.
    /// </summary>
    public static bool IsSdkDiagnosticProperty(string propertyName)
    {
        return propertyName.StartsWith("Diagnostic-", StringComparison.OrdinalIgnoreCase);
    }
}

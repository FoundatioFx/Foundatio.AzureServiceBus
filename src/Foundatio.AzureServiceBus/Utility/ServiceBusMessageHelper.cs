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
    public static string? GetFallbackTraceParent(IReadOnlyDictionary<string, object> applicationProperties)
    {
        if (!applicationProperties.TryGetValue(DiagnosticIdPropertyName, out object? value) ||
            value is not string diagnosticId ||
            !ActivityContext.TryParse(diagnosticId, null, out _))
            return null;

        foreach (string key in applicationProperties.Keys)
        {
            if (String.Equals(key, TraceParentPropertyName, StringComparison.OrdinalIgnoreCase))
                return null;
        }

        return diagnosticId;
    }

    /// <summary>
    /// Copies a valid W3C <c>traceparent</c> to <c>Diagnostic-Id</c> on an outgoing message that has no <c>Diagnostic-Id</c>.
    /// The SDK only writes <c>Diagnostic-Id</c> when the message has neither property, and consumers that rely on the SDK's
    /// tracing read only <c>Diagnostic-Id</c> unless its experimental ActivitySource support is turned on.
    /// </summary>
    public static void SetDiagnosticId(IDictionary<string, object> applicationProperties)
    {
        if (applicationProperties.ContainsKey(DiagnosticIdPropertyName))
            return;

        string? traceParent = null;
        foreach (var property in applicationProperties)
        {
            if (String.Equals(property.Key, TraceParentPropertyName, StringComparison.OrdinalIgnoreCase))
            {
                traceParent = property.Value as string;
                break;
            }
        }

        if (ActivityContext.TryParse(traceParent, null, out _))
            applicationProperties[DiagnosticIdPropertyName] = traceParent!;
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

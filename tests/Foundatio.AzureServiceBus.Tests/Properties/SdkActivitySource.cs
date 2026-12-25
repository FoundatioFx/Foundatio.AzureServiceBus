using System;
using System.Runtime.CompilerServices;

namespace Foundatio.AzureServiceBus.Tests;

internal static class SdkActivitySource
{
    /// <summary>
    /// The SDK reads this switch once, in a static constructor, so it has to be set before any test touches the SDK.
    /// </summary>
    [ModuleInitializer]
    internal static void Enable()
    {
        AppContext.SetSwitch("Azure.Experimental.EnableActivitySource", true);
    }
}

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using Azure.Messaging.ServiceBus;
using Foundatio.Messaging;
using Foundatio.Serializer;
using Foundatio.Tests.Messaging;
using Foundatio.Tests.Utility;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Foundatio.AzureServiceBus.Tests.Messaging;

public class AzureServiceBusMessageBusTests : MessageBusTestBase
{
    // Azure Service Bus Emulator limitations documentation:
    // https://learn.microsoft.com/en-us/azure/service-bus-messaging/test-locally-with-service-bus-emulator
    // The emulator has connection quota limits and delayed message delivery may take longer than expected.
    private const string EmulatorLimitationsUrl = "https://learn.microsoft.com/en-us/azure/service-bus-messaging/test-locally-with-service-bus-emulator";

    private static readonly bool _isEmulator = IsEmulator();

    private static bool IsEmulator()
    {
        string? connectionString = Configuration.GetConnectionString("AzureServiceBusConnectionString");
        return !String.IsNullOrEmpty(connectionString) &&
            connectionString.Contains("UseDevelopmentEmulator=true", StringComparison.OrdinalIgnoreCase);
    }

    public AzureServiceBusMessageBusTests(ITestOutputHelper output) : base(output) { }

    protected override string ExpectedMessagingSystem => "azure.servicebus";

    protected override IMessageBus? GetMessageBus(Func<SharedMessageBusOptions, SharedMessageBusOptions>? config = null)
    {
        string? connectionString = Configuration.GetConnectionString("AzureServiceBusConnectionString");
        if (String.IsNullOrEmpty(connectionString))
            return null;

        return new AzureServiceBusMessageBus(o =>
        {
            o.ConnectionString(connectionString);
            o.Topic("test-messages");

            if (_isEmulator)
                o.SubscriptionName("test-subscription");

            // These options are not supported by the emulator
            if (!_isEmulator)
            {
                o.TopicEnableBatchedOperations(true);
                o.TopicEnablePartitioning(true);
                o.TopicSupportOrdering(false);
                o.TopicRequiresDuplicateDetection(false);
                o.SubscriptionAutoDeleteOnIdle(TimeSpan.FromMinutes(5));
                o.SubscriptionEnableBatchedOperations(true);
                o.SubscriptionMaxDeliveryCount(Int32.MaxValue);
            }

            o.PrefetchCount(500);
            o.LoggerFactory(Log);

            config?.Invoke(o.Target);

            return o;
        });
    }

    [Fact]
    public override Task CanUseMessageOptionsAsync()
    {
        return base.CanUseMessageOptionsAsync();
    }

    [Fact]
    public override Task CanSendMessageAsync()
    {
        return base.CanSendMessageAsync();
    }

    [Fact]
    public override Task CanHandleNullMessageAsync()
    {
        return base.CanHandleNullMessageAsync();
    }

    [Fact]
    public override Task CanSendDerivedMessageAsync()
    {
        return base.CanSendDerivedMessageAsync();
    }

    [Fact]
    public override Task CanSendMappedMessageAsync()
    {
        return base.CanSendMappedMessageAsync();
    }

    [Fact]
    public override async Task CanSendDelayedMessageAsync()
    {
        // Skip this test when using the emulator - the emulator's scheduled message delivery
        // is significantly slower than the cloud service. The test sends 2500 messages with
        // 0-100ms delays and expects all to be received within 30 seconds. The emulator
        // typically takes 60+ seconds due to its single-threaded message scheduling.
        // See emulator quotas: https://learn.microsoft.com/en-us/azure/service-bus-messaging/overview-emulator#usage-quotas
        if (_isEmulator)
        {
            _logger.LogWarning("Skipping {TestName}: Azure Service Bus Emulator scheduled message delivery is too slow for this test (60+ seconds vs 30 second timeout). See {Url}",
                nameof(CanSendDelayedMessageAsync), EmulatorLimitationsUrl);
            return;
        }

        await base.CanSendDelayedMessageAsync();
    }

    [Fact]
    public override Task CanSubscribeConcurrentlyAsync()
    {
        return base.CanSubscribeConcurrentlyAsync();
    }

    [Fact]
    public override async Task CanReceiveMessagesConcurrentlyAsync()
    {
        // Skip this test when using the emulator - the emulator has a limit of 10 concurrent
        // connections per namespace, which this test exceeds by creating multiple message bus instances.
        // See emulator quotas: https://learn.microsoft.com/en-us/azure/service-bus-messaging/overview-emulator#usage-quotas
        // "Number of concurrent connections to namespace: 10"
        if (_isEmulator)
        {
            _logger.LogWarning("Skipping {TestName}: Azure Service Bus Emulator has a limit of 10 concurrent connections per namespace. See {Url}",
                nameof(CanReceiveMessagesConcurrentlyAsync), EmulatorLimitationsUrl);
            return;
        }

        await base.CanReceiveMessagesConcurrentlyAsync();
    }

    [Fact]
    public override Task CanSendMessageToMultipleSubscribersAsync()
    {
        return base.CanSendMessageToMultipleSubscribersAsync();
    }

    [Fact]
    public override Task CanTolerateSubscriberFailureAsync()
    {
        return base.CanTolerateSubscriberFailureAsync();
    }

    [Fact]
    public override Task WillOnlyReceiveSubscribedMessageTypeAsync()
    {
        return base.WillOnlyReceiveSubscribedMessageTypeAsync();
    }

    [Fact]
    public override Task WillReceiveDerivedMessageTypesAsync()
    {
        return base.WillReceiveDerivedMessageTypesAsync();
    }

    [Fact]
    public override Task CanSubscribeToAllMessageTypesAsync()
    {
        return base.CanSubscribeToAllMessageTypesAsync();
    }

    [Fact]
    public override Task CanSubscribeToRawMessagesAsync()
    {
        return base.CanSubscribeToRawMessagesAsync();
    }

    [Fact]
    public override Task CanCancelSubscriptionAsync()
    {
        return base.CanCancelSubscriptionAsync();
    }

    [Fact]
    public override async Task WontKeepMessagesWithNoSubscribersAsync()
    {
        // Skip this test when using the emulator - the emulator requires subscriptions to be
        // pre-configured. The test publishes a message BEFORE subscribing and expects the message
        // NOT to be received. But since the subscription already exists in the emulator config,
        // it receives the message. This is a fundamental limitation of the emulator.
        // See emulator limitations: https://learn.microsoft.com/en-us/azure/service-bus-messaging/overview-emulator#known-limitations
        // "It doesn't support on-the-fly management operations through a client-side SDK."
        if (_isEmulator)
        {
            _logger.LogWarning("Skipping {TestName}: Azure Service Bus Emulator requires pre-configured subscriptions. The subscription receives messages even before the test subscribes. See {Url}",
                nameof(WontKeepMessagesWithNoSubscribersAsync), EmulatorLimitationsUrl);
            return;
        }

        await base.WontKeepMessagesWithNoSubscribersAsync();
    }

    [Fact]
    public override async Task CanReceiveFromMultipleSubscribersAsync()
    {
        // Skip this test when using the emulator - the emulator requires subscriptions to be
        // pre-configured and doesn't support creating them dynamically. All message bus instances
        // in the test share the same subscription, causing them to compete for messages rather
        // than each receiving a copy. This is a fundamental limitation of the emulator.
        // See emulator limitations: https://learn.microsoft.com/en-us/azure/service-bus-messaging/overview-emulator#known-limitations
        // "It doesn't support on-the-fly management operations through a client-side SDK."
        if (_isEmulator)
        {
            _logger.LogWarning("Skipping {TestName}: Azure Service Bus Emulator requires pre-configured subscriptions and doesn't support dynamic subscription creation. See {Url}",
                nameof(CanReceiveFromMultipleSubscribersAsync), EmulatorLimitationsUrl);
            return;
        }

        await base.CanReceiveFromMultipleSubscribersAsync();
    }

    [Fact]
    public override Task CanDisposeWithNoSubscribersOrPublishersAsync()
    {
        return base.CanDisposeWithNoSubscribersOrPublishersAsync();
    }

    [Fact]
    public override Task CanHandlePoisonedMessageAsync()
    {
        return base.CanHandlePoisonedMessageAsync();
    }

    [Fact]
    public async Task SubscribeAsync_WithPeekLockAndSubscriberFailure_RedeliversMessageAsync()
    {
        // Arrange
        using var messageBus = GetMessageBus(o =>
        {
            ((AzureServiceBusMessageBusOptions)o).SubscriptionReceiveMode = ServiceBusReceiveMode.PeekLock;
            return o;
        });
        if (messageBus is null)
            return;

        string data = Guid.NewGuid().ToString("N");
        int deliveries = 0;
        var redelivered = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

        try
        {
            await messageBus.SubscribeAsync<SimpleMessageA>(msg =>
            {
                if (msg.Data != data)
                    return;

                if (Interlocked.Increment(ref deliveries) is 1)
                    throw new InvalidOperationException("Simulated subscriber failure");

                redelivered.TrySetResult(true);
            }, TestCancellationToken);

            // Act
            await messageBus.PublishAsync(new SimpleMessageA { Data = data }, cancellationToken: TestCancellationToken);

            // Assert
            Assert.True(await redelivered.Task.WaitAsync(TimeSpan.FromSeconds(30), TestCancellationToken));
            Assert.Equal(2, Volatile.Read(ref deliveries));
        }
        finally
        {
            await CleanupMessageBusAsync(messageBus);
        }
    }

    [Fact]
    public override Task DisposeAsync_CalledMultipleTimes_IsIdempotentAsync()
    {
        return base.DisposeAsync_CalledMultipleTimes_IsIdempotentAsync();
    }

    [Fact]
    public override Task DisposeAsync_WhilePublishing_CompletesWithoutDeadlockAsync()
    {
        return base.DisposeAsync_WhilePublishing_CompletesWithoutDeadlockAsync();
    }

    [Fact]
    public override Task DisposeAsync_WithNoSubscribersOrPublishers_CompletesWithoutExceptionAsync()
    {
        return base.DisposeAsync_WithNoSubscribersOrPublishers_CompletesWithoutExceptionAsync();
    }

    [Fact]
    public override Task PublishAsync_AfterDispose_ThrowsMessageBusExceptionAsync()
    {
        return base.PublishAsync_AfterDispose_ThrowsMessageBusExceptionAsync();
    }

    [Fact]
    public override Task PublishAsync_WithCancellation_ThrowsOperationCanceledExceptionAsync()
    {
        return base.PublishAsync_WithCancellation_ThrowsOperationCanceledExceptionAsync();
    }

    [Fact]
    public override Task PublishAsync_WithDeliveryDelayExtension_DelaysDeliveryAsync()
    {
        return base.PublishAsync_WithDeliveryDelayExtension_DelaysDeliveryAsync();
    }

    [Fact]
    public override async Task PublishAsync_WithDelayedMessageAndDisposeBeforeDelivery_DiscardsMessageAsync()
    {
        await base.PublishAsync_WithDelayedMessageAndDisposeBeforeDelivery_DiscardsMessageAsync();

        // Service Bus keeps the scheduled message in the broker, so on the emulator's shared subscription it would be
        // delivered to a later test.
        if (!_isEmulator)
            return;

        using var messageBus = GetMessageBus();
        var serviceBus = Assert.IsType<AzureServiceBusMessageBus>(messageBus);
        await using var receiver = serviceBus.Client.CreateReceiver("test-messages", "test-subscription",
            new ServiceBusReceiverOptions { ReceiveMode = ServiceBusReceiveMode.ReceiveAndDelete });
        var scheduled = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), TestCancellationToken);
        Assert.Contains("ShouldBeDiscarded", scheduled?.Body.ToString());
    }

    [Fact]
    public override Task PublishAsync_WithSerializationFailure_ThrowsSerializerExceptionAsync()
    {
        return base.PublishAsync_WithSerializationFailure_ThrowsSerializerExceptionAsync();
    }

    [Fact]
    public override Task PublishAsync_WithUniqueId_PropagatesUniqueIdToSubscriberAsync()
    {
        return base.PublishAsync_WithUniqueId_PropagatesUniqueIdToSubscriberAsync();
    }

    [Fact]
    public override Task SubscribeAsync_AfterDispose_ThrowsMessageBusExceptionAsync()
    {
        return base.SubscribeAsync_AfterDispose_ThrowsMessageBusExceptionAsync();
    }

    [Fact]
    public override Task SubscribeAsync_CancelledToken_DoesNotTearDownInfrastructureAsync()
    {
        return base.SubscribeAsync_CancelledToken_DoesNotTearDownInfrastructureAsync();
    }

    [Fact]
    public override Task SubscribeAsync_ToRawIMessage_CanAccessAllPropertiesAsync()
    {
        return base.SubscribeAsync_ToRawIMessage_CanAccessAllPropertiesAsync();
    }

    [Fact]
    public override Task SubscribeAsync_WithCancellation_ThrowsOperationCanceledExceptionAsync()
    {
        return base.SubscribeAsync_WithCancellation_ThrowsOperationCanceledExceptionAsync();
    }

    [Fact]
    public override Task SubscribeAsync_WithCancellationTokenHandler_ReceivesCancellationTokenAsync()
    {
        return base.SubscribeAsync_WithCancellationTokenHandler_ReceivesCancellationTokenAsync();
    }

    [Fact]
    public override Task SubscribeAsync_WithDeserializationFailure_SkipsMessageAsync()
    {
        return base.SubscribeAsync_WithDeserializationFailure_SkipsMessageAsync();
    }

    [CulturedFact(["de-DE"])]
    public async Task SubscribeAsync_WithTypedProperties_UsesInvariantCultureAsync()
    {
        // Arrange
        using var bus = GetMessageBus();
        Assert.SkipWhen(bus is null, "Service Bus connection string is required.");
        var serviceBus = Assert.IsType<AzureServiceBusMessageBus>(bus);
        string id = Guid.NewGuid().ToString("N");
        var received = new TaskCompletionSource<IMessage>(TaskCreationOptions.RunContinuationsAsynchronously);
        try
        {
            await serviceBus.SubscribeAsync(message =>
            {
                if (String.Equals(message.UniqueId, id, StringComparison.Ordinal))
                    received.TrySetResult(message);
            }, TestCancellationToken);
            await using var sender = serviceBus.Client.CreateSender("test-messages");
            var outbound = new ServiceBusMessage("{}") { MessageId = id, ContentType = typeof(SimpleMessageA).FullName };
            outbound.ApplicationProperties["amount"] = 1234.5d;
            outbound.ApplicationProperties["CorrelationId"] = "application-correlation";

            // Act
            await sender.SendMessageAsync(outbound, TestCancellationToken);
            var message = await received.Task.WaitAsync(TimeSpan.FromSeconds(10), TestCancellationToken);

            // Assert
            Assert.Equal("1234.5", message.Properties["amount"]);
            Assert.Equal("application-correlation", message.Properties["CorrelationId"]);
        }
        finally
        {
            await CleanupMessageBusAsync(serviceBus);
        }
    }

    [Fact]
    public override Task SubscribeAsync_WithValidThenPoisonedMessage_DeliversOnlyValidMessageAsync()
    {
        return base.SubscribeAsync_WithValidThenPoisonedMessage_DeliversOnlyValidMessageAsync();
    }

    [Fact]
    public override Task PublishAsync_WithActiveActivity_WritesTraceParentPropertyAsync()
    {
        return base.PublishAsync_WithActiveActivity_WritesTraceParentPropertyAsync();
    }

    [Fact]
    public override Task PublishAsync_WithActiveActivity_SetsCorrelationIdToTraceParentAsync()
    {
        return base.PublishAsync_WithActiveActivity_SetsCorrelationIdToTraceParentAsync();
    }

    [Fact]
    public override Task PublishAsync_WithCallerCorrelationId_PreservesCorrelationIdAndWritesTraceParentAsync()
    {
        return base.PublishAsync_WithCallerCorrelationId_PreservesCorrelationIdAndWritesTraceParentAsync();
    }

    [Fact]
    public override Task PublishAsync_WithCallerTraceParent_DoesNotOverwriteAsync()
    {
        return base.PublishAsync_WithCallerTraceParent_DoesNotOverwriteAsync();
    }

    [Fact]
    public override Task PublishAsync_WithListener_CreatesProducerActivityAsync()
    {
        return base.PublishAsync_WithListener_CreatesProducerActivityAsync();
    }

    [Fact]
    public override Task SubscribeAsync_WithTraceParent_ContinuesProducerTraceAsync()
    {
        return base.SubscribeAsync_WithTraceParent_ContinuesProducerTraceAsync();
    }

    [Fact]
    public override Task SubscribeAsync_WithTraceParent_PassesRemoteParentToSamplerAsync()
    {
        return base.SubscribeAsync_WithTraceParent_PassesRemoteParentToSamplerAsync();
    }

    [Fact]
    public override Task SubscribeAsync_WithSampledOutFlag_StillContinuesTraceAsync()
    {
        return base.SubscribeAsync_WithSampledOutFlag_StillContinuesTraceAsync();
    }

    [Fact]
    public override Task SubscribeAsync_WithTraceStateAndBaggage_RoundTripsBothAsync()
    {
        return base.SubscribeAsync_WithTraceStateAndBaggage_RoundTripsBothAsync();
    }

    [Fact]
    public override Task SubscribeAsync_WithLegacyCorrelationIdOnly_ContinuesTraceAsync()
    {
        return base.SubscribeAsync_WithLegacyCorrelationIdOnly_ContinuesTraceAsync();
    }

    [Fact]
    public override Task SubscribeAsync_WithLegacyTraceStateKey_RestoresTraceStateAsync()
    {
        return base.SubscribeAsync_WithLegacyTraceStateKey_RestoresTraceStateAsync();
    }

    [Fact]
    public override Task SubscribeAsync_WithMixedCaseTraceParentKey_ContinuesTraceAsync()
    {
        return base.SubscribeAsync_WithMixedCaseTraceParentKey_ContinuesTraceAsync();
    }

    [Fact]
    public override Task SubscribeAsync_WithInvalidTraceParent_StartsNewRootAsync()
    {
        return base.SubscribeAsync_WithInvalidTraceParent_StartsNewRootAsync();
    }

    [Fact]
    public override Task SubscribeAsync_WithTraceContext_DoesNotTagTraceKeysAsync()
    {
        return base.SubscribeAsync_WithTraceContext_DoesNotTagTraceKeysAsync();
    }

    [Fact]
    public override Task PublishAsync_WithReusedOptions_DoesNotChangeCallerOptionsAsync()
    {
        return base.PublishAsync_WithReusedOptions_DoesNotChangeCallerOptionsAsync();
    }

    [Fact]
    public override Task SubscribeAsync_WithHierarchicalCorrelationId_ContinuesTraceAsync()
    {
        return base.SubscribeAsync_WithHierarchicalCorrelationId_ContinuesTraceAsync();
    }

    [Fact]
    public async Task SubscribeAsync_WithDiagnosticIdOnly_ContinuesTraceAsync()
    {
        // Arrange
        var (traceParent, traceId, spanId) = CreateTraceParent();

        // Act
        var result = await SendRawAndHandleAsync(message => message.ApplicationProperties["Diagnostic-Id"] = traceParent);

        // Assert
        Assert.NotNull(result.Activity);
        Assert.Equal(traceId, result.Activity.TraceId);
        Assert.Equal(spanId, result.Activity.ParentSpanId);
        Assert.True(result.Activity.HasRemoteParent);
        Assert.Equal(traceParent, result.Properties["traceparent"]);
        Assert.DoesNotContain(result.Properties.Keys, k => k.StartsWith("Diagnostic-", StringComparison.OrdinalIgnoreCase));
    }

    [Fact]
    public async Task SubscribeAsync_WithDiagnosticIdAndTraceParent_ContinuesTraceParentAsync()
    {
        // Arrange
        var (traceParent, traceId, spanId) = CreateTraceParent();
        var (diagnosticId, _, _) = CreateTraceParent();

        // Act
        var result = await SendRawAndHandleAsync(message =>
        {
            message.ApplicationProperties["Diagnostic-Id"] = diagnosticId;
            message.ApplicationProperties["TraceParent"] = traceParent;
        });

        // Assert
        Assert.NotNull(result.Activity);
        Assert.Equal(traceId, result.Activity.TraceId);
        Assert.Equal(spanId, result.Activity.ParentSpanId);
        Assert.Equal(traceParent, Assert.Single(result.Properties, p => String.Equals(p.Key, "traceparent", StringComparison.OrdinalIgnoreCase)).Value);
        Assert.DoesNotContain(result.Properties.Keys, k => k.StartsWith("Diagnostic-", StringComparison.OrdinalIgnoreCase));
    }

    [Fact]
    public async Task SubscribeAsync_WithDiagnosticIdAndInvalidTraceParent_StartsNewRootAsync()
    {
        // Arrange
        var (diagnosticId, traceId, _) = CreateTraceParent();

        // Act
        var result = await SendRawAndHandleAsync(message =>
        {
            message.ApplicationProperties["Diagnostic-Id"] = diagnosticId;
            message.ApplicationProperties["traceparent"] = "not-a-trace-parent";
        });

        // Assert
        Assert.NotNull(result.Activity);
        Assert.NotEqual(traceId, result.Activity.TraceId);
        Assert.False(result.Activity.HasRemoteParent);
        Assert.Equal("not-a-trace-parent", result.Properties["traceparent"]);
        Assert.DoesNotContain(result.Properties.Keys, k => k.StartsWith("Diagnostic-", StringComparison.OrdinalIgnoreCase));
    }

    [Fact]
    public async Task PublishAsync_WithActiveActivity_WritesDiagnosticIdMatchingTraceParentAsync()
    {
        // Arrange
        Assert.SkipUnless(_isEmulator, "Reads the emulator's fixed subscription with a raw receiver.");
        using var messageBus = GetMessageBus();
        var serviceBus = Assert.IsType<AzureServiceBusMessageBus>(messageBus);
        string id = Guid.NewGuid().ToString("N");

        try
        {
            using var collector = new ActivityCollector();
            using var producer = collector.ProducerSource.StartActivity("Producer");
            Assert.NotNull(producer);
            await using var receiver = serviceBus.Client.CreateReceiver("test-messages", "test-subscription");

            // Act
            await serviceBus.PublishAsync(new SimpleMessageA { Data = "Hello" }, new MessageOptions { UniqueId = id }, TestCancellationToken);

            // Assert
            ServiceBusReceivedMessage? received = null;
            while (received is null)
            {
                var message = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10), TestCancellationToken);
                Assert.NotNull(message);
                await receiver.CompleteMessageAsync(message, TestCancellationToken);
                if (String.Equals(message.MessageId, id, StringComparison.Ordinal))
                    received = message;
            }

            string traceParent = Assert.IsType<string>(received.ApplicationProperties["traceparent"]);
            AssertTraceParent(traceParent, producer.TraceId);
            Assert.Equal(traceParent, received.ApplicationProperties["Diagnostic-Id"]);
        }
        finally
        {
            await CleanupMessageBusAsync(serviceBus);
        }
    }

    [Fact]
    public async Task PublishAsync_WithSdkActivitySourceEnabled_KeepsFoundatioTraceParentAsync()
    {
        // Arrange
        using var messageBus = GetMessageBus();
        Assert.SkipWhen(messageBus is null, "Service Bus connection string is required.");

        try
        {
            var sdkActivities = new ConcurrentQueue<Activity>();
            using var sdkListener = new ActivityListener
            {
                ShouldListenTo = source => source.Name == "Azure.Messaging.ServiceBus.ServiceBusSender",
                Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
                ActivityStopped = sdkActivities.Enqueue
            };
            ActivitySource.AddActivityListener(sdkListener);
            using var collector = new ActivityCollector();
            using var producer = collector.ProducerSource.StartActivity("Producer");
            Assert.NotNull(producer);

            // Act
            var handled = await PublishAndHandleAsync(messageBus);

            // Assert
            var publish = await collector.WaitForStoppedAsync(a => a.OperationName == "Publish" && a.TraceId == producer.TraceId);
            Assert.Equal("azure.servicebus", publish.GetTagItem("messaging.system.name"));
            var send = Assert.Single(sdkActivities, a => a.OperationName == "ServiceBusSender.Send" && a.TraceId == producer.TraceId);
            Assert.Equal(publish.SpanId, send.ParentSpanId);
            var traceParent = Assert.Single(handled.Properties, p => String.Equals(p.Key, "traceparent", StringComparison.OrdinalIgnoreCase));
            var context = AssertTraceParent(traceParent.Value, producer.TraceId);
            Assert.Equal(publish.SpanId, context.SpanId);
            Assert.DoesNotContain(handled.Properties.Keys, k => k.StartsWith("Diagnostic-", StringComparison.OrdinalIgnoreCase));
        }
        finally
        {
            await CleanupMessageBusAsync(messageBus);
        }
    }

    private async Task<HandledMessage> SendRawAndHandleAsync(Action<ServiceBusMessage> configure)
    {
        using var messageBus = GetMessageBus();
        Assert.SkipWhen(messageBus is null, "Service Bus connection string is required.");
        var serviceBus = Assert.IsType<AzureServiceBusMessageBus>(messageBus);
        string id = Guid.NewGuid().ToString("N");

        try
        {
            using var collector = new ActivityCollector();
            var handled = new TaskCompletionSource<HandledMessage>(TaskCreationOptions.RunContinuationsAsynchronously);
            await serviceBus.SubscribeAsync<IMessage<SimpleMessageA>>(msg =>
            {
                if (String.Equals(msg.UniqueId, id, StringComparison.Ordinal))
                    handled.TrySetResult(new HandledMessage(msg.CorrelationId, new Dictionary<string, string>(msg.Properties), Activity.Current));
            }, TestCancellationToken);

            await using var sender = serviceBus.Client.CreateSender("test-messages");
            var message = new ServiceBusMessage(DefaultSerializer.Instance.SerializeToBytes(new SimpleMessageA { Data = "Hello" }))
            {
                MessageId = id,
                ContentType = $"{typeof(SimpleMessageA).FullName}, {typeof(SimpleMessageA).Assembly.GetName().Name}"
            };
            configure(message);
            await sender.SendMessageAsync(message, TestCancellationToken);

            return await handled.Task.WaitAsync(TimeSpan.FromSeconds(30), TestCancellationToken);
        }
        finally
        {
            await CleanupMessageBusAsync(serviceBus);
        }
    }
}

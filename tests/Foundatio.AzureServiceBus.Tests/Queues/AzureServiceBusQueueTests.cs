using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading.Tasks;
using Azure.Messaging.ServiceBus;
using Foundatio.AzureServiceBus.Queues;
using Foundatio.Queues;
using Foundatio.Serializer;
using Foundatio.Tests.Queue;
using Foundatio.Tests.Serializer;
using Foundatio.Tests.Utility;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Foundatio.AzureServiceBus.Tests.Queue;

public class AzureServiceBusQueueTests : QueueTestBase
{
    private const string EmulatorLimitationsUrl = "https://learn.microsoft.com/en-us/azure/service-bus-messaging/test-locally-with-service-bus-emulator";

    private static readonly bool _isEmulator = IsEmulator();
    private static readonly string _queueName = GetQueueName();

    private static bool IsEmulator()
    {
        string? connectionString = Configuration.GetConnectionString("AzureServiceBusConnectionString");
        return !String.IsNullOrEmpty(connectionString) &&
            connectionString.Contains("UseDevelopmentEmulator=true", StringComparison.OrdinalIgnoreCase);
    }

    private static string GetQueueName()
    {
        if (_isEmulator)
            return "foundatio-test-queue";

        return "foundatio-" + Guid.NewGuid().ToString("N")[..10];
    }

    public AzureServiceBusQueueTests(ITestOutputHelper output) : base(output)
    {
        Log.SetLogLevel<AzureServiceBusQueue<SimpleWorkItem>>(LogLevel.Trace);

        if (_isEmulator)
            _assertStats = false;
    }

    protected override string ExpectedMessagingSystem => "azure.servicebus";

    protected override IQueue<SimpleWorkItem>? GetQueue(int retries = 1, TimeSpan? workItemTimeout = null, TimeSpan? retryDelay = null, int[]? retryMultipliers = null, int deadLetterMaxItems = 100, bool runQueueMaintenance = true, TimeProvider? timeProvider = null, ISerializer? serializer = null, Func<SimpleWorkItem, string?>? groupIdResolver = null)
    {
        string? connectionString = Configuration.GetConnectionString("AzureServiceBusConnectionString");
        if (String.IsNullOrEmpty(connectionString))
            return null;

        var queue = new AzureServiceBusQueue<SimpleWorkItem>(o =>
        {
            o.ConnectionString(connectionString)
             .Name(_queueName)
             .Retries(retries)
             .WorkItemTimeout(workItemTimeout.GetValueOrDefault(TimeSpan.FromMinutes(5)))
             .DequeueInterval(TimeSpan.FromMilliseconds(500))
             .ReadQueueTimeout(TimeSpan.FromSeconds(2))
             .TimeProvider(timeProvider)
             .MetricsPollingInterval(TimeSpan.Zero)
             .Serializer(serializer)
             .LoggerFactory(Log);

            if (retryDelay.HasValue)
                o.RetryDelay(_ => retryDelay.Value);

            if (groupIdResolver is not null)
                o.GroupId(groupIdResolver);

            if (!_isEmulator)
            {
                o.AutoDeleteOnIdle(TimeSpan.FromMinutes(5))
                 .EnableBatchedOperations(true)
                 .EnablePartitioning(false)
                 .RequiresDuplicateDetection(false)
                 .RequiresSession(false);
            }

            return o;
        });

        _logger.LogDebug("Queue Id: {QueueId}", queue.QueueId);
        return queue;
    }

    protected override async Task CleanupQueueAsync(IQueue<SimpleWorkItem> queue)
    {
        if (queue is null)
            return;

        if (_isEmulator)
            await queue.DeleteQueueAsync();

        queue.Dispose();
    }

    [Fact]
    public override Task AbandonAsync_WhenRetriesExceeded_MovesToDeadletterAsync()
    {
        return base.AbandonAsync_WhenRetriesExceeded_MovesToDeadletterAsync();
    }

    [Fact]
    public async Task AbandonAsync_WithRetryDelayAndDuplicateDetection_RedeliversRetryAsync()
    {
        // Arrange
        string? connectionString = Configuration.GetConnectionString("AzureServiceBusConnectionString");
        Assert.SkipWhen(String.IsNullOrEmpty(connectionString), "Service Bus connection string is required.");
        Assert.NotNull(connectionString);

        string queueName = _isEmulator ? "foundatio-test-queue-duplicate-detection" : $"foundatio-dd-{Guid.NewGuid():N}";
        var retryDelay = TimeSpan.FromSeconds(1);
        await using var sender = CreateDuplicateDetectionQueue(requiresDuplicateDetection: true, canCreate: true);
        await using var receiver = CreateDuplicateDetectionQueue(requiresDuplicateDetection: _isEmulator, canCreate: false);

        try
        {
            await sender.DeleteQueueAsync();
            string? id = await sender.EnqueueAsync(new SimpleWorkItem { Data = "retry" }, new QueueEntryOptions
            {
                UniqueId = Guid.NewGuid().ToString("N"),
                GroupId = "group",
                CorrelationId = "correlation",
                Properties = { ["tenant"] = "a", ["operation-id"] = "payment-42" }
            });

            var original = Assert.IsType<AzureServiceBusQueueEntry<SimpleWorkItem>>(
                await receiver.DequeueAsync(TimeSpan.FromSeconds(5)));
            Assert.Equal(id, original.Id);
            Assert.Equal("payment-42", original.Properties["operation-id"]);

            var previous = original;
            for (int attempt = 2; attempt <= 3; attempt++)
            {
                // Act
                long started = Stopwatch.GetTimestamp();
                await previous.AbandonAsync();
                var retry = Assert.IsType<AzureServiceBusQueueEntry<SimpleWorkItem>>(
                    await receiver.DequeueAsync(TimeSpan.FromSeconds(15)));

                // Assert
                Assert.True(Stopwatch.GetElapsedTime(started) >= retryDelay - TimeSpan.FromMilliseconds(200));
                Assert.NotEqual(previous.UnderlyingMessage.MessageId, retry.UnderlyingMessage.MessageId);
                Assert.Equal(retry.UnderlyingMessage.MessageId, retry.Id);
                Assert.Equal(attempt, retry.Attempts);
                Assert.Equal("retry", retry.Value.Data);
                Assert.Equal("group", retry.GroupId);
                Assert.Equal("correlation", retry.CorrelationId);
                Assert.Equal("a", retry.Properties["tenant"]);
                Assert.Equal("payment-42", retry.Properties["operation-id"]);
                previous = retry;
            }

            await previous.CompleteAsync();
        }
        finally
        {
            await receiver.DeleteQueueAsync();
        }

        AzureServiceBusQueue<SimpleWorkItem> CreateDuplicateDetectionQueue(bool requiresDuplicateDetection, bool canCreate)
        {
            return new AzureServiceBusQueue<SimpleWorkItem>(new AzureServiceBusQueueOptions<SimpleWorkItem>
            {
                ConnectionString = connectionString,
                Name = queueName,
                CanCreateQueue = canCreate,
                RequiresDuplicateDetection = requiresDuplicateDetection,
                DuplicateDetectionHistoryTimeWindow = TimeSpan.FromMinutes(1),
                AutoDeleteOnIdle = TimeSpan.FromMinutes(5),
                Retries = 2,
                RetryDelay = _ => retryDelay,
                ReadQueueTimeout = TimeSpan.FromSeconds(2),
                MetricsPollingInterval = TimeSpan.Zero,
                LoggerFactory = Log
            });
        }
    }

    [Fact]
    public override Task CanAbandonQueueEntryOnceAsync()
    {
        return base.CanAbandonQueueEntryOnceAsync();
    }

    [Fact]
    public override Task CanAutoCompleteWorkerAsync()
    {
        return base.CanAutoCompleteWorkerAsync();
    }

    [Fact]
    public override Task CanCompleteQueueEntryOnceAsync()
    {
        return base.CanCompleteQueueEntryOnceAsync();
    }

    [Fact(Skip = "Dequeue Time takes forever")]
    public override Task CanDequeueEfficientlyAsync()
    {
        return base.CanDequeueEfficientlyAsync();
    }

    [Fact]
    public override Task CanDequeueWithCancelledTokenAsync()
    {
        return base.CanDequeueWithCancelledTokenAsync();
    }

    [Fact]
    public override Task CanDequeueWithLockingAsync()
    {
        return base.CanDequeueWithLockingAsync();
    }

    [Fact(Skip = "Not using this test because you can set specific delay times for servicebus")]
    public override Task CanDelayRetryAsync()
    {
        return base.CanDelayRetryAsync();
    }

    [Fact]
    public override Task CanDiscardDuplicateQueueEntriesAsync()
    {
        return base.CanDiscardDuplicateQueueEntriesAsync();
    }

    [Fact(Skip = "Azure Service Bus handles visibility timeout natively")]
    public override Task CanHandleAutoAbandonInWorker()
    {
        return base.CanHandleAutoAbandonInWorker();
    }

    [Fact]
    public override Task StartWorkingAsync_WhenDequeueThrows_KeepsWorkingAsync()
    {
        return base.StartWorkingAsync_WhenDequeueThrows_KeepsWorkingAsync();
    }

    [Fact]
    public override Task StartWorkingAsync_WhenAbandonThrows_KeepsWorkingAsync()
    {
        return base.StartWorkingAsync_WhenAbandonThrows_KeepsWorkingAsync();
    }

    [Fact]
    public override Task StartWorkingAsync_WhenCancelled_StopsWithoutWorkerErrorsAsync()
    {
        return base.StartWorkingAsync_WhenCancelled_StopsWithoutWorkerErrorsAsync();
    }

    [Fact]
    public override Task CanHandleErrorInWorkerAsync()
    {
        return base.CanHandleErrorInWorkerAsync();
    }

    [Fact]
    public override async Task CanHaveMultipleQueueInstancesAsync()
    {
        if (_isEmulator)
        {
            _logger.LogWarning("Skipping {TestName}: Azure Service Bus Emulator uses fixed MaxDeliveryCount which conflicts with this test's retries:0 requirement. See {Url}",
                nameof(CanHaveMultipleQueueInstancesAsync), EmulatorLimitationsUrl);
            return;
        }

        await base.CanHaveMultipleQueueInstancesAsync();
    }

    [Fact]
    public override async Task CanHaveMultipleQueueInstancesWithLockingAsync()
    {
        if (_isEmulator)
        {
            _logger.LogWarning("Skipping {TestName}: Azure Service Bus Emulator uses fixed MaxDeliveryCount which conflicts with this test's retries:0 requirement. See {Url}",
                nameof(CanHaveMultipleQueueInstancesWithLockingAsync), EmulatorLimitationsUrl);
            return;
        }

        await base.CanHaveMultipleQueueInstancesWithLockingAsync();
    }

    [Fact]
    public override async Task CanQueueAndDequeueMultipleWorkItemsAsync()
    {
        if (_isEmulator)
        {
            _logger.LogWarning("Skipping {TestName}: Azure Service Bus Emulator does not support the Management HTTP API for queue statistics. See {Url}",
                nameof(CanQueueAndDequeueMultipleWorkItemsAsync), EmulatorLimitationsUrl);
            return;
        }

        await base.CanQueueAndDequeueMultipleWorkItemsAsync();
    }

    [Fact]
    public override Task CanQueueAndDequeueWorkItemAsync()
    {
        return base.CanQueueAndDequeueWorkItemAsync();
    }

    [Fact]
    public override Task CanQueueAndDequeueWorkItemWithDelayAsync()
    {
        return base.CanQueueAndDequeueWorkItemWithDelayAsync();
    }

    [Fact(Skip = "Dequeue Time takes forever")]
    public override Task CanRenewLockAsync()
    {
        return base.CanRenewLockAsync();
    }

    [Fact(Skip = "Dequeue Time takes forever")]
    public override Task CanResumeDequeueEfficientlyAsync()
    {
        return base.CanResumeDequeueEfficientlyAsync();
    }

    [Fact]
    public override Task CanRunWorkItemWithMetricsAsync()
    {
        return base.CanRunWorkItemWithMetricsAsync();
    }

    [Fact]
    public override Task CanUseQueueOptionsAsync()
    {
        return base.CanUseQueueOptionsAsync();
    }

    [Fact]
    public override Task CanUseQueueWorkerAsync()
    {
        return base.CanUseQueueWorkerAsync();
    }

    [Fact]
    public override Task DequeueAsync_AfterAbandonWithMutatedValue_ReturnsOriginalValueAsync()
    {
        return base.DequeueAsync_AfterAbandonWithMutatedValue_ReturnsOriginalValueAsync();
    }

    [Fact]
    public override Task AbandonAsync_WithGroupId_PreservesGroupIdOnRetryAsync()
    {
        return base.AbandonAsync_WithGroupId_PreservesGroupIdOnRetryAsync();
    }

    [Fact]
    public override Task AbandonAsync_WithGroupIdAndRetryDelay_PreservesGroupIdOnRetryAsync()
    {
        return base.AbandonAsync_WithGroupIdAndRetryDelay_PreservesGroupIdOnRetryAsync();
    }

    [Fact]
    public override Task DequeueAsync_WithDispose_AutoAbandonsEntryAsync()
    {
        return base.DequeueAsync_WithDispose_AutoAbandonsEntryAsync();
    }

    [Fact]
    public override async Task DequeueAsync_WithPoisonMessage_MovesToDeadletterAsync()
    {
        if (!_isEmulator)
        {
            await base.DequeueAsync_WithPoisonMessage_MovesToDeadletterAsync();
            return;
        }

        const int retries = 2;
        var faultInjectingSerializer = new FaultInjectingSerializer();
        using var queue = GetQueue(retries: retries, retryDelay: TimeSpan.FromMilliseconds(250), serializer: faultInjectingSerializer);
        if (queue is null)
            return;

        try
        {
            await queue.DeleteQueueAsync();
            await AssertEmptyQueueAsync(queue);

            await queue.EnqueueAsync(new SimpleWorkItem { Data = "poison-test" });
            faultInjectingSerializer.ShouldFailOnDeserialize = true;

            for (int attempt = 0; attempt <= retries; attempt++)
            {
                var entry = await queue.DequeueAsync(TimeSpan.FromSeconds(5));
                Assert.Null(entry);

                var intermediateStats = await queue.GetQueueStatsAsync();
                _logger.LogInformation("Poison message attempt {Attempt}: Queued={Queued} Deadletter={Deadletter} Abandoned={Abandoned}",
                    attempt + 1, intermediateStats.Queued, intermediateStats.Deadletter, intermediateStats.Abandoned);
            }

            var stats = await queue.GetQueueStatsAsync();
            Assert.Equal(retries + 1, stats.Abandoned);
            Assert.Equal(0, stats.Queued);

            var finalEntry = await queue.DequeueAsync(TimeSpan.FromSeconds(2));
            Assert.Null(finalEntry);
        }
        finally
        {
            await CleanupQueueAsync(queue);
        }
    }

    [Fact]
    public override Task DequeueWaitWillGetSignaledAsync()
    {
        return base.DequeueWaitWillGetSignaledAsync();
    }

    [Fact]
    public override Task DuplicateDetection_WithDifferentIdentifiers_AcceptsBothItemsAsync()
    {
        return base.DuplicateDetection_WithDifferentIdentifiers_AcceptsBothItemsAsync();
    }

    [Fact]
    public override Task DuplicateDetection_WithExpiredWindow_AcceptsDuplicateAsync()
    {
        return base.DuplicateDetection_WithExpiredWindow_AcceptsDuplicateAsync();
    }

    [Fact]
    public override Task DuplicateDetection_WithNullIdentifier_AcceptsAllItemsAsync()
    {
        return base.DuplicateDetection_WithNullIdentifier_AcceptsAllItemsAsync();
    }

    [Fact]
    public override Task EnqueueAsync_WhenEnqueuingHandlerClearsGroupId_EnqueuesWithoutGroupAsync()
    {
        return base.EnqueueAsync_WhenEnqueuingHandlerClearsGroupId_EnqueuesWithoutGroupAsync();
    }

    [Fact]
    public override Task EnqueueAsync_WithEmptyGroupId_EnqueuesWithoutGroupAsync()
    {
        return base.EnqueueAsync_WithEmptyGroupId_EnqueuesWithoutGroupAsync();
    }

    [Fact]
    public async Task EnqueueAsync_WithGroupId_DoesNotClaimGroupedDeliveryAsync()
    {
        // Arrange: the queue is not session-enabled and cannot receive from sessions, so GroupId cannot affect delivery
        using var queue = GetQueue();
        if (queue is null)
            return;

        try
        {
            await queue.DeleteQueueAsync();
            await AssertEmptyQueueAsync(queue);

            // Act
            await queue.EnqueueAsync(new SimpleWorkItem { Data = "no-grouped-delivery" }, new QueueEntryOptions { GroupId = "tenant-123" });

            // Assert
            Assert.Contains(Log.LogEntries, e => e.LogLevel == LogLevel.Debug && e.Message.Contains("delivery order or fairness"));
            var entry = await queue.DequeueAsync(TimeSpan.FromSeconds(5));
            Assert.NotNull(entry);
            await entry.CompleteAsync();
        }
        finally
        {
            await CleanupQueueAsync(queue);
        }
    }

    [Fact]
    public override Task EnqueueAsync_WithGroupId_RoundTripsGroupIdAsync()
    {
        return base.EnqueueAsync_WithGroupId_RoundTripsGroupIdAsync();
    }

    [Fact]
    public async Task EnqueueAsync_WithGroupId_SendsGroupIdAsSessionIdAsync()
    {
        // Arrange
        using var queue = GetQueue();
        if (queue is null)
            return;

        try
        {
            await queue.DeleteQueueAsync();
            await AssertEmptyQueueAsync(queue);

            // Act
            await queue.EnqueueAsync(new SimpleWorkItem { Data = "session-id-test" }, new QueueEntryOptions { GroupId = "tenant-123" });

            // Assert
            var entry = await queue.DequeueAsync(TimeSpan.FromSeconds(5));
            var serviceBusEntry = Assert.IsType<AzureServiceBusQueueEntry<SimpleWorkItem>>(entry);
            Assert.Equal("tenant-123", serviceBusEntry.UnderlyingMessage.SessionId);
            Assert.Equal("tenant-123", serviceBusEntry.GroupId);
            await serviceBusEntry.CompleteAsync();
        }
        finally
        {
            await CleanupQueueAsync(queue);
        }
    }

    [Fact]
    public async Task EnqueueAsync_WithoutUniqueId_ReturnsDequeuedEntryIdAsync()
    {
        // Arrange
        var queue = GetQueue();
        Assert.SkipWhen(queue is null, "Service Bus connection string is required.");
        Assert.NotNull(queue);

        try
        {
            await queue.DeleteQueueAsync();
            string? enqueuedId = null;
            queue.Enqueued.AddHandler((_, args) =>
            {
                enqueuedId = args.Entry.Id;
                return Task.CompletedTask;
            });

            // Act
            string? id = await queue.EnqueueAsync(new SimpleWorkItem { Data = "id" });
            var entry = await queue.DequeueAsync(TimeSpan.FromSeconds(5));

            // Assert
            Assert.False(String.IsNullOrEmpty(id));
            Assert.NotNull(entry);
            Assert.Equal(id, enqueuedId);
            Assert.Equal(id, entry.Id);
            await entry.CompleteAsync();
        }
        finally
        {
            await CleanupQueueAsync(queue);
        }
    }

    [Fact]
    public override Task EnqueueAsync_WithSerializationError_ThrowsAndLeavesQueueEmptyAsync()
    {
        return base.EnqueueAsync_WithSerializationError_ThrowsAndLeavesQueueEmptyAsync();
    }

    [Fact]
    public async Task EnqueueAsync_WithSessionIdAndGroupId_UsesSessionIdAsync()
    {
        // Arrange
        using var queue = GetQueue();
        if (queue is null)
            return;

        try
        {
            await queue.DeleteQueueAsync();
            await AssertEmptyQueueAsync(queue);

            // Act
            await queue.EnqueueAsync(new SimpleWorkItem { Data = "session-id-test" },
                new AzureServiceBusQueueEntryOptions { GroupId = "tenant-123", SessionId = "session-456" });

            // Assert
            var entry = await queue.DequeueAsync(TimeSpan.FromSeconds(5));
            var serviceBusEntry = Assert.IsType<AzureServiceBusQueueEntry<SimpleWorkItem>>(entry);
            Assert.Equal("session-456", serviceBusEntry.UnderlyingMessage.SessionId);
            Assert.Equal("session-456", serviceBusEntry.GroupId);
            await serviceBusEntry.CompleteAsync();
        }
        finally
        {
            await CleanupQueueAsync(queue);
        }
    }

    [Fact]
    public override Task EnqueueAsync_WithReusedOptions_DoesNotChangeCallerOptionsAsync()
    {
        return base.EnqueueAsync_WithReusedOptions_DoesNotChangeCallerOptionsAsync();
    }

    [Fact]
    public override Task EnqueueAsync_WhenResolverReturnsEmpty_EnqueuesWithoutGroupAsync()
    {
        return base.EnqueueAsync_WhenResolverReturnsEmpty_EnqueuesWithoutGroupAsync();
    }

    [Fact]
    public override Task EnqueueAsync_WhenResolverReturnsNull_EnqueuesWithoutGroupAsync()
    {
        return base.EnqueueAsync_WhenResolverReturnsNull_EnqueuesWithoutGroupAsync();
    }

    [Fact]
    public override Task EnqueueAsync_WithActivity_AppliesCorrelationBeforeEnqueuingHandlersAsync()
    {
        return base.EnqueueAsync_WithActivity_AppliesCorrelationBeforeEnqueuingHandlersAsync();
    }

    [Fact]
    public override Task EnqueueAsync_WithEmptyGroupIdAndResolver_UsesPayloadValueAsync()
    {
        return base.EnqueueAsync_WithEmptyGroupIdAndResolver_UsesPayloadValueAsync();
    }

    [Fact]
    public override Task EnqueueAsync_WithExplicitGroupId_OverridesResolverAsync()
    {
        return base.EnqueueAsync_WithExplicitGroupId_OverridesResolverAsync();
    }

    [Fact]
    public override Task EnqueueAsync_WithGroupIdResolver_DoesNotChangeCallerOptionsAsync()
    {
        return base.EnqueueAsync_WithGroupIdResolver_DoesNotChangeCallerOptionsAsync();
    }

    [Fact]
    public override Task EnqueueAsync_WithGroupIdResolver_UsesPayloadValueAsync()
    {
        return base.EnqueueAsync_WithGroupIdResolver_UsesPayloadValueAsync();
    }

    [Fact]
    public override Task EnqueueAsync_WithReusedOptionsAndGroupIdResolver_EnqueuesEachMessageAsync()
    {
        return base.EnqueueAsync_WithReusedOptionsAndGroupIdResolver_EnqueuesEachMessageAsync();
    }

    [Fact]
    public override Task EnqueueAsync_WithUniqueId_UsesProvidedIdAsync()
    {
        return base.EnqueueAsync_WithUniqueId_UsesProvidedIdAsync();
    }

    [Fact(Skip = "Azure Service Bus deadletter retrieval requires different API pattern")]
    public override Task GetDeadletterItemsAsync_WithDeadletteredEntry_ReturnsItemsAsync()
    {
        return base.GetDeadletterItemsAsync_WithDeadletteredEntry_ReturnsItemsAsync();
    }

    [Fact]
    public override Task GetQueueActivity_AfterEnqueueAndDequeue_ReturnsTimestampsAsync()
    {
        return base.GetQueueActivity_AfterEnqueueAndDequeue_ReturnsTimestampsAsync();
    }

    [Fact]
    public override Task GetQueueEntryMetadata_AfterDequeue_ReturnsValidTimestampsAsync()
    {
        return base.GetQueueEntryMetadata_AfterDequeue_ReturnsValidTimestampsAsync();
    }

    [Fact]
    public override Task MaintainJobNotAbandon_NotWorkTimeOutEntry()
    {
        return base.MaintainJobNotAbandon_NotWorkTimeOutEntry();
    }

    [Fact]
    public override Task QueueEntry_EntryType_ReturnsCorrectTypeAsync()
    {
        return base.QueueEntry_EntryType_ReturnsCorrectTypeAsync();
    }

    [Fact]
    public override Task QueueEntry_GetValue_ReturnsUntypedValueAsync()
    {
        return base.QueueEntry_GetValue_ReturnsUntypedValueAsync();
    }

    [CulturedFact(["de-DE", "th-TH"])]
    public void QueueEntry_WithTypedProperties_UsesInvariantCulture()
    {
        // Arrange
        using var queue = new InMemoryQueue<SimpleWorkItem>(o => o.LoggerFactory(Log).MetricsPollingInterval(TimeSpan.Zero));
        var message = ServiceBusModelFactory.ServiceBusReceivedMessage(messageId: "id", properties: new Dictionary<string, object>
        {
            ["amount"] = 1234.5m,
            ["date"] = new DateTime(2026, 10, 5, 12, 34, 56, DateTimeKind.Utc),
            ["text"] = "001,50",
            ["empty"] = String.Empty,
            ["missing"] = null!,
            ["CorrelationId"] = "reserved",
            ["_attempts"] = 2,
            ["diagnostic-custom"] = "trace"
        });

        // Act
        var entry = new AzureServiceBusQueueEntry<SimpleWorkItem>(message, new SimpleWorkItem(), queue);

        // Assert
        Assert.Equal(4, entry.Properties.Count);
        Assert.Equal("1234.5", entry.Properties["amount"]);
        Assert.Equal("10/05/2026 12:34:56", entry.Properties["date"]);
        Assert.Equal("001,50", entry.Properties["text"]);
        Assert.Equal(String.Empty, entry.Properties["empty"]);
        Assert.IsType<decimal>(message.ApplicationProperties["amount"]);
    }

    [Fact]
    public override Task VerifyDelayedRetryAttemptsAsync()
    {
        return base.VerifyDelayedRetryAttemptsAsync();
    }

    [Fact]
    public override Task VerifyRetryAttemptsAsync()
    {
        return base.VerifyRetryAttemptsAsync();
    }

    [Fact(Skip = "Dequeue Time takes forever")]
    public override Task WillNotWaitForItemAsync()
    {
        return base.WillNotWaitForItemAsync();
    }

    [Fact]
    public override Task WillWaitForItemAsync()
    {
        return base.WillWaitForItemAsync();
    }

    [Fact(Skip = "Dequeue Time takes forever")]
    public override Task WorkItemsWillTimeoutAsync()
    {
        return base.WorkItemsWillTimeoutAsync();
    }

    [Fact]
    public override Task WorkItemsWillGetMovedToDeadletterAsync()
    {
        return base.WorkItemsWillGetMovedToDeadletterAsync();
    }

    [Fact]
    public override Task EnqueueAsync_WithActiveActivity_WritesTraceParentPropertyAsync()
    {
        return base.EnqueueAsync_WithActiveActivity_WritesTraceParentPropertyAsync();
    }

    [Fact]
    public override Task EnqueueAsync_WithListener_CreatesProducerActivityAsync()
    {
        return base.EnqueueAsync_WithListener_CreatesProducerActivityAsync();
    }

    [Fact]
    public override Task EnqueueAsync_WithActiveActivity_SetsCorrelationIdToTraceParentAsync()
    {
        return base.EnqueueAsync_WithActiveActivity_SetsCorrelationIdToTraceParentAsync();
    }

    [Fact]
    public override Task EnqueueAsync_WithUniqueId_TagsSingleMessageIdAsync()
    {
        return base.EnqueueAsync_WithUniqueId_TagsSingleMessageIdAsync();
    }

    [Fact]
    public override Task DequeueAsync_WithTraceContext_RoundTripsTraceKeysAsync()
    {
        return base.DequeueAsync_WithTraceContext_RoundTripsTraceKeysAsync();
    }

    [Fact]
    public override Task AbandonAsync_WithTraceContext_RetryKeepsTraceContextAsync()
    {
        return base.AbandonAsync_WithTraceContext_RetryKeepsTraceContextAsync();
    }

    [Fact]
    public async Task EnqueueAsync_WithActiveActivity_WritesDiagnosticIdMatchingTraceParentAsync()
    {
        // Arrange
        using var queue = GetQueue();
        Assert.SkipWhen(queue is null, "Service Bus connection string is required.");

        try
        {
            await queue.DeleteQueueAsync();
            using var collector = new ActivityCollector();
            using var producer = collector.ProducerSource.StartActivity("Producer");
            Assert.NotNull(producer);

            // Act
            await queue.EnqueueAsync(new SimpleWorkItem { Data = "Hello" });

            // Assert
            var enqueue = await collector.WaitForStoppedAsync(a => a.OperationName == "Enqueue" && a.TraceId == producer.TraceId);
            Assert.Equal("azure.servicebus", enqueue.GetTagItem("messaging.system.name"));
            var entry = Assert.IsType<AzureServiceBusQueueEntry<SimpleWorkItem>>(await queue.DequeueAsync(TimeSpan.FromSeconds(5)));
            string traceParent = Assert.IsType<string>(entry.UnderlyingMessage.ApplicationProperties["traceparent"]);
            AssertTraceParent(traceParent, producer.TraceId);
            Assert.Equal(traceParent, entry.UnderlyingMessage.ApplicationProperties["Diagnostic-Id"]);
            await entry.CompleteAsync();
        }
        finally
        {
            await CleanupQueueAsync(queue);
        }
    }

    [Fact]
    public async Task AbandonAsync_WithDiagnosticIdOnlyAndRetryDelay_RetryKeepsTraceContextAsync()
    {
        // Arrange
        using var queue = GetQueue(retryDelay: TimeSpan.FromMilliseconds(250));
        Assert.SkipWhen(queue is null, "Service Bus connection string is required.");
        var serviceBusQueue = Assert.IsType<AzureServiceBusQueue<SimpleWorkItem>>(queue);
        string traceParent = $"00-{ActivityTraceId.CreateRandom()}-{ActivitySpanId.CreateRandom()}-01";

        try
        {
            await queue.DeleteQueueAsync();
            await using var sender = serviceBusQueue.Client.CreateSender(_queueName);
            var message = new ServiceBusMessage(DefaultSerializer.Instance.SerializeToBytes(new SimpleWorkItem { Data = "Hello" }));
            message.ApplicationProperties["Diagnostic-Id"] = traceParent;
            await sender.SendMessageAsync(message, TestCancellationToken);

            var original = Assert.IsType<AzureServiceBusQueueEntry<SimpleWorkItem>>(await queue.DequeueAsync(TimeSpan.FromSeconds(5)));
            Assert.Equal(traceParent, original.Properties["traceparent"]);

            // Act
            await original.AbandonAsync();
            var retry = Assert.IsType<AzureServiceBusQueueEntry<SimpleWorkItem>>(await queue.DequeueAsync(TimeSpan.FromSeconds(15)));

            // Assert
            Assert.NotEqual(original.UnderlyingMessage.SequenceNumber, retry.UnderlyingMessage.SequenceNumber);
            Assert.Equal(2, retry.Attempts);
            Assert.Equal(traceParent, retry.Properties["traceparent"]);
            Assert.DoesNotContain(retry.Properties.Keys, k => k.StartsWith("Diagnostic-", StringComparison.OrdinalIgnoreCase));
            Assert.Equal(traceParent, retry.UnderlyingMessage.ApplicationProperties["traceparent"]);
            Assert.Equal(traceParent, retry.UnderlyingMessage.ApplicationProperties["Diagnostic-Id"]);
            await retry.CompleteAsync();
        }
        finally
        {
            await CleanupQueueAsync(queue);
        }
    }
}

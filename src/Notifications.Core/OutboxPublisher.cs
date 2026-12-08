namespace Notifications.Core;

/// <summary>
/// Reads unsent outbox rows and publishes them. A row is marked processed only
/// after the broker confirmed the publish, so a crash in between means a retry,
/// not a lost message. Consumers are expected to be idempotent because a retry
/// can deliver the same message twice.
/// </summary>
public sealed class OutboxPublisher
{
    private readonly IOutboxStore _store;
    private readonly IMessageBus _bus;

    public OutboxPublisher(IOutboxStore store, IMessageBus bus)
    {
        _store = store;
        _bus = bus;
    }

    public async Task<int> PublishPendingAsync(int batchSize, CancellationToken cancellationToken)
    {
        var pending = await _store.GetPendingAsync(batchSize, cancellationToken);
        var published = 0;

        foreach (var message in pending)
        {
            try
            {
                await _bus.PublishAsync(message.Type, message.Payload, cancellationToken);
                await _store.MarkProcessedAsync(message.Id, cancellationToken);
                published++;
            }
            catch (Exception ex)
            {
                await _store.MarkFailedAsync(message.Id, ex.Message, cancellationToken);
            }
        }

        if (pending.Count > 0) await _store.SaveChangesAsync(cancellationToken);
        return published;
    }
}

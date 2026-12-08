namespace Notifications.Core;

public interface IOutboxStore
{
    Task AddAsync(OutboxMessage message, CancellationToken cancellationToken);
    Task<IReadOnlyList<OutboxMessage>> GetPendingAsync(int batchSize, CancellationToken cancellationToken);
    Task MarkProcessedAsync(Guid messageId, CancellationToken cancellationToken);
    Task MarkFailedAsync(Guid messageId, string error, CancellationToken cancellationToken);
    Task SaveChangesAsync(CancellationToken cancellationToken);
}

public interface IMessageBus
{
    Task PublishAsync(string routingKey, string payload, CancellationToken cancellationToken);
}

/// <summary>Remembers handled message ids so a redelivered message is not handled twice.</summary>
public interface IInboxStore
{
    Task<bool> TryMarkProcessedAsync(string messageId, CancellationToken cancellationToken);
}

public interface INotificationSender
{
    Task SendAsync(NotificationEvent notification, CancellationToken cancellationToken);
}

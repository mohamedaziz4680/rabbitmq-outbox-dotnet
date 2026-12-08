namespace Notifications.Core;

/// <summary>
/// The consumer side of the pattern: check the message id first, then handle it.
/// If the same message arrives twice (a broker redelivery, a retry after a
/// publish that looked failed), the second copy is acknowledged and skipped.
/// </summary>
public sealed class NotificationDispatcher
{
    private readonly IInboxStore _inbox;
    private readonly INotificationSender _sender;

    public NotificationDispatcher(IInboxStore inbox, INotificationSender sender)
    {
        _inbox = inbox;
        _sender = sender;
    }

    public async Task<bool> DispatchAsync(NotificationEvent notification, CancellationToken cancellationToken)
    {
        if (!await _inbox.TryMarkProcessedAsync(notification.Id.ToString(), cancellationToken))
            return false;

        await _sender.SendAsync(notification, cancellationToken);
        return true;
    }
}

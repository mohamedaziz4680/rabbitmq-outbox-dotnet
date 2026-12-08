using System.Text.Json;

namespace Notifications.Core;

public static class NotificationFactory
{
    public const string MessageType = "notification.created";

    /// <summary>Builds the event and its outbox row together, so callers cannot forget one of them.</summary>
    public static (NotificationEvent Notification, OutboxMessage Outbox) Create(string recipient, string channel, string message)
    {
        var notification = NotificationEvent.Create(recipient, channel, message);
        var payload = JsonSerializer.Serialize(notification);
        return (notification, new OutboxMessage(Guid.NewGuid(), MessageType, payload, notification.CreatedAt));
    }
}

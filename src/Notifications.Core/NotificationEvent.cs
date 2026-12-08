namespace Notifications.Core;

/// <summary>The business event we want other services to hear about.</summary>
public sealed record NotificationEvent(
    Guid Id,
    string Recipient,
    string Channel,
    string Message,
    DateTimeOffset CreatedAt)
{
    public static NotificationEvent Create(string recipient, string channel, string message) =>
        new(Guid.NewGuid(), recipient, channel, message, DateTimeOffset.UtcNow);
}

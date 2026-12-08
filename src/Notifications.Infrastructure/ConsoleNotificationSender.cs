using Microsoft.Extensions.Logging;
using Notifications.Core;

namespace Notifications.Infrastructure;

/// <summary>Stands in for email/SMS/push. Swap this one class to send for real.</summary>
public sealed class ConsoleNotificationSender : INotificationSender
{
    private readonly ILogger<ConsoleNotificationSender> _logger;

    public ConsoleNotificationSender(ILogger<ConsoleNotificationSender> logger) => _logger = logger;

    public Task SendAsync(NotificationEvent notification, CancellationToken cancellationToken)
    {
        _logger.LogInformation("Sending {Channel} to {Recipient}: {Message}",
            notification.Channel, notification.Recipient, notification.Message);
        return Task.CompletedTask;
    }
}

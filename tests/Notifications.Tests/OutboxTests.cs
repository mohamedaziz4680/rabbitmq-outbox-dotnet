using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Notifications.Core;
using Notifications.Infrastructure;
using Xunit;

namespace Notifications.Tests;

public class OutboxTests
{
    private static (NotificationsDbContext Db, SqliteConnection Connection) CreateDb()
    {
        var connection = new SqliteConnection("Filename=:memory:");
        connection.Open();
        var options = new DbContextOptionsBuilder<NotificationsDbContext>().UseSqlite(connection).Options;
        var db = new NotificationsDbContext(options);
        db.Database.EnsureCreated();
        return (db, connection);
    }

    private sealed class RecordingBus : IMessageBus
    {
        public List<(string RoutingKey, string Payload)> Published { get; } = new();
        public bool FailNextPublish { get; set; }

        public Task PublishAsync(string routingKey, string payload, CancellationToken cancellationToken)
        {
            if (FailNextPublish)
            {
                FailNextPublish = false;
                throw new InvalidOperationException("broker unavailable");
            }

            Published.Add((routingKey, payload));
            return Task.CompletedTask;
        }
    }

    [Fact]
    public async Task The_notification_and_its_outbox_row_are_written_together()
    {
        var (db, connection) = CreateDb();
        using (connection)
        {
            var (notification, outbox) = NotificationFactory.Create("demo@example.com", "email", "Hello");

            await db.Notifications.AddAsync(new NotificationRecord
            {
                Id = notification.Id,
                Recipient = notification.Recipient,
                Channel = notification.Channel,
                Message = notification.Message,
                CreatedAt = notification.CreatedAt
            });
            await db.AddAsync(outbox);
            await db.SaveChangesAsync();

            Assert.Equal(1, await db.Notifications.CountAsync());
            var stored = await db.Outbox.SingleAsync();
            Assert.Equal(NotificationFactory.MessageType, stored.Type);
            Assert.Null(stored.ProcessedAt);
            Assert.Contains(notification.Id.ToString(), stored.Payload);
        }
    }

    [Fact]
    public async Task Publishing_marks_the_row_processed()
    {
        var (db, connection) = CreateDb();
        using (connection)
        {
            var (_, outbox) = NotificationFactory.Create("demo@example.com", "email", "Hello");
            await db.AddAsync(outbox);
            await db.SaveChangesAsync();

            var bus = new RecordingBus();
            var publisher = new OutboxPublisher(db, bus);

            var published = await publisher.PublishPendingAsync(10, CancellationToken.None);

            Assert.Equal(1, published);
            Assert.Single(bus.Published);
            Assert.Equal(NotificationFactory.MessageType, bus.Published[0].RoutingKey);
            Assert.NotNull((await db.Outbox.SingleAsync()).ProcessedAt);
        }
    }

    [Fact]
    public async Task A_failed_publish_keeps_the_row_pending_and_records_the_attempt()
    {
        var (db, connection) = CreateDb();
        using (connection)
        {
            var (_, outbox) = NotificationFactory.Create("demo@example.com", "email", "Hello");
            await db.AddAsync(outbox);
            await db.SaveChangesAsync();

            var bus = new RecordingBus { FailNextPublish = true };
            var publisher = new OutboxPublisher(db, bus);

            var published = await publisher.PublishPendingAsync(10, CancellationToken.None);

            Assert.Equal(0, published);
            var stored = await db.Outbox.SingleAsync();
            Assert.Null(stored.ProcessedAt);
            Assert.Equal(1, stored.Attempts);
            Assert.Contains("broker unavailable", stored.LastError);

            // next pass, broker is back
            Assert.Equal(1, await publisher.PublishPendingAsync(10, CancellationToken.None));
            Assert.NotNull((await db.Outbox.SingleAsync()).ProcessedAt);
        }
    }

    [Fact]
    public async Task A_redelivered_message_is_handled_only_once()
    {
        var (db, connection) = CreateDb();
        using (connection)
        {
            var sender = new CountingSender();
            var dispatcher = new NotificationDispatcher(db, sender);
            var notification = NotificationEvent.Create("demo@example.com", "email", "Hello");

            var first = await dispatcher.DispatchAsync(notification, CancellationToken.None);
            var second = await dispatcher.DispatchAsync(notification, CancellationToken.None);

            Assert.True(first);
            Assert.False(second);
            Assert.Equal(1, sender.Calls);
        }
    }

    private sealed class CountingSender : INotificationSender
    {
        public int Calls { get; private set; }

        public Task SendAsync(NotificationEvent notification, CancellationToken cancellationToken)
        {
            Calls++;
            return Task.CompletedTask;
        }
    }
}

using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage.ValueConversion;
using Notifications.Core;

namespace Notifications.Infrastructure;

public sealed class NotificationRecord
{
    public Guid Id { get; set; }
    public string Recipient { get; set; } = string.Empty;
    public string Channel { get; set; } = string.Empty;
    public string Message { get; set; } = string.Empty;
    public DateTimeOffset CreatedAt { get; set; }
}

public sealed class ProcessedMessage
{
    public string MessageId { get; set; } = string.Empty;
    public DateTimeOffset ProcessedAt { get; set; }
}

public sealed class NotificationsDbContext : DbContext, IOutboxStore, IInboxStore
{
    public NotificationsDbContext(DbContextOptions<NotificationsDbContext> options) : base(options) { }

    public DbSet<NotificationRecord> Notifications => Set<NotificationRecord>();
    public DbSet<OutboxMessage> Outbox => Set<OutboxMessage>();
    public DbSet<ProcessedMessage> ProcessedMessages => Set<ProcessedMessage>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        // SQLite cannot ORDER BY a DateTimeOffset, so these are stored as Unix milliseconds.
        var dateTimeOffset = new ValueConverter<DateTimeOffset, long>(
            value => value.ToUnixTimeMilliseconds(),
            value => DateTimeOffset.FromUnixTimeMilliseconds(value));
        var nullableDateTimeOffset = new ValueConverter<DateTimeOffset?, long?>(
            value => value.HasValue ? value.Value.ToUnixTimeMilliseconds() : (long?)null,
            value => value.HasValue ? DateTimeOffset.FromUnixTimeMilliseconds(value.Value) : (DateTimeOffset?)null);

        modelBuilder.Entity<NotificationRecord>().HasKey(n => n.Id);
        modelBuilder.Entity<NotificationRecord>().Property(n => n.CreatedAt).HasConversion(dateTimeOffset);
        modelBuilder.Entity<ProcessedMessage>().HasKey(p => p.MessageId);
        modelBuilder.Entity<ProcessedMessage>().Property(p => p.ProcessedAt).HasConversion(dateTimeOffset);

        var outbox = modelBuilder.Entity<OutboxMessage>();
        outbox.ToTable("Outbox");
        outbox.HasKey(o => o.Id);
        outbox.Property(o => o.Type).IsRequired().HasMaxLength(100);
        outbox.Property(o => o.Payload).IsRequired();
        outbox.Property(o => o.OccurredAt).HasConversion(dateTimeOffset);
        outbox.Property(o => o.ProcessedAt).HasConversion(nullableDateTimeOffset);
        outbox.HasIndex(o => o.ProcessedAt);
    }

    // DbContext.SaveChangesAsync returns Task<int>; the store contract is just Task.
    async Task IOutboxStore.SaveChangesAsync(CancellationToken cancellationToken)
        => await base.SaveChangesAsync(cancellationToken);

    public async Task AddAsync(OutboxMessage message, CancellationToken cancellationToken)
        => await Outbox.AddAsync(message, cancellationToken);

    public async Task<IReadOnlyList<OutboxMessage>> GetPendingAsync(int batchSize, CancellationToken cancellationToken)
        => await Outbox
            .Where(o => o.ProcessedAt == null)
            .OrderBy(o => o.OccurredAt)
            .Take(batchSize)
            .ToListAsync(cancellationToken);

    public async Task MarkProcessedAsync(Guid messageId, CancellationToken cancellationToken)
    {
        var message = await Outbox.FindAsync(new object?[] { messageId }, cancellationToken);
        message?.MarkProcessed();
    }

    public async Task MarkFailedAsync(Guid messageId, string error, CancellationToken cancellationToken)
    {
        var message = await Outbox.FindAsync(new object?[] { messageId }, cancellationToken);
        message?.MarkFailed(error);
    }

    public async Task<bool> TryMarkProcessedAsync(string messageId, CancellationToken cancellationToken)
    {
        if (await ProcessedMessages.AnyAsync(p => p.MessageId == messageId, cancellationToken)) return false;

        await ProcessedMessages.AddAsync(new ProcessedMessage
        {
            MessageId = messageId,
            ProcessedAt = DateTimeOffset.UtcNow
        }, cancellationToken);

        await SaveChangesAsync(cancellationToken);
        return true;
    }
}

namespace Notifications.Core;

/// <summary>
/// A message waiting to be published. It is written in the same database
/// transaction as the business change, so the two can never drift apart.
/// </summary>
public sealed class OutboxMessage
{
    public Guid Id { get; private set; }
    public string Type { get; private set; } = string.Empty;
    public string Payload { get; private set; } = string.Empty;
    public DateTimeOffset OccurredAt { get; private set; }
    public DateTimeOffset? ProcessedAt { get; private set; }
    public int Attempts { get; private set; }
    public string? LastError { get; private set; }

    private OutboxMessage() { } // persistence

    public OutboxMessage(Guid id, string type, string payload, DateTimeOffset occurredAt)
    {
        if (string.IsNullOrWhiteSpace(type)) throw new ArgumentException("Type is required.", nameof(type));
        if (string.IsNullOrWhiteSpace(payload)) throw new ArgumentException("Payload is required.", nameof(payload));

        Id = id;
        Type = type;
        Payload = payload;
        OccurredAt = occurredAt;
    }

    public void MarkProcessed() => ProcessedAt = DateTimeOffset.UtcNow;

    public void MarkFailed(string error)
    {
        Attempts++;
        LastError = error;
    }
}

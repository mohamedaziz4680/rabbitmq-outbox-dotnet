using Microsoft.EntityFrameworkCore;
using Microsoft.OpenApi.Models;
using Notifications.Core;
using Notifications.Infrastructure;

var builder = WebApplication.CreateBuilder(args);

var rabbitOptions = builder.Configuration.GetSection("RabbitMq").Get<RabbitMqOptions>() ?? new RabbitMqOptions();
var connectionString = builder.Configuration.GetConnectionString("Default") ?? "Data Source=notifications.db";

builder.Services.AddSingleton(rabbitOptions);
builder.Services.AddDbContext<NotificationsDbContext>(options => options.UseSqlite(connectionString));
builder.Services.AddScoped<IOutboxStore>(sp => sp.GetRequiredService<NotificationsDbContext>());
builder.Services.AddScoped<IInboxStore>(sp => sp.GetRequiredService<NotificationsDbContext>());
builder.Services.AddScoped<OutboxPublisher>();
builder.Services.AddScoped<NotificationDispatcher>();
builder.Services.AddSingleton<INotificationSender, ConsoleNotificationSender>();
builder.Services.AddSingleton<IMessageBus, RabbitMqBus>();
builder.Services.AddHostedService<OutboxPublisherService>();
builder.Services.AddHostedService<NotificationConsumerService>();

builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen(options =>
{
    options.SwaggerDoc("v1", new OpenApiInfo
    {
        Title = "Notifications - transactional outbox with RabbitMQ",
        Version = "v1",
        Description = "Write the business row and the outbox row in one transaction, publish with confirms, consume idempotently, dead-letter after retries."
    });
});

var app = builder.Build();

using (var scope = app.Services.CreateScope())
{
    var db = scope.ServiceProvider.GetRequiredService<NotificationsDbContext>();
    await db.Database.EnsureCreatedAsync();
}

app.UseSwagger();
app.UseSwaggerUI();

app.MapGet("/health", () => Results.Ok(new { status = "ok" }));

// One SaveChanges == one transaction: the notification and its outbox row are written together.
app.MapPost("/notifications", async (CreateNotificationRequest request, NotificationsDbContext db, CancellationToken ct) =>
{
    if (string.IsNullOrWhiteSpace(request.Recipient) || string.IsNullOrWhiteSpace(request.Message))
        return Results.ValidationProblem(new Dictionary<string, string[]>
        {
            ["recipient"] = new[] { "Recipient and message are required." }
        });

    var (notification, outbox) = NotificationFactory.Create(request.Recipient, request.Channel ?? "email", request.Message);

    await db.Notifications.AddAsync(new NotificationRecord
    {
        Id = notification.Id,
        Recipient = notification.Recipient,
        Channel = notification.Channel,
        Message = notification.Message,
        CreatedAt = notification.CreatedAt
    }, ct);

    await db.AddAsync(outbox, ct);
    await db.SaveChangesAsync(ct);

    return Results.Created($"/notifications/{notification.Id}", new { id = notification.Id, outboxId = outbox.Id });
});

app.MapGet("/notifications", async (NotificationsDbContext db, CancellationToken ct) =>
    Results.Ok(await db.Notifications.OrderByDescending(n => n.CreatedAt).Take(50).ToListAsync(ct)));

app.MapGet("/outbox", async (NotificationsDbContext db, CancellationToken ct) =>
    Results.Ok(await db.Outbox.OrderBy(o => o.OccurredAt).Take(50).ToListAsync(ct)));

// Useful in the demo: publish now instead of waiting for the background service.
app.MapPost("/outbox/drain", async (OutboxPublisher publisher, CancellationToken ct) =>
    Results.Ok(new { published = await publisher.PublishPendingAsync(50, ct) }));

app.Run();

public sealed record CreateNotificationRequest(string Recipient, string? Channel, string Message);

public partial class Program { }

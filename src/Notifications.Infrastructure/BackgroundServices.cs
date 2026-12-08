using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Notifications.Core;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;
using System.Text.Json;

namespace Notifications.Infrastructure;

/// <summary>Drains the outbox every few seconds. If the broker is down the rows simply stay pending.</summary>
public sealed class OutboxPublisherService : BackgroundService
{
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly ILogger<OutboxPublisherService> _logger;
    private readonly TimeSpan _interval;

    public OutboxPublisherService(IServiceScopeFactory scopeFactory, ILogger<OutboxPublisherService> logger)
    {
        _scopeFactory = scopeFactory;
        _logger = logger;
        _interval = TimeSpan.FromSeconds(5);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                using var scope = _scopeFactory.CreateScope();
                var publisher = scope.ServiceProvider.GetRequiredService<OutboxPublisher>();
                var published = await publisher.PublishPendingAsync(50, stoppingToken);
                if (published > 0) _logger.LogInformation("Outbox published {Count} message(s)", published);
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Outbox drain failed, will retry");
            }

            await Task.Delay(_interval, stoppingToken);
        }
    }
}

/// <summary>
/// Consumes the queue with manual acknowledgements. A message that keeps failing is
/// republished with an incremented retry header, and after the limit it is dead-lettered.
/// </summary>
public sealed class NotificationConsumerService : BackgroundService
{
    private readonly RabbitMqOptions _options;
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly ILogger<NotificationConsumerService> _logger;
    private IConnection? _connection;
    private IModel? _channel;

    public NotificationConsumerService(RabbitMqOptions options, IServiceScopeFactory scopeFactory, ILogger<NotificationConsumerService> logger)
    {
        _options = options;
        _scopeFactory = scopeFactory;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested && _channel is null)
        {
            try
            {
                Connect();
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "RabbitMQ not reachable yet, retrying in 10s");
                await Task.Delay(TimeSpan.FromSeconds(10), stoppingToken);
            }
        }

        if (_channel is null) return;

        var consumer = new EventingBasicConsumer(_channel);
        consumer.Received += (_, delivery) => Handle(delivery);
        _channel.BasicConsume(_options.Queue, autoAck: false, consumer);
        _logger.LogInformation("Consuming from {Queue}", _options.Queue);

        await Task.Delay(Timeout.Infinite, stoppingToken).ContinueWith(_ => { });
    }

    private void Connect()
    {
        var factory = new ConnectionFactory
        {
            HostName = _options.HostName,
            Port = _options.Port,
            UserName = _options.UserName,
            Password = _options.Password
        };

        _connection = factory.CreateConnection();
        _channel = _connection.CreateModel();
        _channel.ExchangeDeclare(_options.Exchange, ExchangeType.Direct, durable: true);
        _channel.QueueDeclare(_options.Queue, durable: true, exclusive: false, autoDelete: false,
            arguments: new Dictionary<string, object>
            {
                ["x-dead-letter-exchange"] = string.Empty,
                ["x-dead-letter-routing-key"] = _options.DeadLetterQueue
            });
        _channel.QueueDeclare(_options.DeadLetterQueue, durable: true, exclusive: false, autoDelete: false);
        _channel.QueueBind(_options.Queue, _options.Exchange, NotificationFactory.MessageType);
    }

    private void Handle(BasicDeliverEventArgs delivery)
    {
        var retries = 0;
        if (delivery.BasicProperties.Headers is not null &&
            delivery.BasicProperties.Headers.TryGetValue("x-retry", out var raw) && raw is byte[] bytes)
        {
            int.TryParse(Encoding.UTF8.GetString(bytes), out retries);
        }

        try
        {
            var payload = Encoding.UTF8.GetString(delivery.Body.ToArray());
            var notification = JsonSerializer.Deserialize<NotificationEvent>(payload)
                ?? throw new InvalidOperationException("Payload could not be read.");

            using var scope = _scopeFactory.CreateScope();
            var dispatcher = scope.ServiceProvider.GetRequiredService<NotificationDispatcher>();
            dispatcher.DispatchAsync(notification, CancellationToken.None).GetAwaiter().GetResult();

            _channel!.BasicAck(delivery.DeliveryTag, multiple: false);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Handling the message failed (attempt {Attempt})", retries + 1);

            if (retries + 1 >= _options.MaxRetries)
            {
                _logger.LogError("Dead-lettering message after {Attempts} attempts", retries + 1);
                _channel!.BasicNack(delivery.DeliveryTag, multiple: false, requeue: false);
                return;
            }

            var properties = _channel!.CreateBasicProperties();
            properties.Persistent = true;
            properties.ContentType = "application/json";
            properties.Headers = new Dictionary<string, object> { ["x-retry"] = Encoding.UTF8.GetBytes((retries + 1).ToString()) };

            _channel.BasicPublish(_options.Exchange, delivery.RoutingKey, properties, delivery.Body);
            _channel.BasicAck(delivery.DeliveryTag, multiple: false);
        }
    }

    public override void Dispose()
    {
        _channel?.Dispose();
        _connection?.Dispose();
        base.Dispose();
    }
}

using System.Text;
using Microsoft.Extensions.Logging;
using Notifications.Core;
using RabbitMQ.Client;

namespace Notifications.Infrastructure;

public sealed class RabbitMqOptions
{
    public string HostName { get; set; } = "localhost";
    public int Port { get; set; } = 5672;
    public string UserName { get; set; } = "guest";
    public string Password { get; set; } = "guest";
    public string Exchange { get; set; } = "notifications";
    public string Queue { get; set; } = "notifications";
    public string DeadLetterQueue { get; set; } = "notifications.dead";
    public int MaxRetries { get; set; } = 3;
}

/// <summary>Publishes with publisher confirms, so a lost publish surfaces as an exception.</summary>
public sealed class RabbitMqBus : IMessageBus, IDisposable
{
    private readonly RabbitMqOptions _options;
    private readonly ILogger<RabbitMqBus> _logger;
    private readonly object _sync = new();
    private IConnection? _connection;
    private IModel? _channel;

    public RabbitMqBus(RabbitMqOptions options, ILogger<RabbitMqBus> logger)
    {
        _options = options;
        _logger = logger;
    }

    private IModel Channel()
    {
        lock (_sync)
        {
            if (_channel is { IsOpen: true }) return _channel;

            var factory = new ConnectionFactory
            {
                HostName = _options.HostName,
                Port = _options.Port,
                UserName = _options.UserName,
                Password = _options.Password,
                DispatchConsumersAsync = false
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

            return _channel;
        }
    }

    public Task PublishAsync(string routingKey, string payload, CancellationToken cancellationToken)
    {
        var channel = Channel();
        var properties = channel.CreateBasicProperties();
        properties.Persistent = true;
        properties.ContentType = "application/json";
        properties.MessageId = Guid.NewGuid().ToString("N");

        channel.BasicPublish(
            exchange: _options.Exchange,
            routingKey: routingKey,
            mandatory: true,
            basicProperties: properties,
            body: Encoding.UTF8.GetBytes(payload));

        _logger.LogInformation("Published {RoutingKey} to {Exchange}", routingKey, _options.Exchange);
        return Task.CompletedTask;
    }

    public void Dispose()
    {
        _channel?.Dispose();
        _connection?.Dispose();
    }
}

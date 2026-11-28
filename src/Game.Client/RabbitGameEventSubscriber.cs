using System.IO;
using System.Net.Sockets;
using System.Threading.Channels;
using Game.Core;
using Google.Protobuf;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;

namespace Game.Client;

public sealed class RabbitGameEventSubscriber(RabbitMqConnectionOptions options)
    : IPlayerEventSubscriber, IAsyncDisposable
{
    public RabbitMqConnectionOptions ConnectionOptions { get; } = options;

    private readonly SemaphoreSlim _lifecycleGate = new(1, 1);
    private IConnection? _connection;
    private IChannel? _channel;
    private Channel<GameEvent>? _events;

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        await _lifecycleGate.WaitAsync(cancellationToken);
        try
        {
            if (_connection is { IsOpen: true } && _channel is { IsOpen: true } && _events is not null)
            {
                return;
            }

            await DisposeResourcesAsync();
            var events = Channel.CreateUnbounded<GameEvent>(
                new UnboundedChannelOptions { SingleReader = true, SingleWriter = false });

            try
            {
                var factory = new ConnectionFactory
                {
                    HostName = ConnectionOptions.Host,
                    Port = ConnectionOptions.Port,
                    UserName = ConnectionOptions.UserName,
                    Password = ConnectionOptions.Password
                };
                var connection = await factory.CreateConnectionAsync(cancellationToken);
                IChannel? channel = null;
                try
                {
                    channel = await connection.CreateChannelAsync(cancellationToken: cancellationToken);
                    await channel.ExchangeDeclareAsync(
                        exchange: ConnectionOptions.ExchangeName, type: ExchangeType.Topic,
                        durable: true, autoDelete: false, cancellationToken: cancellationToken);

                    // Step 5: Temporary, exclusive, auto-delete queue (auto-named by RabbitMQ)
                    var queue = await channel.QueueDeclareAsync(
                        queue: string.Empty, durable: false, exclusive: true, autoDelete: true,
                        cancellationToken: cancellationToken);

                    // Steps 6 & 7: Bind the queue to BOTH routing keys (preserves FIFO order!)
                    await channel.QueueBindAsync(queue: queue.QueueName, exchange: ConnectionOptions.ExchangeName,
                        routingKey: ConnectionOptions.TurnRoutingKey, cancellationToken: cancellationToken);
                    await channel.QueueBindAsync(queue: queue.QueueName, exchange: ConnectionOptions.ExchangeName,
                        routingKey: ConnectionOptions.ScoresRoutingKey, cancellationToken: cancellationToken);

                    Task HandleEventReceivedAsync(object sender, BasicDeliverEventArgs delivery)
                    {
                        try
                        {
                            events.Writer.TryWrite(RabbitGameEventDeserializer.Deserialize(
                                delivery.RoutingKey, delivery.Body, ConnectionOptions));
                        }
                        catch (Exception ex) when (ex is InvalidDataException or InvalidProtocolBufferException or FormatException)
                        {
                            events.Writer.TryComplete(new GameEventSubscriptionException("Se recibió un evento RabbitMQ inválido.", ex));
                        }
                        return Task.CompletedTask;
                    }

                    Task HandleConsumerShutdownAsync(object sender, ShutdownEventArgs shutdown)
                    {
                        if (!cancellationToken.IsCancellationRequested)
                            events.Writer.TryComplete(new GameEventSubscriptionException(
                                "El canal de eventos RabbitMQ se cerró.", new IOException("Canal RabbitMQ cerrado.")));
                        return Task.CompletedTask;
                    }

                    // Step 8: Subscribe using RabbitMQ.Client v7 async events (ReceivedAsync & ShutdownAsync!)
                    var consumer = new AsyncEventingBasicConsumer(channel);
                    consumer.ReceivedAsync += HandleEventReceivedAsync;
                    consumer.ShutdownAsync += HandleConsumerShutdownAsync;

                    // Step 9 & 10: Start consuming & assign fields
                    await channel.BasicConsumeAsync(queue: queue.QueueName, autoAck: true, consumer: consumer, cancellationToken: cancellationToken);
                    _connection = connection;
                    _channel = channel;
                    _events = events;
                }
                catch
                {
                    if (channel is not null) await channel.DisposeAsync();
                    await connection.DisposeAsync();
                    throw;
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception exception) when (IsBrokerFailure(exception))
            {
                throw new GameEventSubscriptionException("No se pudo conectar al servicio RabbitMQ.", exception);
            }
        }
        finally
        {
            _lifecycleGate.Release();
        }
    }

    public async IAsyncEnumerable<GameEvent> ReadEventsAsync(
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        Channel<GameEvent> events;
        await _lifecycleGate.WaitAsync(cancellationToken);
        try
        {
            events = _events ?? throw new InvalidOperationException("El suscriptor no está iniciado.");
        }
        finally
        {
            _lifecycleGate.Release();
        }

        while (await events.Reader.WaitToReadAsync(cancellationToken))
        {
            while (events.Reader.TryRead(out var item))
            {
                yield return item;
            }
        }
    }

    public async ValueTask DisposeAsync()
    {
        await _lifecycleGate.WaitAsync();
        try
        {
            await DisposeResourcesAsync();
        }
        finally
        {
            _lifecycleGate.Release();
        }
    }

    private async Task DisposeResourcesAsync()
    {
        if (_channel is not null)
        {
            await _channel.DisposeAsync();
            _channel = null;
        }

        if (_connection is not null)
        {
            await _connection.DisposeAsync();
            _connection = null;
        }

        if (_events is not null)
        {
            _events.Writer.TryComplete();
            _events = null;
        }
    }

    private static bool IsBrokerFailure(Exception exception) =>
        exception is BrokerUnreachableException or SocketException or IOException or TimeoutException;
}

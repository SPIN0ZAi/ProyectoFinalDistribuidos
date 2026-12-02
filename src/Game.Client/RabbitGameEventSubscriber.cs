using System.IO;
using System.Net.Sockets;
using System.Threading.Channels;
using Game.Core;
using Google.Protobuf;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;

namespace Game.Client;

// Client-side RabbitMQ subscriber: creates a private temporary queue per player and streams incoming events
// into a thread-safe System.Threading.Channels.Channel<GameEvent> for ConsoleGame to consume asynchronously.
public sealed class RabbitGameEventSubscriber(RabbitMqConnectionOptions options)
    : IPlayerEventSubscriber, IAsyncDisposable
{
    public RabbitMqConnectionOptions ConnectionOptions { get; } = options;

    public const string ExchangeName = "distributed-dice";
    public const string TurnRoutingKey = "game.turn";
    public const string ScoresRoutingKey = "game.scores";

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
            // Bridge between RabbitMQ callback threads and ConsoleGame's UI loop (non-blocking producer/consumer channel).
            var events = Channel.CreateUnbounded<GameEvent>(
                new UnboundedChannelOptions { SingleReader = true, SingleWriter = false });

            try
            {
                // 1 & 2. Connect to the RabbitMQ broker using Host/Port/Credentials from options.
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
                    // 3 & 4. Open AMQP channel and declare durable Topic exchange (must match Server's ExchangeDeclareAsync).
                    channel = await connection.CreateChannelAsync(cancellationToken: cancellationToken);
                    await channel.ExchangeDeclareAsync(
                        exchange: ExchangeName, 
                        type: ExchangeType.Topic, 
                        durable: true, 
                        autoDelete: false, 
                        cancellationToken: cancellationToken);

                    // 5. Declare an anonymous, exclusive, auto-delete queue per client (amq.gen-...):
                    // - Why NOT share 1 queue? Shared queues round-robin messages so only 1 player would get each update!
                    // - exclusive: true -> only this player reads it; autoDelete: true -> broker cleans RAM on exit!
                    var queue = await channel.QueueDeclareAsync(
                        queue: string.Empty, 
                        durable: false, 
                        exclusive: true, 
                        autoDelete: true,
                        cancellationToken: cancellationToken);

                    // 6 & 7. Bind THIS single queue to BOTH routing keys (Turn + Scores) rather than 2 separate queues,
                    // guaranteeing strict FIFO delivery order so scores never overtake turn changes!
                    await channel.QueueBindAsync(
                        queue: queue.QueueName, 
                        exchange: ExchangeName, 
                        routingKey: TurnRoutingKey, 
                        cancellationToken: cancellationToken);

                    await channel.QueueBindAsync(
                        queue: queue.QueueName, 
                        exchange: ExchangeName, 
                        routingKey: ScoresRoutingKey, 
                        cancellationToken: cancellationToken);

                    // Callback fired whenever RabbitMQ pushes a message into our temporary queue.
                    Task HandleEventReceivedAsync(object sender, BasicDeliverEventArgs delivery)
                    {
                        try
                        {
                            events.Writer.TryWrite(
                                RabbitGameEventDeserializer.Deserialize(delivery.RoutingKey, delivery.Body));
                        }
                        catch (Exception exception) when (
                            exception is InvalidDataException or InvalidProtocolBufferException or FormatException)
                        {
                            events.Writer.TryComplete(
                                new GameEventSubscriptionException("Se recibió un evento RabbitMQ inválido.", exception));
                        }

                        return Task.CompletedTask;
                    }

                    // Callback fired if RabbitMQ broker stops/crashes mid-game: marks the stream closed with an exception
                    // so ConsoleGame sets _eventStreamAvailable = false and falls back to gRPC GetStateAsync ("dirt road").
                    Task HandleConsumerShutdownAsync(object sender, ShutdownEventArgs shutdown)
                    {
                        if (!cancellationToken.IsCancellationRequested)
                        {
                            events.Writer.TryComplete(
                                new GameEventSubscriptionException(
                                    "El canal de eventos RabbitMQ se cerró.",
                                    new IOException("Canal RabbitMQ cerrado.")));
                        }

                        return Task.CompletedTask;
                    }

                    // 8. Register async event handlers (RabbitMQ.Client v7 uses ReceivedAsync & ShutdownAsync).
                    var consumer = new AsyncEventingBasicConsumer(channel); 
                    consumer.ReceivedAsync += HandleEventReceivedAsync; 
                    consumer.ShutdownAsync += HandleConsumerShutdownAsync;

                    // 9. Start consuming messages immediately with autoAck: true (ephemeral live updates).
                    await channel.BasicConsumeAsync(
                        queue: queue.QueueName, 
                        autoAck:true, 
                        consumer: consumer, 
                        cancellationToken: cancellationToken); 
                    
                    // 10. Commit handles to class fields only after everything succeeded.
                    _connection = connection; 
                    _channel = channel; 
                    _events = events;

                }
                catch
                {
                    if (channel is not null)
                    {
                        await channel.DisposeAsync();
                    }

                    await connection.DisposeAsync();
                    throw;
                }
            }
            catch (Exception exception) when (IsBrokerFailure(exception))
            {
                // Complete the channel cleanly and throw GameEventSubscriptionException so ConsoleGame starts in degraded mode!
                events.Writer.TryComplete();
                throw new GameEventSubscriptionException(
                    "No se pudo iniciar la suscripción a RabbitMQ.",
                    exception);
            }
        }
        finally
        {
            _lifecycleGate.Release();
        }
    }

    public IAsyncEnumerable<GameEvent> ReadEventsAsync(CancellationToken cancellationToken)
    {
        var events = _events ??
            throw new InvalidOperationException("La suscripción RabbitMQ debe iniciarse antes de leer eventos.");
        return events.Reader.ReadAllAsync(cancellationToken);
    }

    private static bool IsBrokerFailure(Exception exception) =>
        exception is RabbitMQClientException or IOException or SocketException or TimeoutException;

    private async ValueTask DisposeResourcesAsync()
    {
        _events?.Writer.TryComplete();
        _events = null;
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
            _lifecycleGate.Dispose();
        }
    }
}

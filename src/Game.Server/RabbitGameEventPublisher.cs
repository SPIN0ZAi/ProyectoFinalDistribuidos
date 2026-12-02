using System.IO;
using System.Net.Sockets;
using Game.Core;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;

namespace Game.Server;

// Server-side RabbitMQ publisher: broadcasts TurnChangedEvent and ScoresUpdatedEvent to all connected players.
// Why Topic exchange instead of Fanout? Topic supports routing-key wildcards (e.g. 'game.turn', 'game.scores', 'game.*'),
// so future scoreboard/spectator services can filter only score updates without receiving turn chatter.
public sealed class RabbitGameEventPublisher(RabbitMqConnectionOptions options)
    : IGameEventPublisher, IAsyncDisposable
{
    public const string ExchangeName = "distributed-dice";
    public const string TurnRoutingKey = "game.turn";
    public const string ScoresRoutingKey = "game.scores";
    public RabbitMqConnectionOptions ConnectionOptions { get; } = options;

    // Async semaphore prevents multiple concurrent threads from opening duplicate TCP connections when reconnecting.
    private readonly SemaphoreSlim _connectionGate = new(1, 1);
    private IConnection? _connection;
    private IChannel? _channel;

    // Called at Server startup to eagerly test broker reachability (wrapped in try/catch in Program.cs).
    public async Task InitializeAsync(CancellationToken cancellationToken = default)
    {
        try
        {
            _ = await GetChannelAsync(cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception exception) when (IsBrokerFailure(exception))
        {
            // Translate broker outage into GameEventDeliveryException so Server degrades gracefully to gRPC-only.
            throw new GameEventDeliveryException("No se pudo conectar al servicio RabbitMQ.", exception);
        }
    }

    public async ValueTask PublishAsync(GameEvent gameEvent, CancellationToken cancellationToken)
    {
        var message = RabbitGameEventSerializer.Serialize(gameEvent);
        try
        {
            // Gets open AMQP channel or lazily reconnects if RabbitMQ restarted mid-game!
            var channel = await GetChannelAsync(cancellationToken);
            await channel.BasicPublishAsync(
                exchange: ExchangeName,
                routingKey: message.RoutingKey, // "game.turn" or "game.scores"
                body: message.Body,
                cancellationToken: cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception exception) when (IsBrokerFailure(exception))
        {
            // Non-fatal: caught in GameCoordinator.PublishEventsAsync to return an EventDeliveryWarning instead of crashing.
            throw new GameEventDeliveryException(
                $"No se pudo publicar el evento {message.RoutingKey} en RabbitMQ.",
                exception);
        }
    }

    // Double-checked locking lazy reconnection: fast lock-free check first, then serialized reconnect inside _connectionGate.
    private async ValueTask<IChannel> GetChannelAsync(CancellationToken cancellationToken)
    {
        if (_connection is { IsOpen: true } && _channel is { IsOpen: true } openChannel)
        {
            return openChannel;
        }

        await _connectionGate.WaitAsync(cancellationToken);
        try
        {
            // Re-check inside lock in case another thread already reconnected while we were waiting.
            if (_connection is { IsOpen: true } && _channel is { IsOpen: true } existingChannel)
            {
                return existingChannel;
            }

            // Dispose stale handles cleanly before opening a new connection.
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

            try
            {
                // 1. Crea la factoria de conexiones (Host/Port/Credentials from appsettings.json or env vars)
                var factory = new ConnectionFactory
                {
                    HostName = ConnectionOptions.Host,
                    Port = ConnectionOptions.Port,
                    UserName = ConnectionOptions.UserName,
                    Password = ConnectionOptions.Password
                };

                // 2. Abre la conexión TCP al broker RabbitMQ
                _connection = await factory.CreateConnectionAsync(cancellationToken);

                // 3. Abre un canal AMQP multiplexado sobre la conexión TCP
                _channel = await _connection.CreateChannelAsync(cancellationToken: cancellationToken);

                // 4. Declara el exchange tipo TOPIC y durable (idempotente entre servidor y clientes)
                await _channel.ExchangeDeclareAsync(
                    exchange: ExchangeName,
                    type: ExchangeType.Topic,
                    durable: true,
                    autoDelete: false,
                    cancellationToken: cancellationToken);

                return _channel;
            }
            catch
            {
                // Null-safe cleanup on failure so partial handles don't leak (and no NullReferenceException!).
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

                throw;
            }
        }
        finally
        {
            _connectionGate.Release();
        }
    }

    private static bool IsBrokerFailure(Exception exception) =>
        exception is RabbitMQClientException or IOException or SocketException or TimeoutException;

    public async ValueTask DisposeAsync()
    {
        await _connectionGate.WaitAsync();
        try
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
        }
        finally
        {
            _connectionGate.Release();
            _connectionGate.Dispose();
        }
    }

}

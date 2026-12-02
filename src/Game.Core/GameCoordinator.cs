namespace Game.Core;

// Singleton domain engine (the "brain") on the Server. Enforces all game rules, turn order,
// concurrency locks, and dispatches state-change events via IGameEventPublisher.
public sealed class GameCoordinator
{
    private static readonly TimeSpan SimulatedRollDelay = TimeSpan.FromSeconds(2);
    // Why BOTH _stateLock and _operationGate?
    // 1) _stateLock (CPU monitor lock) guards fast synchronous in-memory reads/writes of _game.
    // 2) _operationGate (SemaphoreSlim) serializes async write workflows across 'await' boundaries
    //    (because C# forbids 'await' inside a synchronous lock) while keeping GetState() unblocked!
    private readonly object _stateLock = new();
    private readonly SemaphoreSlim _operationGate = new(1, 1);
    private readonly IDiceRoller _diceRoller;
    private readonly IGameEventPublisher _eventPublisher;
    private GameState? _game;

    // Dependencies are injected so unit tests can plug in deterministic dice & a fake event publisher.
    public GameCoordinator(IDiceRoller diceRoller, IGameEventPublisher eventPublisher)
    {
        _diceRoller = diceRoller;
        _eventPublisher = eventPublisher;
    }

    public async Task<CreateGameResult> CreateGameAsync(
        string name,
        int playerCount,
        CancellationToken cancellationToken = default)
    {
        // Wait asynchronously for write gate so concurrent Create/Join/Roll requests don't corrupt state.
        await _operationGate.WaitAsync(cancellationToken);
        try
        {
            lock (_stateLock)
            {
                if (string.IsNullOrWhiteSpace(name))
                    throw new GameRuleException(GameError.InvalidName, "El nombre de la partida es obligatorio.");

                if (playerCount is < 2 or > 4)
                    throw new GameRuleException(GameError.InvalidPlayerCount, "La partida debe tener entre 2 y 4 jugadores.");

                // Enforce only one active game at a time until finished.
                if (_game is not null && _game.Status != GameStatus.Finished)
                    throw new GameRuleException(GameError.GameAlreadyActive, "Ya hay una partida activa.");

                // Assign Player 1 and store initial WaitingForPlayers snapshot.
                var creator = new PlayerState(Guid.NewGuid(), 1);
                _game = new GameState(Guid.NewGuid(), name.Trim(), playerCount, creator);
                var snapshot = GameSnapshots.Create(_game);
                return new CreateGameResult(_game.Id, creator.Id, snapshot);
            }
        }
        finally
        {
            // ALWAYS release inside finally so an exception never deadlocks future players!
            _operationGate.Release();
        }
    }

    public async Task<JoinGameResult> JoinGameAsync(
        string gameName,
        CancellationToken cancellationToken = default)
    {
        await _operationGate.WaitAsync(cancellationToken);
        try
        {
            JoinGameResult result;
            IReadOnlyList<GameEvent> events;

            lock (_stateLock)
            {
                var game = GetGameByName(gameName);
                if (game.Status != GameStatus.WaitingForPlayers)
                    throw new GameRuleException(GameError.GameFull, "La partida ya no admite jugadores.");

                var player = new PlayerState(Guid.NewGuid(), game.Players.Count + 1);
                game.Players.Add(player);
                game.PlayersById[player.Id] = player;
                game.TurnOrder.Enqueue(player);

                // When the last expected player joins, transition to InProgress and notify waiting players & RabbitMQ.
                if (game.Players.Count == game.Capacity)
                {
                    game.Status = GameStatus.InProgress;
                    game.NotifyTurnChanged();
                    game.TurnOrder.TryPeek(out var firstPlayer);
                    events =
                    [
                        new TurnChangedEvent(game.Id, firstPlayer?.Number, null),
                        new ScoresUpdatedEvent(game.Id, GameSnapshots.CreateScores(game), null)
                    ];
                }
                else
                {
                    events = [];
                }

                result = new JoinGameResult(player.Id, GameSnapshots.Create(game));
            }

            // Publish events OUTSIDE lock(_stateLock) (await not allowed in lock) but INSIDE _operationGate
            // so RabbitMQ receives events in the exact chronological order of state transitions.
            var deliveryWarning = await PublishEventsAsync(events, cancellationToken);
            return result with { EventDeliveryWarning = deliveryWarning };
        }
        finally
        {
            _operationGate.Release();
        }
    }

    // Read-only fast path: only locks _stateLock (skips _operationGate) so 'estado' never stalls on RabbitMQ I/O.
    public GameSnapshot GetState(Guid gameId)
    {
        lock (_stateLock)
        {
            var game = GetGameById(gameId);
            return GameSnapshots.Create(game);
        }
    }

    public async Task<RollResult> RollAsync(
        Guid gameId,
        Guid playerId,
        CancellationToken cancellationToken = default)
    {
        var waitedForTurn = false;
        while (true)
        {
            await _operationGate.WaitAsync(cancellationToken);
            Task? turnChanged = null;
            GameState? gameToRoll = null;
            PlayerState? playerToRoll = null;
            try
            {
                lock (_stateLock)
                {
                    var game = GetGameById(gameId);
                    if (game.Status == GameStatus.Finished)
                    {
                        throw new GameRuleException(GameError.GameFinished, "La partida ya ha finalizado.");
                    }

                    if (!game.PlayersById.ContainsKey(playerId))
                    {
                        throw new GameRuleException(GameError.NotPlayersTurn, "El jugador no pertenece a esta partida.");
                    }

                    // Not enough players yet OR another player's turn: grab the async TaskCompletionSource handle
                    // so we can sleep outside the lock without spinning or blocking the server.
                    if (game.Status == GameStatus.WaitingForPlayers)
                    {
                        turnChanged = game.TurnChanged;
                    }
                    else if (game.Status != GameStatus.InProgress)
                    {
                        throw new GameRuleException(GameError.GameNotStarted, "La partida todavía no ha comenzado.");
                    }
                    else if (!game.TurnOrder.TryPeek(out var currentPlayer))
                    {
                        throw new InvalidOperationException("La partida no tiene un jugador activo.");
                    }
                    else if (currentPlayer.Id != playerId)
                    {
                        turnChanged = game.TurnChanged;
                    }
                    else
                    {
                        gameToRoll = game;
                        playerToRoll = currentPlayer;
                    }
                }

                if (turnChanged is null)
                {
                    if (waitedForTurn)
                    {
                        // Simulates a small roll pause for players who queued early so turns don't flash invisibly.
                        await Task.Delay(SimulatedRollDelay, cancellationToken);
                    }

                    var game = gameToRoll ??
                        throw new InvalidOperationException("No se encontró la partida para la tirada.");
                    var currentPlayer = playerToRoll ??
                        throw new InvalidOperationException("No se encontró el jugador activo para la tirada.");
                    RollResult result;
                    IReadOnlyList<GameEvent> events;
                    lock (_stateLock)
                    {
                        cancellationToken.ThrowIfCancellationRequested();
                        var (first, second) = _diceRoller.Roll();
                        if (first is < 1 or > 6 || second is < 1 or > 6)
                        {
                            throw new InvalidOperationException("El lanzador de dados debe devolver valores entre 1 y 6.");
                        }

                        // Win condition: first player to reach 20 points wins; otherwise rotate turn queue.
                        currentPlayer.Score += first + second;
                        if (currentPlayer.Score >= 20)
                        {
                            game.Status = GameStatus.Finished;
                            game.WinnerId = currentPlayer.Id;
                            events =
                            [
                                new TurnChangedEvent(game.Id, null, currentPlayer.Number),
                                new ScoresUpdatedEvent(game.Id, GameSnapshots.CreateScores(game), currentPlayer.Id)
                            ];
                        }
                        else
                        {
                            if (!game.TurnOrder.TryDequeue(out var dequeued) || dequeued.Id != currentPlayer.Id)
                            {
                                throw new InvalidOperationException("El orden de turnos de la partida no es consistente.");
                            }

                            game.TurnOrder.Enqueue(currentPlayer);
                            game.TurnOrder.TryPeek(out var nextPlayer);
                            events =
                            [
                                new TurnChangedEvent(game.Id, nextPlayer?.Number, null),
                                new ScoresUpdatedEvent(game.Id, GameSnapshots.CreateScores(game), null)
                            ];
                        }

                        result = new RollResult(currentPlayer.Id, first, second, GameSnapshots.Create(game));
                        // Wake up any out-of-turn players currently awaiting game.TurnChanged.
                        game.NotifyTurnChanged();
                    }

                    // Publish turn & score events to RabbitMQ (catches failures cleanly into deliveryWarning).
                    var deliveryWarning = await PublishEventsAsync(
                        events,
                        cancellationToken);
                    return result with
                    {
                        EventDeliveryWarning = deliveryWarning
                    };
                }
            }
            finally
            {
                // Release the gate BEFORE waiting on turnChanged! Otherwise we'd deadlock Player 1 from rolling!
                _operationGate.Release();
            }

            // Sleep asynchronously (0% CPU) until NotifyTurnChanged() wakes us or client cancels.
            await turnChanged.WaitAsync(cancellationToken);
            waitedForTurn = true;
        }
    }

    // Graceful degradation ("Degradacion elegante"):
    // If RabbitMQ crashes, catch GameEventDeliveryException and return a warning string instead of failing the RPC!
    private async Task<string?> PublishEventsAsync(
        IReadOnlyList<GameEvent> events,
        CancellationToken cancellationToken)
    {
        var warnings = new List<string>();
        foreach (var gameEvent in events)
        {
            try
            {
                await _eventPublisher.PublishAsync(gameEvent, cancellationToken);
            }
            catch (GameEventDeliveryException exception)
            {
                warnings.Add(exception.Message);
            }
        }

        return warnings.Count == 0
            ? null
            : string.Join(" ", warnings.Distinct(StringComparer.Ordinal));
    }

    private GameState GetGameByName(string name)
    {
        if (_game is null || !string.Equals(_game.Name, name?.Trim(), StringComparison.OrdinalIgnoreCase))
        {
            throw new GameRuleException(GameError.GameNotFound, "No se encontró una partida activa con ese nombre.");
        }

        return _game;
    }

    private GameState GetGameById(Guid gameId)
    {
        if (_game is null || _game.Id != gameId)
        {
            throw new GameRuleException(GameError.GameNotFound, "No se encontró una partida con ese identificador.");
        }

        return _game;
    }
}

using Game.Core;

namespace Game.Tests;

public sealed class DeterministicDiceRoller : IDiceRoller
{
    private readonly Queue<(int First, int Second)> _rolls = new();

    public void Enqueue(int first, int second) => _rolls.Enqueue((first, second));

    public (int First, int Second) Roll() =>
        _rolls.Count > 0 ? _rolls.Dequeue() : (1, 1);
}

public sealed class CapturingEventPublisher : IGameEventPublisher
{
    public List<GameEvent> PublishedEvents { get; } = new();
    public bool ShouldFail { get; set; }

    public ValueTask PublishAsync(GameEvent gameEvent, CancellationToken cancellationToken)
    {
        if (ShouldFail)
        {
            throw new GameEventDeliveryException("Simulated broker failure", new InvalidOperationException());
        }

        PublishedEvents.Add(gameEvent);
        return ValueTask.CompletedTask;
    }
}

public class GameCoordinatorTests
{
    private readonly DeterministicDiceRoller _diceRoller = new();
    private readonly CapturingEventPublisher _eventPublisher = new();
    private readonly GameCoordinator _coordinator;

    public GameCoordinatorTests()
    {
        _coordinator = new GameCoordinator(_diceRoller, _eventPublisher);
    }

    [Theory]
    [InlineData("")]
    [InlineData("   ")]
    [InlineData(null)]
    public async Task CreateGame_Throws_When_NameIsInvalid(string? invalidName)
    {
        var ex = await Assert.ThrowsAsync<GameRuleException>(() =>
            _coordinator.CreateGameAsync(invalidName! , 2));

        Assert.Equal(GameError.InvalidName, ex.Error);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(5)]
    [InlineData(0)]
    public async Task CreateGame_Throws_When_PlayerCountIsOutside2To4(int playerCount)
    {
        var ex = await Assert.ThrowsAsync<GameRuleException>(() =>
            _coordinator.CreateGameAsync("Match1", playerCount));

        Assert.Equal(GameError.InvalidPlayerCount, ex.Error);
    }

    [Fact]
    public async Task CreateGame_CreatesGame_Successfully()
    {
        var result = await _coordinator.CreateGameAsync("Partida 1", 3);

        Assert.NotEqual(Guid.Empty, result.GameId);
        Assert.NotEqual(Guid.Empty, result.PlayerId);
        Assert.Equal("Partida 1", result.State.Name);
        Assert.Equal(3, result.State.Capacity);
        Assert.Equal(GameStatus.WaitingForPlayers, result.State.Status);
        Assert.Single(result.State.Players);
        Assert.Equal(1, result.State.Players[0].Number);
    }

    [Fact]
    public async Task CreateGame_Throws_When_AnotherGameIsAlreadyActive()
    {
        await _coordinator.CreateGameAsync("Partida 1", 2);

        var ex = await Assert.ThrowsAsync<GameRuleException>(() =>
            _coordinator.CreateGameAsync("Partida 2", 2));

        Assert.Equal(GameError.GameAlreadyActive, ex.Error);
    }

    [Fact]
    public async Task JoinGame_Throws_When_GameNotFound()
    {
        var ex = await Assert.ThrowsAsync<GameRuleException>(() =>
            _coordinator.JoinGameAsync("NonExistentGame"));

        Assert.Equal(GameError.GameNotFound, ex.Error);
    }

    [Fact]
    public async Task JoinGame_AssignsCorrectPlayerNumber()
    {
        await _coordinator.CreateGameAsync("Match", 3);

        var joinResult = await _coordinator.JoinGameAsync("Match");

        Assert.Equal(2, joinResult.State.Players.Count);
        Assert.Equal(2, joinResult.State.Players[1].Number);
        Assert.Equal(GameStatus.WaitingForPlayers, joinResult.State.Status);
    }

    [Fact]
    public async Task JoinGame_TransitionsToInProgress_When_CapacityReached_AndPublishesEvents()
    {
        await _coordinator.CreateGameAsync("Match", 2);

        var joinResult = await _coordinator.JoinGameAsync("Match");

        Assert.Equal(GameStatus.InProgress, joinResult.State.Status);
        Assert.Equal(2, _eventPublisher.PublishedEvents.Count);
        Assert.IsType<TurnChangedEvent>(_eventPublisher.PublishedEvents[0]);
        Assert.IsType<ScoresUpdatedEvent>(_eventPublisher.PublishedEvents[1]);
    }

    [Fact]
    public async Task JoinGame_Throws_When_GameIsFull()
    {
        await _coordinator.CreateGameAsync("Match", 2);
        await _coordinator.JoinGameAsync("Match");

        var ex = await Assert.ThrowsAsync<GameRuleException>(() =>
            _coordinator.JoinGameAsync("Match"));

        Assert.Equal(GameError.GameFull, ex.Error);
    }

    [Fact]
    public async Task RollAsync_Throws_When_PlayerNotInGame()
    {
        var createResult = await _coordinator.CreateGameAsync("Match", 2);
        await _coordinator.JoinGameAsync("Match");

        var ex = await Assert.ThrowsAsync<GameRuleException>(() =>
            _coordinator.RollAsync(createResult.GameId, Guid.NewGuid()));

        Assert.Equal(GameError.NotPlayersTurn, ex.Error);
    }

    [Fact]
    public async Task RollAsync_UpdatesScore_AndRotatesTurn()
    {
        var createResult = await _coordinator.CreateGameAsync("Match", 2);
        var joinResult = await _coordinator.JoinGameAsync("Match");

        _diceRoller.Enqueue(3, 4); // Total 7

        var rollResult = await _coordinator.RollAsync(createResult.GameId, createResult.PlayerId);

        Assert.Equal(3, rollResult.FirstDie);
        Assert.Equal(4, rollResult.SecondDie);
        var player1 = rollResult.State.Players.First(p => p.Id == createResult.PlayerId);
        Assert.Equal(7, player1.Score);
        Assert.Equal(joinResult.PlayerId, rollResult.State.CurrentPlayerId); // Turn rotated to player 2
    }

    [Fact]
    public async Task RollAsync_EndsGame_When_ScoreReaches20()
    {
        var createResult = await _coordinator.CreateGameAsync("Match", 2);
        await _coordinator.JoinGameAsync("Match");

        _diceRoller.Enqueue(6, 6); // 12
        _diceRoller.Enqueue(1, 1); // Player 2 roll
        _diceRoller.Enqueue(5, 5); // Player 1 roll: 12 + 10 = 22 -> WIN

        await _coordinator.RollAsync(createResult.GameId, createResult.PlayerId);
        var state = _coordinator.GetState(createResult.GameId);
        await _coordinator.RollAsync(createResult.GameId, state.CurrentPlayerId!.Value);

        var finalRoll = await _coordinator.RollAsync(createResult.GameId, createResult.PlayerId);

        Assert.Equal(GameStatus.Finished, finalRoll.State.Status);
        Assert.Equal(createResult.PlayerId, finalRoll.State.WinnerId);
    }

    [Fact]
    public async Task RollAsync_IncludesWarning_When_PublisherFails()
    {
        var createResult = await _coordinator.CreateGameAsync("Match", 2);
        await _coordinator.JoinGameAsync("Match");

        _eventPublisher.ShouldFail = true;
        _diceRoller.Enqueue(2, 3);

        var rollResult = await _coordinator.RollAsync(createResult.GameId, createResult.PlayerId);

        Assert.NotNull(rollResult.EventDeliveryWarning);
        Assert.Contains("Simulated broker failure", rollResult.EventDeliveryWarning);
    }

    [Fact]
    public async Task RollAsync_AbortsWaiting_When_CancellationRequested()
    {
        var createResult = await _coordinator.CreateGameAsync("Match", 2);
        var joinResult = await _coordinator.JoinGameAsync("Match");

        using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(150));

        // Player 2 attempts to roll while it's Player 1's turn
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            _coordinator.RollAsync(createResult.GameId, joinResult.PlayerId, cts.Token));
    }
}

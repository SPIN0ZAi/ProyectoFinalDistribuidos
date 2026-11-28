using Game.Contracts;
using Game.Core;
using Game.Server;
using Grpc.Core;

namespace Game.Tests;

public class GameGrpcServiceTests
{
    private sealed class FakeEventPublisher : IGameEventPublisher
    {
        public ValueTask PublishAsync(GameEvent gameEvent, CancellationToken cancellationToken = default) =>
            ValueTask.CompletedTask;
    }

    private static (GameGrpcService Service, GameCoordinator Coordinator) CreateService()
    {
        var coordinator = new GameCoordinator(new RandomDiceRoller(), new FakeEventPublisher());
        var service = new GameGrpcService(coordinator);
        return (service, coordinator);
    }

    [Fact]
    public async Task CreateGame_ValidRequest_ReturnsGameReplyWithState()
    {
        var (service, _) = CreateService();
        var request = new CreateGameRequest { Name = "Alice", PlayerCount = 2 };

        var reply = await service.CreateGame(request, new TestServerCallContext());

        Assert.NotNull(reply);
        Assert.NotNull(reply.State);
        Assert.True(Guid.TryParse(reply.PlayerId, out _));
        Assert.True(Guid.TryParse(reply.State.GameId, out _));
        Assert.Equal(2, reply.State.Capacity);
        Assert.Single(reply.State.Players);
        Assert.Equal(1, reply.State.Players[0].Number);
    }

    [Fact]
    public async Task CreateGame_InvalidPlayerCount_ThrowsInvalidArgument()
    {
        var (service, _) = CreateService();
        var request = new CreateGameRequest { Name = "Alice", PlayerCount = 1 };

        var ex = await Assert.ThrowsAsync<RpcException>(() =>
            service.CreateGame(request, new TestServerCallContext()));

        Assert.Equal(StatusCode.InvalidArgument, ex.StatusCode);
    }

    [Fact]
    public async Task JoinGame_ExistingGame_JoinsSuccessfully()
    {
        var (service, coordinator) = CreateService();
        await coordinator.CreateGameAsync("Match1", 2);

        var request = new JoinGameRequest { Name = "Match1" };
        var reply = await service.JoinGame(request, new TestServerCallContext());

        Assert.NotNull(reply);
        Assert.Equal(2, reply.State.Players.Count);
        Assert.Equal(2, reply.State.Players[1].Number);
    }

    [Fact]
    public async Task JoinGame_NoOpenGame_ThrowsNotFound()
    {
        var (service, _) = CreateService();
        var request = new JoinGameRequest { Name = "Solo" };

        var ex = await Assert.ThrowsAsync<RpcException>(() =>
            service.JoinGame(request, new TestServerCallContext()));

        Assert.Equal(StatusCode.NotFound, ex.StatusCode);
    }

    [Fact]
    public async Task GetState_InvalidGuid_ThrowsInvalidArgument()
    {
        var (service, _) = CreateService();
        var request = new GetStateRequest { GameId = "invalid-guid" };

        var ex = await Assert.ThrowsAsync<RpcException>(() =>
            service.GetState(request, new TestServerCallContext()));

        Assert.Equal(StatusCode.InvalidArgument, ex.StatusCode);
    }

    [Fact]
    public async Task GetState_NonExistentGame_ThrowsNotFound()
    {
        var (service, _) = CreateService();
        var request = new GetStateRequest { GameId = Guid.NewGuid().ToString("D") };

        var ex = await Assert.ThrowsAsync<RpcException>(() =>
            service.GetState(request, new TestServerCallContext()));

        Assert.Equal(StatusCode.NotFound, ex.StatusCode);
    }
}

// Minimal stub for ServerCallContext to unit test gRPC services in isolation
internal sealed class TestServerCallContext : ServerCallContext
{
    private readonly Metadata _requestHeaders = new();
    private readonly Metadata _responseTrailers = new();
    private readonly AuthContext _authContext = new("test", new Dictionary<string, List<AuthProperty>>());

    protected override string MethodCore => "Test";
    protected override string HostCore => "localhost";
    protected override string PeerCore => "127.0.0.1";
    protected override DateTime DeadlineCore => DateTime.UtcNow.AddMinutes(1);
    protected override Metadata RequestHeadersCore => _requestHeaders;
    protected override CancellationToken CancellationTokenCore => CancellationToken.None;
    protected override Metadata ResponseTrailersCore => _responseTrailers;
    protected override Status StatusCore { get; set; } = Status.DefaultSuccess;
    protected override WriteOptions? WriteOptionsCore { get; set; }
    protected override AuthContext AuthContextCore => _authContext;

    protected override ContextPropagationToken CreatePropagationTokenCore(ContextPropagationOptions? options) =>
        throw new NotImplementedException();
    protected override Task WriteResponseHeadersAsyncCore(Metadata responseHeaders) =>
        Task.CompletedTask;
}

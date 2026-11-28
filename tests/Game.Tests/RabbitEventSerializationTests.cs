using System.Text;
using Game.Client;
using Game.Core;
using Game.Server;

namespace Game.Tests;

public class RabbitEventSerializationTests
{
    [Fact]
    public void TurnChangedEvent_RoundTrip_WithCurrentPlayer_Accurate()
    {
        var gameId = Guid.NewGuid();
        var original = new TurnChangedEvent(gameId, CurrentPlayerNumber: 2, WinnerPlayerNumber: null);

        var (routingKey, body) = RabbitGameEventSerializer.Serialize(original);
        Assert.Equal(RabbitGameEventPublisher.TurnRoutingKey, routingKey);

        var deserialized = RabbitGameEventDeserializer.Deserialize(routingKey, body);
        var turnEvent = Assert.IsType<TurnChangedEvent>(deserialized);

        Assert.Equal(gameId, turnEvent.GameId);
        Assert.Equal(2, turnEvent.CurrentPlayerNumber);
        Assert.Null(turnEvent.WinnerPlayerNumber);
    }

    [Fact]
    public void TurnChangedEvent_RoundTrip_WithWinner_Accurate()
    {
        var gameId = Guid.NewGuid();
        var original = new TurnChangedEvent(gameId, CurrentPlayerNumber: null, WinnerPlayerNumber: 1);

        var (routingKey, body) = RabbitGameEventSerializer.Serialize(original);
        Assert.Equal(RabbitGameEventPublisher.TurnRoutingKey, routingKey);

        var deserialized = RabbitGameEventDeserializer.Deserialize(routingKey, body);
        var turnEvent = Assert.IsType<TurnChangedEvent>(deserialized);

        Assert.Equal(gameId, turnEvent.GameId);
        Assert.Null(turnEvent.CurrentPlayerNumber);
        Assert.Equal(1, turnEvent.WinnerPlayerNumber);
    }

    [Fact]
    public void ScoresUpdatedEvent_RoundTrip_WithoutWinner_Accurate()
    {
        var gameId = Guid.NewGuid();
        var p1Id = Guid.NewGuid();
        var p2Id = Guid.NewGuid();
        var scores = new[]
        {
            new PlayerScore(p1Id, 1, 45),
            new PlayerScore(p2Id, 2, 50)
        };
        var original = new ScoresUpdatedEvent(gameId, scores, WinnerId: null);

        var (routingKey, body) = RabbitGameEventSerializer.Serialize(original);
        Assert.Equal(RabbitGameEventPublisher.ScoresRoutingKey, routingKey);

        var deserialized = RabbitGameEventDeserializer.Deserialize(routingKey, body);
        var scoresEvent = Assert.IsType<ScoresUpdatedEvent>(deserialized);

        Assert.Equal(gameId, scoresEvent.GameId);
        Assert.Equal(2, scoresEvent.Scores.Count);
        Assert.Equal(45, scoresEvent.Scores.First(s => s.PlayerId == p1Id).Score);
        Assert.Equal(50, scoresEvent.Scores.First(s => s.PlayerId == p2Id).Score);
        Assert.Null(scoresEvent.WinnerId);
    }

    [Fact]
    public void ScoresUpdatedEvent_RoundTrip_WithWinner_Accurate()
    {
        var gameId = Guid.NewGuid();
        var p1Id = Guid.NewGuid();
        var p2Id = Guid.NewGuid();
        var scores = new[]
        {
            new PlayerScore(p1Id, 1, 60),
            new PlayerScore(p2Id, 2, 30)
        };
        var original = new ScoresUpdatedEvent(gameId, scores, WinnerId: p1Id);

        var (routingKey, body) = RabbitGameEventSerializer.Serialize(original);
        Assert.Equal(RabbitGameEventPublisher.ScoresRoutingKey, routingKey);

        var deserialized = RabbitGameEventDeserializer.Deserialize(routingKey, body);
        var scoresEvent = Assert.IsType<ScoresUpdatedEvent>(deserialized);

        Assert.Equal(gameId, scoresEvent.GameId);
        Assert.Equal(p1Id, scoresEvent.WinnerId);
    }

    [Fact]
    public void Deserializer_UnknownRoutingKey_ThrowsInvalidDataException()
    {
        var body = Encoding.UTF8.GetBytes("{}");
        Assert.Throws<InvalidDataException>(() =>
            RabbitGameEventDeserializer.Deserialize("game.unknown.event", body));
    }

    [Fact]
    public void Deserializer_MalformedJson_ThrowsException()
    {
        var body = Encoding.UTF8.GetBytes("{ not valid json");
        Assert.ThrowsAny<Exception>(() =>
            RabbitGameEventDeserializer.Deserialize(RabbitGameEventSubscriber.TurnRoutingKey, body));
    }

    [Fact]
    public void Deserializer_InvalidGuid_ThrowsInvalidDataException()
    {
        var json = "{\"gameId\": \"invalid-not-a-guid\", \"currentPlayerNumber\": 1}";
        var body = Encoding.UTF8.GetBytes(json);

        Assert.Throws<InvalidDataException>(() =>
            RabbitGameEventDeserializer.Deserialize(RabbitGameEventSubscriber.TurnRoutingKey, body));
    }
}

# Distributed Dice Game — Architecture & Technical Interview Cheat Sheet

This document is the official team walkthrough and quick-reference guide for the final oral defense with the professor.

---

## 🏛️ 1. Architecture Overview (Why Both gRPC AND RabbitMQ?)

| Channel / Pattern | Protocol / Tool | Used For | Architectural Rationale (Trade-Off) |
|---|---|---|---|
| **Commands (1-to-1)** | gRPC over HTTP/2 + Protobuf | `CreateGame`, `JoinGame`, `GetState`, `Roll` | Synchronous request/reply, strict type contract, low-latency binary framing, instant validation error handling via `StatusCode`. |
| **Live Events (1-to-N)** | RabbitMQ Topic Exchange (AMQP) | `TurnChangedEvent` (`game.turn`), `ScoresUpdatedEvent` (`game.scores`) | Asynchronous broadcast. All connected players receive instant screen updates without polling the server or overloading it. |

---

## ⚡ 2. "Where Did You Do X?" — Rapid-Fire Code Location Matrix

When the professor points at the screen and asks where a specific requirement is implemented:

| Professor Asks: "Where did you..." | Exact File & Location | 1-Sentence Master Answer |
|---|---|---|
| **Define RPC endpoints & DTOs?** | `contracts/game.proto` | In service `GameService` and protobuf messages; `Grpc.Tools` generates C# contract classes at compile time. |
| **Configure HTTP/2 for gRPC?** | `src/Game.Server/Program.cs` | Kestrel's `ConfigureEndpointDefaults` sets `HttpProtocols.Http2` to support cleartext HTTP/2 (`h2c`). |
| **Register gRPC & Core DI?** | `src/Game.Server/Program.cs` | `AddGrpc()`, `AddSingleton<IDiceRoller, RandomDiceRoller>()`, `AddSingleton<GameCoordinator>()`, and `MapGrpcService<GameGrpcService>()`. |
| **Translate domain errors to gRPC?** | `src/Game.Server/GameGrpcService.cs` (`ToRpcException`) | Maps `GameRuleException.Error` into standard gRPC status codes (`InvalidArgument`, `NotFound`, `AlreadyExists`, `FailedPrecondition`). |
| **Initialize client gRPC channel?** | `src/Game.Client/GrpcGameClient.cs` | `GrpcChannel.ForAddress(serverAddress)` initializes a multiplexed HTTP/2 channel used by `GameService.GameServiceClient`. |
| **Catch and wrap client RPC errors?** | `src/Game.Client/GrpcGameClient.cs` (`CallAsync`) | Catches `RpcException` and wraps it in friendly `GameClientException` so the UI never depends on raw gRPC types. |
| **Inject DiceRoller & EventPublisher?** | `src/Game.Core/GameCoordinator.cs` | Injected via constructor interfaces (`IDiceRoller`, `IGameEventPublisher`) for testability and decoupling. |
| **Prevent race conditions on game state?** | `src/Game.Core/GameCoordinator.cs` (`_operationGate`, `_stateLock`) | `SemaphoreSlim(1,1)` serializes async operations; `lock(_stateLock)` guards in-memory state mutations. |
| **Manage turn order & rotation?** | `src/Game.Core/GameCoordinator.cs` & `GameModels.cs` | `ConcurrentQueue<PlayerState>`: `TryPeek` checks whose turn it is, while `TryDequeue` + `Enqueue` rotates the turn. |
| **Wait out-of-turn rolls cleanly?** | `src/Game.Core/GameCoordinator.cs` (`RollAsync`) | Out-of-turn rolls release `_operationGate` and `await game.TurnChanged` (backed by `TaskCompletionSource`) without burning CPU. |
| **Declare durable Topic Exchange?** | `RabbitGameEventPublisher.cs` & `Subscriber.cs` | `channel.ExchangeDeclareAsync("distributed-dice", ExchangeType.Topic, durable: true, autoDelete: false)`. |
| **Publish live events to RabbitMQ?** | `src/Game.Server/RabbitGameEventPublisher.cs` | `channel.BasicPublishAsync` sends serialized Protobuf UTF-8 JSON payloads with routing keys `game.turn` or `game.scores`. |
| **Create client temporary queue?** | `src/Game.Client/RabbitGameEventSubscriber.cs` | `channel.QueueDeclareAsync(string.Empty, durable: false, exclusive: true, autoDelete: true)` bound to both routing keys. |
| **Bridge RabbitMQ to Spectre.Console?** | `RabbitGameEventSubscriber.cs` & `ConsoleGame.cs` | RabbitMQ pushes events to an internal `Channel<GameEvent>`; `ConsoleGame` multiplexes user input and events with `Task.WhenAny`. |

---

## 🎯 3. Core Technical Defense Q&A

### Q1: Why is `Game.Core` a separate library with ZERO references to gRPC or RabbitMQ?
> **Answer:** This adheres to Clean / Hexagonal Architecture. `Game.Core` owns pure game rules (2–4 players, turn order, 20-point victory) and communicates outwards only through abstractions (`IDiceRoller`, `IGameEventPublisher`). We can test game rules in memory or swap transport protocols without touching game domain logic.

### Q2: Why does `GameCoordinator` use BOTH `SemaphoreSlim` AND `lock(_stateLock)`?
> **Answer:** In C#, `await` is forbidden inside a synchronous `lock (...)` block because locks are tied to OS thread affinity. `_operationGate` (`SemaphoreSlim(1,1)`) serializes asynchronous operations (like `Task.Delay` and event publishing), while `_stateLock` guards fast in-memory mutations.

### Q3: Why does each client create an `exclusive: true, autoDelete: true` queue?
> **Answer:** If all clients shared one queue (like a worker queue), RabbitMQ would round-robin each event to only one player, leaving other players out of sync. An exclusive, temporary queue guarantees every player receives a distinct copy of every turn and score update. When the client closes, RabbitMQ automatically deletes the queue to prevent resource leaks.

### Q4: Why bind 1 queue to both routing keys instead of 2 separate queues?
> **Answer:** A single queue bound to both `game.turn` and `game.scores` guarantees total FIFO message order on the client. If two queues were used, network scheduling could cause a score event to overtake a turn event, causing temporary UI desynchronization.

### Q5: How does the game handle RabbitMQ broker crashes mid-game?
> **Answer:** Graceful degradation. On the server, `PublishAsync` catches broker communication failures and embeds an `EventDeliveryWarning` in the gRPC reply without failing the game state. On the client, when the event channel disconnects, it falls back to polling state via `gameClient.GetStateAsync` before each roll.

### Q6: Why must `GameCoordinator` be registered as a `Singleton` in ASP.NET Core DI?
> **Answer:** In ASP.NET Core gRPC, a new `GameGrpcService` instance is created per incoming RPC request. If `GameCoordinator` were `Scoped` or `Transient`, each player would get a separate instance and would never see other players' games. A `Singleton` guarantees a shared in-memory state across all requests.

---

## 🔧 4. Common Troubleshooting Runbook

| Symptom / Error | Root Cause | Fix |
|---|---|---|
| `gRPC connection refused (5000)` | Server is not running or listening on incorrect address | Verify `GAME_SERVER_URL=http://0.0.0.0:5000` or check port 5000 is open in firewall. |
| `BrokerUnreachableException` (5672) | RabbitMQ container stopped | Run `docker run -d --name rabbitmq-ssdd -p 5672:5672 -p 15672:15672 rabbitmq:4-management`. |
| `RollAsync` hangs indefinitely | Waiting for turn or semaphore lock not released | Ensure every code path in `GameCoordinator` releases `_operationGate` in a `finally` block. |

using Game.Core;
using Game.Server;
using Microsoft.AspNetCore.Server.Kestrel.Core;

// Server Composition Root: configures DI singletons, RabbitMQ publisher, Kestrel HTTP/2, and maps gRPC.
var builder = WebApplication.CreateBuilder(args);

// 1. Load RabbitMQ settings (environment variables like RABBITMQ_HOST override appsettings.json)
var rabbitOptions = RabbitMqConnectionOptions.FromConfiguration(builder.Configuration);

// 2. Create a single shared RabbitGameEventPublisher (disposed cleanly on shutdown via 'await using')
await using var rabbitPublisher = new RabbitGameEventPublisher(rabbitOptions);

// 3. Try connecting to RabbitMQ at startup.
// Why try/catch here? Graceful degradation! If RabbitMQ is offline, the server STILL boots and serves gRPC.
var rabbitConnected = false;
try
{
    await rabbitPublisher.InitializeAsync();
    rabbitConnected = true;
}
catch (GameEventDeliveryException ex)
{
    Console.WriteLine($"[AVISO] RabbitMQ: {ex.Message}");
}

// 4. Register RabbitPublisher as Singleton so all requests reuse ONE persistent TCP/AMQP connection.
builder.Services.AddSingleton(rabbitPublisher);
builder.Services.AddSingleton<IGameEventPublisher>(rabbitPublisher);

// Allow overriding bind address via env var (e.g., http://0.0.0.0:5000 for LAN/Docker external connections).
var serverAddress = Environment.GetEnvironmentVariable("GAME_SERVER_URL") ?? "http://localhost:5000";

builder.WebHost.UseUrls(serverAddress);

// Force Kestrel to speak HTTP/2 cleartext (h2c): gRPC requires HTTP/2 framing, and in lab/Docker we use plain http:// without TLS.
builder.WebHost.ConfigureKestrel(options =>
    options.ConfigureEndpointDefaults(endpoint => endpoint.Protocols = HttpProtocols.Http2));

// Safe startup diagnostics banner (prints Host/Port/Exchange/Status, NEVER logs Password).
Console.WriteLine("==================================================");
Console.WriteLine("        DISTRIBUTED DICE GAME - SERVER           ");
Console.WriteLine("==================================================");
Console.WriteLine($" [DIAG] gRPC Endpoint  : {serverAddress}");
Console.WriteLine($" [DIAG] RabbitMQ Host  : {rabbitOptions.Host}:{rabbitOptions.Port}");
Console.WriteLine($" [DIAG] RabbitMQ User  : {rabbitOptions.UserName}");
Console.WriteLine($" [DIAG] Exchange       : {RabbitGameEventPublisher.ExchangeName}");
Console.WriteLine($" [DIAG] Broker Status  : {(rabbitConnected ? "CONECTADO (Listo para eventos multicast)" : "DESCONECTADO (Modo degradado gRPC-only)")}");
Console.WriteLine("==================================================");

// Register gRPC + Core services as SINGLETONS!
// Why MUST GameCoordinator be Singleton? ASP.NET creates a new GameGrpcService per RPC request;
// making GameCoordinator Singleton guarantees all players share the exact same in-memory game state.
builder.Services.AddGrpc();
builder.Services.AddSingleton<IDiceRoller, RandomDiceRoller>();
builder.Services.AddSingleton<GameCoordinator>();

await using var app = builder.Build();
// Map incoming HTTP/2 requests to GameGrpcService.
app.MapGrpcService<GameGrpcService>();

app.MapGet("/", () => "Servidor de juego gRPC.");
await app.RunAsync();

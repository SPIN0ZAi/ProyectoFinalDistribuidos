using Game.Core;
using Game.Server;
using Microsoft.AspNetCore.Server.Kestrel.Core;

var builder = WebApplication.CreateBuilder(args);

// Step 6: Load RabbitMQ options, initialize publisher, register as Singleton
var rabbitOptions = RabbitMqConnectionOptions.FromConfiguration(builder.Configuration);
await using var rabbitPublisher = new RabbitGameEventPublisher(rabbitOptions);
try { await rabbitPublisher.InitializeAsync(); }
catch (GameEventDeliveryException ex) { Console.WriteLine($"Advertencia RabbitMQ: {ex.Message}"); }

builder.Services.AddSingleton(rabbitPublisher);
builder.Services.AddSingleton<IGameEventPublisher>(rabbitPublisher);

var serverAddress = Environment.GetEnvironmentVariable("GAME_SERVER_URL") ?? "http://localhost:5000";
builder.WebHost.UseUrls(serverAddress);
builder.WebHost.ConfigureKestrel(options =>
    options.ConfigureEndpointDefaults(endpoint => endpoint.Protocols = HttpProtocols.Http2));

// Step 4: Register gRPC, dice roller, and single shared GameCoordinator
builder.Services.AddGrpc();
builder.Services.AddSingleton<IDiceRoller, RandomDiceRoller>();
builder.Services.AddSingleton<GameCoordinator>();

await using var app = builder.Build();
app.MapGrpcService<GameGrpcService>();
app.MapGet("/", () => "Servidor de juego gRPC.");
await app.RunAsync();

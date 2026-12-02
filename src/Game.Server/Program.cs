using Game.Core;
using Game.Server;
using Microsoft.AspNetCore.Server.Kestrel.Core;

var builder = WebApplication.CreateBuilder(args);

var rabbitOptions = RabbitMqConnectionOptions.FromConfiguration(builder.Configuration);

await using var rabbitPublisher = new RabbitGameEventPublisher(rabbitOptions);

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

builder.Services.AddSingleton(rabbitPublisher);
builder.Services.AddSingleton<IGameEventPublisher>(rabbitPublisher);

var serverAddress = Environment.GetEnvironmentVariable("GAME_SERVER_URL") ?? "http://localhost:5000";

builder.WebHost.UseUrls(serverAddress);

builder.WebHost.ConfigureKestrel(options =>
    options.ConfigureEndpointDefaults(endpoint => endpoint.Protocols = HttpProtocols.Http2));

Console.WriteLine("==================================================");
Console.WriteLine("        DISTRIBUTED DICE GAME - SERVER           ");
Console.WriteLine("==================================================");
Console.WriteLine($" [DIAG] gRPC Endpoint  : {serverAddress}");
Console.WriteLine($" [DIAG] RabbitMQ Host  : {rabbitOptions.Host}:{rabbitOptions.Port}");
Console.WriteLine($" [DIAG] RabbitMQ User  : {rabbitOptions.UserName}");
Console.WriteLine($" [DIAG] Exchange       : {RabbitGameEventPublisher.ExchangeName}");
Console.WriteLine($" [DIAG] Broker Status  : {(rabbitConnected ? "CONECTADO (Listo para eventos multicast)" : "DESCONECTADO (Modo degradado gRPC-only)")}");
Console.WriteLine("==================================================");

builder.Services.AddGrpc();
builder.Services.AddSingleton<IDiceRoller, RandomDiceRoller>();
builder.Services.AddSingleton<GameCoordinator>();

await using var app = builder.Build();

app.MapGrpcService<GameGrpcService>();

app.MapGet("/", () => "Servidor de juego gRPC.");
await app.RunAsync();

using Game.Core;
using Game.Server;
using Microsoft.AspNetCore.Server.Kestrel.Core;

var builder = WebApplication.CreateBuilder(args);

// 1. Cargar configuración de rabbitMQ
var rabbitOptions = RabbitMqConnectionOptions.FromConfiguration(builder.Configuration);

// 2. Crear instancia de RabbitGameEventPublisher con la configuración cargada.
await using var rabbitPublisher = new RabbitGameEventPublisher(rabbitOptions);

// 3. Llamar a InitializeAsync() para inicializar la conexión y el canal de RabbitMQ.
try
{
    await rabbitPublisher.InitializeAsync();
}
catch (GameEventDeliveryException ex)
{
    Console.WriteLine($"Advertencia RabbitMQ: {ex.Message}");
}

// 4. Registrar RabbitGameEventPublisher como singleton en el contenedor de servicios, con el evento de publicación creado.
builder.Services.AddSingleton(rabbitPublisher);
builder.Services.AddSingleton<IGameEventPublisher>(rabbitPublisher);

var serverAddress = Environment.GetEnvironmentVariable("GAME_SERVER_URL") ?? "http://localhost:5000";

builder.WebHost.UseUrls(serverAddress);

builder.WebHost.ConfigureKestrel(options =>
    options.ConfigureEndpointDefaults(endpoint => endpoint.Protocols = HttpProtocols.Http2));

// añadir servicios gRPC y registrar GameCoordinator y RandomDiceRoller como singleton
builder.Services.AddGrpc();
builder.Services.AddSingleton<IDiceRoller, RandomDiceRoller>();
builder.Services.AddSingleton<GameCoordinator>();

//--------


await using var app = builder.Build();
// mapear el servicio gRPC
app.MapGrpcService<GameGrpcService>();
//--------

app.MapGet("/", () => "Servidor de juego gRPC.");
await app.RunAsync();

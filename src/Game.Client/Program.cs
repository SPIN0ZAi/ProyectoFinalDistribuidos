using Game.Client;
using Microsoft.Extensions.Configuration;
using Spectre.Console;

var serverAddress = Environment.GetEnvironmentVariable("GAME_SERVER_ADDRESS") ?? "http://localhost:5000";

var configuration = new ConfigurationBuilder()
    .SetBasePath(AppContext.BaseDirectory)
    .AddJsonFile("appsettings.json", optional: false, reloadOnChange: false)
    .AddEnvironmentVariables()
    .Build();

// Step 6: Load RabbitMQ options & create subscriber
var rabbitOptions = RabbitMqConnectionOptions.FromConfiguration(configuration);
await using var rabbitSubscriber = new RabbitGameEventSubscriber(rabbitOptions);

await using var grpcClient = new GrpcGameClient(serverAddress);

var ansiConsole = AnsiConsole.Console;
var consoleGame = new ConsoleGame(grpcClient, rabbitSubscriber, ansiConsole);
if (Console.IsInputRedirected || Console.IsOutputRedirected || !ansiConsole.Profile.Capabilities.Interactive)
    await consoleGame.RunAsync(Console.In, Console.Out);
else
    await consoleGame.RunInteractiveAsync();

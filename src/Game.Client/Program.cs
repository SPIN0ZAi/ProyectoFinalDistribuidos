using Game.Client;
using Microsoft.Extensions.Configuration;
using Spectre.Console;

// Client Entry Point (Composition Root): loads server/broker addresses, creates adapters, and starts ConsoleGame.
// Env var GAME_SERVER_ADDRESS overrides default localhost so clients can point to any friend's laptop on the LAN!
var serverAddress = Environment.GetEnvironmentVariable("GAME_SERVER_ADDRESS") ?? "http://localhost:5000";

// 12-Factor config order: appsettings.json is loaded first, then Environment Variables override it cleanly.
var configuration = new ConfigurationBuilder()
    .SetBasePath(AppContext.BaseDirectory)
    .AddJsonFile("appsettings.json", optional: false, reloadOnChange: false)
    .AddEnvironmentVariables()
    .Build();

// 1 & 2. Load RabbitMQ config and instantiate the async event subscriber.
// 'await using' ensures its temporary exclusive queue & AMQP connection are cleanly closed on exit.
var rabbitOptions = RabbitMqConnectionOptions.FromConfiguration(configuration);
await using var rabbitSubscriber = new RabbitGameEventSubscriber(rabbitOptions);

// 3. Open the persistent multiplexed HTTP/2 gRPC client channel to the server.
await using var grpcClient = new GrpcGameClient(serverAddress);

var ansiConsole = AnsiConsole.Console;

// 4. Wire both network adapters (gRPC for commands, RabbitMQ for live push events) into the UI orchestrator.
var consoleGame = new ConsoleGame(grpcClient, rabbitSubscriber, ansiConsole);

// If input/output is piped (unit tests / scripts) or there's no interactive TTY (e.g. Docker without -it),
// fall back to simple text line mode; otherwise launch the full color Spectre.Console live UI!
if (Console.IsInputRedirected ||
    Console.IsOutputRedirected ||
    !ansiConsole.Profile.Capabilities.Interactive)
{
    await consoleGame.RunAsync(Console.In, Console.Out);
}
else
{
    await consoleGame.RunInteractiveAsync();
}

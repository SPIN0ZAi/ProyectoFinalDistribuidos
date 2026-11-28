FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src
COPY contracts/ contracts/
COPY src/Game.Core/ src/Game.Core/
COPY src/Game.Server/ src/Game.Server/
RUN dotnet publish src/Game.Server/Game.Server.csproj -c Release -o /app/publish /p:UseAppHost=false

FROM mcr.microsoft.com/dotnet/aspnet:10.0 AS final
WORKDIR /app
EXPOSE 5000
ENV GAME_SERVER_URL=http://0.0.0.0:5000
COPY --from=build /app/publish .
ENTRYPOINT ["dotnet", "Game.Server.dll"]

# Multi-Laptop LAN Distributed Testing Runbook (DICE-018)

This guide outlines how to execute a multi-computer live demonstration for the professor across a local Wi-Fi / hotspot network.

---

## 📡 1. Network Setup & Prerequisites

> [!IMPORTANT]
> **Do NOT use university Eduroam Wi-Fi.** Eduroam has client isolation enabled, which drops direct TCP packets between student laptops.
> **Use a phone mobile hotspot** or dedicated local Wi-Fi router where all 3 laptops connect to the same subnet.

1. Connect all laptops to the same phone Wi-Fi hotspot.
2. Find each laptop's local IPv4 address (`ipconfig` on Windows or `ip a` on Linux/macOS):
   - **Laptop 1 (RabbitMQ Broker):** e.g., `192.168.1.10`
   - **Laptop 2 (Game Server):** e.g., `192.168.1.20`
   - **Laptop 3 & 4 (Player Clients):** e.g., `192.168.1.30`, `192.168.1.40`

---

## 🛡️ 2. Windows Firewall Port Configuration

On **Laptop 1 (Broker)**:
- Open inbound TCP port **5672** (RabbitMQ AMQP) and **15672** (Management UI):
```powershell
New-NetFirewallRule -DisplayName "RabbitMQ SSDD" -Direction Inbound -LocalPort 5672,15672 -Protocol TCP -Action Allow
```

On **Laptop 2 (Game Server)**:
- Open inbound TCP port **5000** (Kestrel HTTP/2 gRPC):
```powershell
New-NetFirewallRule -DisplayName "gRPC Game Server SSDD" -Direction Inbound -LocalPort 5000 -Protocol TCP -Action Allow
```

---

## 🚀 3. Step-by-Step Execution Sequence

### Step 1: Start RabbitMQ Broker (Laptop 1)
```bash
docker run -d --name rabbitmq-ssdd -p 5672:5672 -p 15672:15672 rabbitmq:4-management
```
Verify via browser: `http://localhost:15672` (login: `guest` / `guest`).

---

### Step 2: Start Game Server (Laptop 2)
Configure environment variables pointing to Broker PC and listening on all interfaces (`0.0.0.0`):
```bash
# PowerShell
$env:GAME_SERVER_URL="http://0.0.0.0:5000"
$env:RABBITMQ_HOST="192.168.1.10"
dotnet run --project src/Game.Server
```
You should see:
```text
info: Microsoft.Hosting.Lifetime[14]
      Now listening on: http://0.0.0.0:5000
```

---

### Step 3: Start Player 1 Client (Laptop 3)
Point client to the Game Server and Broker IPs:
```bash
# PowerShell
$env:GAME_SERVER_ADDRESS="http://192.168.1.20:5000"
$env:RABBITMQ_HOST="192.168.1.10"
dotnet run --project src/Game.Client
```
In the console UI:
```text
crear partida1 2
```

---

### Step 4: Start Player 2 Client (Laptop 4)
```bash
# PowerShell
$env:GAME_SERVER_ADDRESS="http://192.168.1.20:5000"
$env:RABBITMQ_HOST="192.168.1.10"
dotnet run --project src/Game.Client
```
In the console UI:
```text
unir partida1
```

Both screens will immediately transition to the game screen without polling! Players take turns typing `lanzar`.

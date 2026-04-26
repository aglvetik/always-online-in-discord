# Discord Gateway Client

Persistent Python 3.11 Discord Gateway client for infrastructure and connection-lifecycle testing.

## Features

- Validates the token over Discord's HTTP API before opening the Gateway connection
- Maintains a single long-lived WebSocket connection to the Discord Gateway
- Handles `HELLO`, `HEARTBEAT ACK`, `RECONNECT`, `INVALID SESSION`, and `DISPATCH`
- Sends heartbeats on a dedicated `asyncio` task
- Reconnects with exponential backoff after unexpected disconnects
- Shuts down cleanly on `SIGINT` and `SIGTERM`
- Logs to both stdout and `gateway_client.log`

## Requirements

- Python 3.11
- A Discord token you are authorized to use

## Getting a token

The supported and safe path is to use a Discord bot token from the Discord Developer Portal.

1. Sign in at <https://discord.com/developers/applications>
2. Create a new application
3. Open the **Bot** section
4. Create a bot for the application
5. Copy the bot token
6. Put it in your `.env` file as the exact Authorization header value:

```dotenv
DISCORD_TOKEN=Bot your-bot-token-here
```

If you are using another authorized token type, keep the exact header value in `DISCORD_TOKEN` and implement the matching Identify payload in `build_identify_payload()`.

## Setup

1. Create and activate a Python 3.11 virtual environment
2. Install dependencies
3. Copy `.env.example` to `.env`
4. Edit `.env`
5. Implement `build_identify_payload()` in `main.py`

```bash
python3.11 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt
cp .env.example .env
```

On Windows PowerShell:

```powershell
py -3.11 -m venv .venv
.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements.txt
Copy-Item .env.example .env
```

## Identify payload placeholder

`main.py` intentionally leaves the Identify payload unimplemented:

```python
def build_identify_payload(token: str) -> dict:
    raise NotImplementedError(...)
```

Fill this in with the correct structure for your token type. For bot tokens, use the official Gateway Identify structure documented by Discord:

- Gateway lifecycle: <https://docs.discord.com/developers/events/gateway>
- Opcodes and status codes: <https://docs.discord.com/developers/topics/opcodes-and-status-codes>
- Gateway events and Ready payload details: <https://docs.discord.com/developers/events/gateway-events>

## Running the client

```bash
python main.py
```

On startup the script will:

1. Validate the token against `https://discord.com/api/v10/users/@me`
2. Connect to `wss://gateway.discord.gg/?v=10&encoding=json`
3. Start the heartbeat loop after the `HELLO` payload arrives
4. Send the Identify payload returned by `build_identify_payload()`
5. Stay connected until it is explicitly stopped or the Gateway requests a reconnect

## Logging

- Console output goes to stdout
- File output goes to `gateway_client.log`
- Heartbeat send and ack logs are enabled by setting `HEARTBEAT_TRACE=true`

## systemd deployment

Example layout:

- `/opt/discord-gateway/main.py`
- `/opt/discord-gateway/requirements.txt`
- `/opt/discord-gateway/.env`
- `/opt/discord-gateway/.venv/`

Sample unit file:

```ini
[Unit]
Description=Discord Gateway Client
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=discord
Group=discord
WorkingDirectory=/opt/discord-gateway
EnvironmentFile=/opt/discord-gateway/.env
ExecStart=/opt/discord-gateway/.venv/bin/python /opt/discord-gateway/main.py
Restart=always
RestartSec=5
KillSignal=SIGTERM
TimeoutStopSec=20

[Install]
WantedBy=multi-user.target
```

Install and enable it:

```bash
sudo cp discord-gateway.service /etc/systemd/system/discord-gateway.service
sudo systemctl daemon-reload
sudo systemctl enable --now discord-gateway.service
sudo systemctl status discord-gateway.service
```

## Notes

- Never commit your real `.env` file
- The token is never written to logs by this script
- This project is designed to run indefinitely once `build_identify_payload()` is implemented correctly

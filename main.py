from __future__ import annotations

import asyncio
import json
import logging
import os
import signal
import sys
from contextlib import suppress
from dataclasses import dataclass
from typing import Any, Final

import aiohttp
from aiohttp import ClientError, ClientTimeout
from dotenv import load_dotenv
from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import ConnectionClosed

API_ME_URL: Final[str] = "https://discord.com/api/v10/users/@me"
GATEWAY_URL: Final[str] = "wss://gateway.discord.gg/?v=10&encoding=json"
LOG_FILE: Final[str] = "gateway_client.log"
NORMAL_CLOSE_CODE: Final[int] = 1000
MISSED_HEARTBEAT_CLOSE_CODE: Final[int] = 4000


class FatalConfigurationError(Exception):
    """Raised when startup configuration is invalid and the process must exit."""


class ControlledReconnect(Exception):
    """Raised to restart the gateway connection without using backoff."""

    def __init__(self, reason: str, delay_seconds: float = 0.0) -> None:
        super().__init__(reason)
        self.reason = reason
        self.delay_seconds = delay_seconds


def build_identify_payload(token: str) -> dict:
    """
    Build and return the Identify payload.
    Fill this with the appropriate structure for your token type.
    """
    # PLACEHOLDER: Replace the return value with your actual Identify payload
    raise NotImplementedError(
        "Implement build_identify_payload() with your Identify structure"
    )


@dataclass(frozen=True)
class Config:
    discord_token: str
    heartbeat_trace: bool
    reconnect_delay_initial: float
    reconnect_delay_max: float

    @classmethod
    def from_env(cls) -> "Config":
        load_dotenv()

        discord_token = os.getenv("DISCORD_TOKEN", "").strip()
        if not discord_token:
            raise FatalConfigurationError(
                "DISCORD_TOKEN is required. Set it in your .env file."
            )

        reconnect_delay_initial = _parse_positive_float(
            os.getenv("RECONNECT_DELAY_INITIAL", "1"),
            name="RECONNECT_DELAY_INITIAL",
        )
        reconnect_delay_max = _parse_positive_float(
            os.getenv("RECONNECT_DELAY_MAX", "60"),
            name="RECONNECT_DELAY_MAX",
        )
        if reconnect_delay_max < reconnect_delay_initial:
            raise FatalConfigurationError(
                "RECONNECT_DELAY_MAX must be greater than or equal to "
                "RECONNECT_DELAY_INITIAL."
            )

        return cls(
            discord_token=discord_token,
            heartbeat_trace=_parse_bool(os.getenv("HEARTBEAT_TRACE", "false")),
            reconnect_delay_initial=reconnect_delay_initial,
            reconnect_delay_max=reconnect_delay_max,
        )


def _parse_bool(value: str) -> bool:
    return value.strip().lower() in {"1", "true", "yes", "on"}


def _parse_positive_float(value: str, *, name: str) -> float:
    try:
        parsed = float(value)
    except ValueError as exc:
        raise FatalConfigurationError(f"{name} must be a valid number.") from exc

    if parsed <= 0:
        raise FatalConfigurationError(f"{name} must be greater than 0.")

    return parsed


def configure_logging() -> logging.Logger:
    logger = logging.getLogger("discord_gateway_client")
    if logger.handlers:
        return logger

    logger.setLevel(logging.INFO)
    logger.propagate = False

    formatter = logging.Formatter(
        fmt="[%(asctime)s] %(levelname)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    stream_handler = logging.StreamHandler(sys.stdout)
    stream_handler.setFormatter(formatter)

    file_handler = logging.FileHandler(LOG_FILE, encoding="utf-8")
    file_handler.setFormatter(formatter)

    logger.addHandler(stream_handler)
    logger.addHandler(file_handler)

    return logger


class DiscordGatewayClient:
    def __init__(self, config: Config, logger: logging.Logger) -> None:
        self.config = config
        self.logger = logger
        self.shutdown_event = asyncio.Event()

        self.websocket: ClientConnection | None = None
        self.heartbeat_task: asyncio.Task[None] | None = None

        self.last_sequence: int | None = None
        self.session_id: str | None = None
        self.heartbeat_interval_seconds: float | None = None
        self.awaiting_heartbeat_ack = False
        self.ready_received = False
        self.reconnect_attempt = 0

    async def run(self) -> int:
        await self.validate_token()
        await self.gateway_loop()
        await self.shutdown()
        return 0

    async def validate_token(self) -> None:
        headers = {"Authorization": self.config.discord_token}
        timeout = ClientTimeout(total=15)

        try:
            async with aiohttp.ClientSession(timeout=timeout) as session:
                async with session.get(API_ME_URL, headers=headers) as response:
                    if response.status != 200:
                        body = _compact_log_text(await response.text())
                        raise FatalConfigurationError(
                            "Token validation failed with status "
                            f"{response.status}: {body}"
                        )
        except (ClientError, asyncio.TimeoutError) as exc:
            raise FatalConfigurationError(
                f"Token validation request failed: {exc}"
            ) from exc

        self.logger.info("Token validated")

    async def gateway_loop(self) -> None:
        while not self.shutdown_event.is_set():
            try:
                await self.connect_and_listen()
            except ControlledReconnect as exc:
                self.logger.info(exc.reason)
                if self.shutdown_event.is_set():
                    break
                if exc.delay_seconds > 0:
                    self.logger.info(
                        "Waiting %.1f seconds before reconnecting.",
                        exc.delay_seconds,
                    )
                    should_stop = await self.sleep_with_shutdown(exc.delay_seconds)
                    if should_stop:
                        break
                continue
            except NotImplementedError:
                raise
            except FatalConfigurationError:
                raise
            except Exception as exc:
                self.logger.error("Gateway connection lost: %s", exc)
            finally:
                await self.cleanup_connection()

            if self.shutdown_event.is_set():
                break

            delay = min(
                self.config.reconnect_delay_initial * (2**self.reconnect_attempt),
                self.config.reconnect_delay_max,
            )
            self.logger.info(
                "Reconnecting in %.1f seconds (attempt %d).",
                delay,
                self.reconnect_attempt + 1,
            )
            should_stop = await self.sleep_with_shutdown(delay)
            if should_stop:
                break
            self.reconnect_attempt += 1

    async def connect_and_listen(self) -> None:
        self.reset_connection_state()
        self.logger.info("Connecting to Discord Gateway")

        # Discord uses Gateway heartbeats for liveness, so client-side pings stay off.
        async with connect(
            GATEWAY_URL,
            open_timeout=20,
            close_timeout=10,
            ping_interval=None,
            ping_timeout=None,
            max_size=8 * 1024 * 1024,
        ) as websocket:
            self.websocket = websocket
            self.logger.info("Gateway connection established")

            while not self.shutdown_event.is_set():
                try:
                    raw_message = await websocket.recv()
                except ConnectionClosed as exc:
                    if self.shutdown_event.is_set():
                        return

                    code = None
                    if exc.rcvd is not None:
                        code = exc.rcvd.code
                    elif exc.sent is not None:
                        code = exc.sent.code
                    reason = exc.rcvd.reason if exc.rcvd is not None else exc.reason
                    raise RuntimeError(
                        f"WebSocket disconnected (code={code}, reason={reason or 'n/a'})"
                    ) from exc

                payload = self.parse_message(raw_message)
                await self.handle_payload(payload)

    async def handle_payload(self, payload: dict[str, Any]) -> None:
        sequence = payload.get("s")
        if sequence is not None:
            self.last_sequence = sequence

        opcode = payload.get("op")
        if opcode is None:
            raise RuntimeError("Received gateway payload without an opcode.")

        if opcode == 0:
            await self.handle_dispatch(payload)
            return

        if opcode == 1:
            self.logger.info("Gateway requested an immediate heartbeat")
            await self.send_heartbeat()
            return

        if opcode == 7:
            self.logger.info("Gateway requested a graceful reconnect")
            await self.close_websocket(
                code=NORMAL_CLOSE_CODE,
                reason="Gateway requested reconnect",
            )
            raise ControlledReconnect("Reconnect requested by gateway.")

        if opcode == 9:
            self.logger.error("Invalid session received from gateway")
            self.last_sequence = None
            self.session_id = None
            await self.close_websocket(
                code=NORMAL_CLOSE_CODE,
                reason="Invalid session",
            )
            raise ControlledReconnect(
                "Session invalidated by gateway. A full re-identify is required.",
                delay_seconds=5.0,
            )

        if opcode == 10:
            await self.handle_hello(payload)
            return

        if opcode == 11:
            self.awaiting_heartbeat_ack = False
            if self.config.heartbeat_trace:
                self.logger.info("Heartbeat ACK received; connection is alive")
            return

        self.logger.info("Unhandled gateway opcode received: %s", opcode)

    async def handle_hello(self, payload: dict[str, Any]) -> None:
        data = payload.get("d")
        if not isinstance(data, dict):
            raise RuntimeError("Hello payload is missing its data object.")

        heartbeat_interval_ms = data.get("heartbeat_interval")
        if not isinstance(heartbeat_interval_ms, (int, float)):
            raise RuntimeError("Hello payload is missing heartbeat_interval.")

        self.heartbeat_interval_seconds = heartbeat_interval_ms / 1000
        self.logger.info(
            "Hello received; heartbeat interval is %.3f seconds",
            self.heartbeat_interval_seconds,
        )

        await self.start_heartbeat_task()

        identify_payload = build_identify_payload(self.config.discord_token)
        await self.send_json(identify_payload)
        self.logger.info("Identify payload sent")

    async def handle_dispatch(self, payload: dict[str, Any]) -> None:
        event_type = payload.get("t")
        data = payload.get("d")

        if event_type == "READY":
            if isinstance(data, dict):
                session_id = data.get("session_id")
                if isinstance(session_id, str):
                    self.session_id = session_id

            self.ready_received = True
            self.reconnect_attempt = 0
            self.logger.info("READY received; session is established")

    async def start_heartbeat_task(self) -> None:
        await self.cancel_heartbeat_task()

        if self.heartbeat_interval_seconds is None:
            raise RuntimeError("Cannot start heartbeat task without an interval.")

        self.heartbeat_task = asyncio.create_task(
            self.heartbeat_loop(),
            name="discord-heartbeat",
        )

    async def heartbeat_loop(self) -> None:
        interval = self.heartbeat_interval_seconds
        if interval is None:
            raise RuntimeError("Heartbeat interval is not set.")

        try:
            while not self.shutdown_event.is_set():
                should_stop = await self.sleep_with_shutdown(interval)
                if should_stop:
                    return

                if self.awaiting_heartbeat_ack:
                    self.logger.error(
                        "Heartbeat ACK was not received before the next interval"
                    )
                    await self.close_websocket(
                        code=MISSED_HEARTBEAT_CLOSE_CODE,
                        reason="Missed heartbeat ACK",
                    )
                    return

                await self.send_heartbeat()
        except asyncio.CancelledError:
            raise
        except Exception:
            self.logger.exception("Heartbeat task crashed")
            await self.close_websocket(
                code=MISSED_HEARTBEAT_CLOSE_CODE,
                reason="Heartbeat task failure",
            )

    async def send_heartbeat(self) -> None:
        payload = {"op": 1, "d": self.last_sequence}
        await self.send_json(payload)
        self.awaiting_heartbeat_ack = True

        if self.config.heartbeat_trace:
            self.logger.info(
                "Heartbeat sent with sequence %s",
                self.last_sequence if self.last_sequence is not None else "null",
            )

    async def send_json(self, payload: dict[str, Any]) -> None:
        if self.websocket is None:
            raise RuntimeError("Cannot send payload because the WebSocket is not open.")

        await self.websocket.send(json.dumps(payload, ensure_ascii=True))

    def parse_message(self, raw_message: Any) -> dict[str, Any]:
        if isinstance(raw_message, bytes):
            message_text = raw_message.decode("utf-8")
        elif isinstance(raw_message, str):
            message_text = raw_message
        else:
            raise RuntimeError(
                f"Unsupported gateway message type: {type(raw_message).__name__}"
            )

        try:
            payload = json.loads(message_text)
        except json.JSONDecodeError as exc:
            raise RuntimeError("Failed to parse gateway message as JSON.") from exc

        if not isinstance(payload, dict):
            raise RuntimeError("Gateway message was not a JSON object.")

        return payload

    def request_shutdown(self) -> None:
        if self.shutdown_event.is_set():
            return

        self.logger.info("Shutdown signal received")
        self.shutdown_event.set()

        if self.heartbeat_task is not None:
            self.heartbeat_task.cancel()

        if self.websocket is not None:
            asyncio.create_task(
                self.close_websocket(
                    code=NORMAL_CLOSE_CODE,
                    reason="Process shutdown",
                )
            )

    async def shutdown(self) -> None:
        self.shutdown_event.set()
        await self.close_websocket(code=NORMAL_CLOSE_CODE, reason="Process shutdown")
        await self.cancel_heartbeat_task()

    async def cleanup_connection(self) -> None:
        await self.cancel_heartbeat_task()
        self.websocket = None
        self.heartbeat_interval_seconds = None
        self.awaiting_heartbeat_ack = False

    async def cancel_heartbeat_task(self) -> None:
        task = self.heartbeat_task
        self.heartbeat_task = None

        if task is None:
            return

        task.cancel()
        with suppress(asyncio.CancelledError):
            await task

    async def close_websocket(self, *, code: int, reason: str) -> None:
        websocket = self.websocket
        if websocket is None:
            return

        try:
            await websocket.close(code=code, reason=reason)
        except Exception as exc:
            self.logger.error("Failed to close WebSocket cleanly: %s", exc)

    async def sleep_with_shutdown(self, seconds: float) -> bool:
        try:
            await asyncio.wait_for(self.shutdown_event.wait(), timeout=seconds)
        except asyncio.TimeoutError:
            return False
        return True

    def reset_connection_state(self) -> None:
        self.last_sequence = None
        self.heartbeat_interval_seconds = None
        self.awaiting_heartbeat_ack = False
        self.ready_received = False


def _compact_log_text(value: str, *, limit: int = 500) -> str:
    compacted = " ".join(value.split())
    if len(compacted) <= limit:
        return compacted
    return f"{compacted[: limit - 3]}..."


def install_signal_handlers(
    client: DiscordGatewayClient,
    logger: logging.Logger,
) -> None:
    loop = asyncio.get_running_loop()

    def handle_signal(_: int, __: Any = None) -> None:
        loop.call_soon_threadsafe(client.request_shutdown)

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, client.request_shutdown)
        except NotImplementedError:
            signal.signal(sig, handle_signal)
        except RuntimeError as exc:
            logger.error("Unable to register handler for %s: %s", sig.name, exc)


async def async_main() -> int:
    logger = configure_logging()

    try:
        config = Config.from_env()
        client = DiscordGatewayClient(config=config, logger=logger)
        install_signal_handlers(client, logger)
        return await client.run()
    except NotImplementedError as exc:
        logger.error("%s", exc)
        return 1
    except FatalConfigurationError as exc:
        logger.error("%s", exc)
        return 1
    except Exception:
        logger.exception("Fatal error in gateway client")
        return 1


def main() -> int:
    return asyncio.run(async_main())


if __name__ == "__main__":
    raise SystemExit(main())

"""Многосессионный Telegram Listener с очередью и UDP-мостом в Японию."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import os
import time
from pathlib import Path

import redis.asyncio as redis
from dotenv import load_dotenv
from pyrogram import Client, filters, idle
from pyrogram.handlers import MessageHandler

from bridge_client import UdpBridgeClient
from utils.logger import setup_logger


BASE_DIR = Path(__file__).resolve().parent
load_dotenv(BASE_DIR / ".env")


def _require_env(name: str) -> str:
    value = os.getenv(name)
    if value is None or not value.strip():
        raise RuntimeError(f"Не установлена обязательная переменная окружения {name}")
    return value.strip()


API_ID = int(_require_env("PYROGRAM_API_ID"))
API_HASH = _require_env("PYROGRAM_API_HASH")
TARGET_CHAT = int(_require_env("PYROGRAM_TARGET_CHAT"))
BRIDGE_HOST = _require_env("BRIDGE_HOST")
BRIDGE_PORT = 5005

REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
REDIS_DB = int(os.getenv("REDIS_DB", "0"))
SIGNAL_QUEUE = os.getenv("REDIS_SIGNAL_QUEUE", "trade_queue")
PROCESSING_QUEUE = f"{SIGNAL_QUEUE}:processing"
SIGNAL_DEDUP_TTL_SEC = 7 * 24 * 60 * 60

SESSION_DIR = BASE_DIR / "sessions"
SESSION_PREFIX = "listener_"
SESSION_START_DELAY_SEC = 5.0
HEALTH_INTERVAL_SEC = 60

LOG_DIR = BASE_DIR / "logs" / "session-listener"
msg_logger, msg_listener = setup_logger(
    "session_listener.messages", log_file=LOG_DIR / "messages.log", console=True
)
msg_logger.propagate = False
health_logger, health_listener = setup_logger(
    "session_listener.health", log_file=LOG_DIR / "health.log", console=True
)
health_logger.propagate = False

_redis_client: redis.Redis | None = None
_bridge_client: UdpBridgeClient | None = None

_ENQUEUE_ONCE_SCRIPT = """
if redis.call('SET', KEYS[1], '1', 'NX', 'EX', ARGV[1]) then
    local redis_time = redis.call('TIME')
    local enqueued_at_ns = redis_time[1] .. string.format('%06d', tonumber(redis_time[2])) .. '000'
    local payload = string.sub(ARGV[2], 1, -2)
        .. ',"listener_redis_enqueued_at_unix_ns":' .. enqueued_at_ns .. '}'
    redis.call('LPUSH', KEYS[2], payload)
    return {1, enqueued_at_ns}
end
return {0, '0'}
"""
_RECOVER_PENDING_SCRIPT = """
local payload = redis.call('RPOP', KEYS[1])
if payload then
    redis.call('RPUSH', KEYS[2], payload)
    return 1
end
return 0
"""


async def _enqueue_once(
    signal_id: str, payload: str
) -> tuple[bool, int, int, int, float]:
    if _redis_client is None:
        raise RuntimeError("Клиент Redis очереди ещё не запущен")
    digest = hashlib.sha256(signal_id.encode("utf-8")).hexdigest()
    enqueue_started_at_ns = time.time_ns()
    payload_data = json.loads(payload)
    payload_data["listener_enqueue_started_at_unix_ns"] = enqueue_started_at_ns
    queued_payload = json.dumps(payload_data, ensure_ascii=False, separators=(",", ":"))
    redis_eval_started_at_ns = time.time_ns()
    redis_eval_started_monotonic_ns = time.perf_counter_ns()
    result = await _redis_client.eval(
        _ENQUEUE_ONCE_SCRIPT,
        2,
        f"signal_seen:{digest}",
        SIGNAL_QUEUE,
        SIGNAL_DEDUP_TTL_SEC,
        queued_payload,
    )
    redis_eval_rtt_ms = (
        time.perf_counter_ns() - redis_eval_started_monotonic_ns
    ) / 1_000_000
    return (
        bool(int(result[0])),
        enqueue_started_at_ns,
        int(result[1]),
        redis_eval_started_at_ns,
        redis_eval_rtt_ms,
    )


async def _enqueue_with_retry(
    signal_id: str, payload: str
) -> tuple[bool, int, int, int, float]:
    delay = 0.25
    while True:
        try:
            return await _enqueue_once(signal_id, payload)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            health_logger.warning(
                "Запись сигнала %s в Redis не удалась: %s; повтор через %.2f с",
                signal_id,
                exc,
                delay,
            )
            await asyncio.sleep(delay)
            delay = min(delay * 2, 30.0)


async def fast_handler(client: Client, message) -> None:
    """Сохраняет сообщение ровно один раз для всех параллельных сессий."""
    received_at_ns = time.time_ns()
    received_monotonic_ns = time.perf_counter_ns()
    message_content = message.caption or message.text
    if not message_content:
        return

    signal_id = f"{TARGET_CHAT}:{message.id}"
    telegram_message_at_ns = int(message.date.timestamp() * 1_000_000_000)
    payload = json.dumps(
        {
            "signal_id": signal_id,
            "text": message_content,
            "telegram_message_at_unix_ns": telegram_message_at_ns,
            "listener_received_at_unix_ns": received_at_ns,
        },
        ensure_ascii=False,
        separators=(",", ":"),
    )
    (
        inserted,
        enqueue_started_at_ns,
        redis_enqueued_at_ns,
        redis_eval_started_at_ns,
        redis_eval_rtt_ms,
    ) = await _enqueue_with_retry(signal_id, payload)
    if inserted:
        enqueue_confirmed_at_ns = time.time_ns()
        handler_to_redis_eval_start_ms = (
            time.perf_counter_ns() - received_monotonic_ns
        ) / 1_000_000 - redis_eval_rtt_ms
        receive_to_enqueue_confirmed_ms = (
            time.perf_counter_ns() - received_monotonic_ns
        ) / 1_000_000
        msg_logger.info(
            "SIGNAL_ENQUEUED signal_id=%s telegram_message_at_unix_ns=%s "
            "listener_received_at_unix_ns=%s listener_enqueue_started_at_unix_ns=%s "
            "listener_redis_eval_started_at_unix_ns=%s handler_to_redis_eval_start_ms=%.3f "
            "listener_redis_enqueued_at_unix_ns=%s listener_enqueue_confirmed_at_unix_ns=%s "
            "redis_eval_rtt_ms=%.3f receive_to_enqueue_confirmed_ms=%.3f source=%s text=%s",
            signal_id,
            telegram_message_at_ns,
            received_at_ns,
            enqueue_started_at_ns,
            redis_eval_started_at_ns,
            handler_to_redis_eval_start_ms,
            redis_enqueued_at_ns,
            enqueue_confirmed_at_ns,
            redis_eval_rtt_ms,
            receive_to_enqueue_confirmed_ms,
            client.name,
            message_content,
        )
    else:
        health_logger.debug("Повторное сообщение Telegram пропущено: %s", signal_id)


async def dispatch_signal_queue() -> None:
    """Удаляет сообщение из очереди только после ACK от Redis Executor."""
    if _redis_client is None or _bridge_client is None:
        raise RuntimeError("Службы очереди и UDP не инициализированы")

    # После аварийного перезапуска возвращаем неподтверждённое сообщение в FIFO.
    while True:
        try:
            recovered = await _redis_client.eval(
                _RECOVER_PENDING_SCRIPT, 2, PROCESSING_QUEUE, SIGNAL_QUEUE
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            health_logger.error("Ошибка восстановления очереди Redis: %s", exc)
            await asyncio.sleep(1)
            continue
        if not recovered:
            break
        health_logger.warning("Возвращено неподтверждённое сообщение в очередь")

    while True:
        try:
            item = await _redis_client.brpoplpush(
                SIGNAL_QUEUE, PROCESSING_QUEUE, timeout=1
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            health_logger.error("Ошибка чтения очереди Redis: %s", exc)
            await asyncio.sleep(1)
            continue
        if item is None:
            continue

        try:
            signal_payload = json.loads(item)
            signal_id = signal_payload.get("signal_id", "unknown")
            redis_enqueued_at_ns = signal_payload.get(
                "listener_redis_enqueued_at_unix_ns"
            )
        except (json.JSONDecodeError, AttributeError):
            signal_id = "unknown"
            redis_enqueued_at_ns = None

        # Пока сообщение не отправлено, не берём следующее: сохраняем порядок.
        delay = 0.25
        while True:
            try:
                udp_started_at_ns = time.time_ns()
                udp_started_monotonic_ns = time.perf_counter_ns()
                queue_wait_ms = (
                    max(0, udp_started_at_ns - redis_enqueued_at_ns) / 1_000_000
                    if isinstance(redis_enqueued_at_ns, int)
                    else None
                )
                await _bridge_client.send_async(item)
                msg_logger.info(
                    "SIGNAL_UDP_ACK signal_id=%s listener_redis_enqueued_at_unix_ns=%s "
                    "udp_started_at_unix_ns=%s listener_queue_wait_ms=%s "
                    "udp_ack_at_unix_ns=%s udp_ack_rtt_ms=%.3f",
                    signal_id,
                    redis_enqueued_at_ns if isinstance(redis_enqueued_at_ns, int) else "unknown",
                    udp_started_at_ns,
                    f"{queue_wait_ms:.3f}" if queue_wait_ms is not None else "unknown",
                    time.time_ns(),
                    (time.perf_counter_ns() - udp_started_monotonic_ns) / 1_000_000,
                )
                break
            except asyncio.CancelledError:
                raise
            except OSError as exc:
                health_logger.error(
                    "Ошибка UDP; сообщение остаётся в очереди обработки: %s", exc
                )
                await asyncio.sleep(delay)
                delay = min(delay * 2, 10.0)

        delay = 0.25
        while True:
            try:
                await _redis_client.lrem(PROCESSING_QUEUE, 1, item)
                break
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                health_logger.error("Не удалось подтвердить UDP-сигнал в Redis: %s", exc)
                await asyncio.sleep(delay)
                delay = min(delay * 2, 10.0)


async def health_check(clients: list[Client]) -> None:
    while True:
        online, offline = [], []
        for client in clients:
            if client.is_connected:
                online.append(client.name)
            else:
                offline.append(client.name)
                health_logger.warning("%s отключён. Переподключение…", client.name)
                try:
                    await client.connect()
                    health_logger.info("%s переподключён", client.name)
                    online.append(client.name)
                    offline.remove(client.name)
                except Exception as exc:
                    health_logger.error("Не удалось переподключить %s: %s", client.name, exc)
            await asyncio.sleep(0)

        health_logger.info(
            "Состояние — онлайн: %s | офлайн: %s",
            ", ".join(online) if online else "—",
            ", ".join(offline) if offline else "—",
        )
        await asyncio.sleep(HEALTH_INTERVAL_SEC)


async def init_clients() -> list[Client]:
    clients: list[Client] = []
    session_files = sorted(SESSION_DIR.glob(f"{SESSION_PREFIX}*.session"))
    if not session_files:
        raise FileNotFoundError(
            f"Не найдено ни одной сессии {SESSION_PREFIX}*.session в {SESSION_DIR}"
        )

    for session_file in session_files:
        client = Client(
            name=session_file.stem,
            api_id=API_ID,
            api_hash=API_HASH,
            workdir=str(SESSION_DIR),
            no_updates=False,
            in_memory=False,
        )
        client.add_handler(MessageHandler(fast_handler, filters.chat(TARGET_CHAT)), group=0)
        await client.start()
        health_logger.info("Запущена Telegram-сессия %s", client.name)
        clients.append(client)
        await asyncio.sleep(SESSION_START_DELAY_SEC)
    return clients


async def shutdown_clients(clients: list[Client]) -> None:
    for client in clients:
        with contextlib.suppress(Exception):
            await client.stop()
        health_logger.info("Остановлена Telegram-сессия %s", client.name)


async def main() -> None:
    global _redis_client, _bridge_client
    _redis_client = redis.Redis(
        host=REDIS_HOST,
        port=REDIS_PORT,
        db=REDIS_DB,
        decode_responses=True,
        socket_connect_timeout=5,
        socket_timeout=5,
    )
    await _redis_client.ping()
    _bridge_client = UdpBridgeClient(BRIDGE_HOST, BRIDGE_PORT)

    clients: list[Client] = []
    health_task: asyncio.Task | None = None
    dispatch_task = asyncio.create_task(dispatch_signal_queue())
    try:
        clients = await init_clients()
        health_task = asyncio.create_task(health_check(clients))
        health_logger.info("Listener запущен, ожидаются сообщения Telegram")
        await idle()
    finally:
        if health_task is not None:
            health_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await health_task
        dispatch_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await dispatch_task
        await shutdown_clients(clients)
        _bridge_client.close()
        await _redis_client.aclose()
        msg_listener.stop()
        health_listener.stop()


if __name__ == "__main__":
    asyncio.run(main())

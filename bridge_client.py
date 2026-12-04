"""Переиспользуемый UDP-клиент для связи Listener с Executor."""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import os
import socket
import time
import uuid


class UdpBridgeClient:
    """Постоянный UDP-сокет с повторами и ожиданием подтверждения Executor."""

    def __init__(
        self,
        host: str,
        port: int = 5005,
        copies: int = 3,
        ack_timeout_sec: float = 0.25,
        max_attempts: int = 5,
    ) -> None:
        if not host.strip():
            raise ValueError("Не задан адрес узла Executor")
        if not 1 <= port <= 65535:
            raise ValueError("UDP-порт должен быть в диапазоне 1–65535")
        if copies < 1:
            raise ValueError("Число копий должно быть положительным")
        if ack_timeout_sec <= 0 or max_attempts < 1:
            raise ValueError("Тайм-аут и число попыток должны быть положительными")

        self.address = (socket.gethostbyname(host.strip()), port)
        self.copies = copies
        self.ack_timeout_sec = ack_timeout_sec
        self.max_attempts = max_attempts
        self._socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)

    def send(self, payload: str | bytes) -> None:
        data = payload.encode("utf-8") if isinstance(payload, str) else payload
        expected_ack = b"ACK:" + hashlib.sha256(data).hexdigest().encode("ascii")
        previous_timeout = self._socket.gettimeout()
        try:
            for attempt in range(self.max_attempts):
                copies = self.copies if attempt == 0 else 1
                for _ in range(copies):
                    sent = self._socket.sendto(data, self.address)
                    if sent != len(data):
                        raise OSError(f"UDP отправил {sent} из {len(data)} байт")

                deadline = time.monotonic() + self.ack_timeout_sec
                while True:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        break
                    self._socket.settimeout(remaining)
                    try:
                        response, sender = self._socket.recvfrom(128)
                    except socket.timeout:
                        break
                    if sender == self.address and response == expected_ack:
                        return

            raise TimeoutError(
                f"Executor не подтвердил UDP-сигнал после {self.max_attempts} попыток"
            )
        finally:
            self._socket.settimeout(previous_timeout)

    async def send_async(self, payload: str | bytes) -> None:
        """Ожидает ACK в отдельном потоке, не блокируя asyncio Listener."""
        send_task = asyncio.create_task(asyncio.to_thread(self.send, payload))
        try:
            await asyncio.shield(send_task)
        except asyncio.CancelledError:
            # Не закрываем сокет, пока фоновая отправка ещё может ждать ACK.
            try:
                await asyncio.shield(send_task)
            except Exception:
                pass
            raise

    def close(self) -> None:
        self._socket.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Отправить ручной сигнал в Executor по UDP")
    parser.add_argument("symbol", help="Торговый символ, например BTCUSDT")
    parser.add_argument("side", choices=("BUY", "SELL"), help="Направление позиции")
    parser.add_argument("--host", default=os.getenv("BRIDGE_HOST"), help="Адрес Executor (или BRIDGE_HOST)")
    parser.add_argument("--port", type=int, default=5005, help="UDP-порт Executor")
    args = parser.parse_args()
    if not args.host:
        parser.error("укажите --host или переменную BRIDGE_HOST")

    payload = json.dumps(
        {
            "signal_id": f"manual-{uuid.uuid4().hex}",
            "symbol": args.symbol,
            "side": args.side,
            "source": "bridge_cli",
        },
        separators=(",", ":"),
    )
    client = UdpBridgeClient(args.host, args.port)
    try:
        client.send(payload)
    finally:
        client.close()
    print(f"Сигнал {args.symbol} {args.side} отправлен на {args.host}:{args.port}")


if __name__ == "__main__":
    main()

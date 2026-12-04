import asyncio
import contextlib
import json
import logging
import os
import time
from pathlib import Path
from typing import Any, Dict

import redis.asyncio as redis
from binance import AsyncClient
from binance.exceptions import BinanceAPIException
from dotenv import load_dotenv


BASE_DIR = Path(__file__).resolve().parent
log = logging.getLogger("account_reset")
log.setLevel(logging.INFO)
handler = logging.StreamHandler()
formatter = logging.Formatter(
    "%(asctime)s.%(msecs)03dZ %(levelname)s %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
formatter.converter = time.gmtime
handler.setFormatter(formatter)
log.addHandler(handler)
log.propagate = False


load_dotenv(BASE_DIR / ".env")

REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
REDIS_DB = int(os.getenv("REDIS_DB", "0"))
TICKERS_HASH = os.getenv("REDIS_TICKERS_HASH", "futures_tickers")
LEVERAGE_OVERRIDES_HASH = "leverage_overrides"
CONFIG_FILE = BASE_DIR / "config" / "api_keys.json"
READY_FILE = Path("/tmp/account-config-ready")
ERROR_RETRY_INTERVAL = 300
MAIN_CYCLE_INTERVAL = 6 * 60 * 60
TICKER_STABILITY_SEC = 30
TICKER_POLL_INTERVAL = 5
API_REQUEST_INTERVAL = 0.05  # До 20 запросов/с на общий IP Executor.
_api_lock = asyncio.Lock()
_next_api_request_at = 0.0


async def _rate_limited_api_call(call):
    global _next_api_request_at
    async with _api_lock:
        loop = asyncio.get_running_loop()
        delay = _next_api_request_at - loop.time()
        if delay > 0:
            await asyncio.sleep(delay)
        try:
            return await call()
        finally:
            _next_api_request_at = loop.time() + API_REQUEST_INTERVAL


async def process_account(
    key_data: Dict[str, Any], tickers_data: Dict[str, str], redis_client
) -> bool:
    """
    Обработка плеча и маржи для одного аккаунта с раздельным
    и более надежным хэндлингом ошибок.
    """
    owner = key_data['owner']
    client = None
    success = True
    try:
        client = await AsyncClient.create(
            api_key=key_data['public'],
            api_secret=key_data['private']
        )
        for symbol, ticker_str in tickers_data.items():
            try:
                cleaned_symbol = symbol.replace('/', '').split(':')[0]
                ticker = json.loads(ticker_str)
                leverage = int(ticker.get('leverage', 1))
                if not 1 <= leverage <= 125:
                    log.warning("[%s] Некорректное плечо %s для %s; пропуск", owner, leverage, cleaned_symbol)
                    success = False
                    continue

                try:
                    await _rate_limited_api_call(
                        lambda: client.futures_change_margin_type(
                            symbol=cleaned_symbol, marginType="ISOLATED"
                        )
                    )
                except BinanceAPIException as e:
                    if e.code == -4046:
                        pass
                    elif e.code in (-2015, -1003, -1015):
                        log.error("[%s] Остановлена настройка символов из-за ошибки API: %s", owner, e)
                        success = False
                        break
                    else:
                        log.warning("[%s] Не удалось установить ISOLATED для %s: %s", owner, cleaned_symbol, e)
                        success = False
                except Exception as e:
                    log.warning("[%s] Ошибка настройки маржи %s: %s", owner, cleaned_symbol, e)
                    success = False
                try:
                    await _rate_limited_api_call(
                        lambda: client.futures_change_leverage(
                            symbol=cleaned_symbol, leverage=leverage
                        )
                    )
                    log.info("[%s] Установлено плечо %sx для %s", owner, leverage, cleaned_symbol)
                except BinanceAPIException as e:
                    if e.code != -4028:
                        log.error("[%s] Ошибка установки плеча для %s: %s", owner, cleaned_symbol, e)
                        success = False
                        if e.code in (-2015, -1003, -1015):
                            break
                        continue

                    # У разных контрактов Binance разные допустимые ступени плеча.
                    # Подбираем наибольшее значение ниже запрошенного и отражаем его
                    # в Redis, чтобы расчёт позиции соответствовал настройке аккаунта.
                    applied_leverage = None
                    for fallback_leverage in range(leverage - 1, 0, -1):
                        try:
                            await _rate_limited_api_call(
                                lambda value=fallback_leverage: client.futures_change_leverage(
                                    symbol=cleaned_symbol, leverage=value
                                )
                            )
                            applied_leverage = fallback_leverage
                            break
                        except BinanceAPIException as fallback_error:
                            if fallback_error.code == -4028:
                                continue
                            log.error(
                                "[%s] Не удалось подобрать плечо для %s: %s",
                                owner,
                                cleaned_symbol,
                                fallback_error,
                            )
                            success = False
                            if fallback_error.code in (-2015, -1003, -1015):
                                break
                            break
                        except Exception as fallback_error:
                            log.error(
                                "[%s] Ошибка подбора плеча для %s: %s",
                                owner,
                                cleaned_symbol,
                                fallback_error,
                            )
                            success = False
                            break

                    if applied_leverage is None:
                        log.error(
                            "[%s] Binance не принял ни одно плечо ниже %sx для %s",
                            owner,
                            leverage,
                            cleaned_symbol,
                        )
                        success = False
                        continue

                    ticker["leverage"] = applied_leverage
                    tickers_data[symbol] = json.dumps(ticker)
                    await redis_client.hset(TICKERS_HASH, cleaned_symbol, tickers_data[symbol])
                    await redis_client.hset(
                        LEVERAGE_OVERRIDES_HASH, cleaned_symbol, str(applied_leverage)
                    )
                    log.warning(
                        "[%s] Для %s Binance ограничил плечо: запрошено %sx, применено %sx",
                        owner,
                        cleaned_symbol,
                        leverage,
                        applied_leverage,
                    )
                except Exception as e:
                    log.error("[%s] Ошибка API при установке плеча для %s: %s", owner, cleaned_symbol, e)
                    success = False
            except json.JSONDecodeError:
                log.error("[%s] Не удалось декодировать JSON для исходного символа %s: %s", owner, symbol, ticker_str)
                success = False
            except Exception as e:
                log.error("[%s] Неизвестная ошибка обработки символа %s: %s", owner, symbol, e)
                success = False
        return success
    except BinanceAPIException as e:
        if e.code == -2015:
            log.error("Неверные ключи API для аккаунта %s: %s", owner, e)
        else:
            log.error("Ошибка API Binance для аккаунта %s: %s", owner, e)
        return False
    except Exception as e:
        log.error("Критическая ошибка для аккаунта %s: %s", owner, e)
        return False
    finally:
        if client:
            with contextlib.suppress(Exception):
                await client.close_connection()
            log.debug("Соединение для аккаунта %s закрыто.", owner)


async def load_stable_tickers(redis_client) -> Dict[str, str]:
    """Ожидает заполнения hash, чтобы не настроить только первые тикеры."""
    loop = asyncio.get_running_loop()
    previous_count = -1
    stable_since = loop.time()
    next_empty_log_at = 0.0
    while True:
        tickers_data = await redis_client.hgetall(TICKERS_HASH)
        current_count = len(tickers_data)
        now = loop.time()
        if current_count == 0 and now >= next_empty_log_at:
            log.info("Ожидание данных тикеров в Redis")
            next_empty_log_at = now + 30
        if current_count != previous_count:
            previous_count = current_count
            stable_since = now
        elif current_count > 0 and now - stable_since >= TICKER_STABILITY_SEC:
            return tickers_data
        await asyncio.sleep(TICKER_POLL_INTERVAL)


async def run_main_cycle(redis_client, api_keys_groups):
    """
    Основной рабочий цикл, устойчивый к ошибкам внутри одной итерации.
    """
    while True:
        retry_in = MAIN_CYCLE_INTERVAL
        try:
            tickers_data = await load_stable_tickers(redis_client)
            tasks = []
            owners_in_iteration = []
            for group_name, group_keys in api_keys_groups.items():
                if group_name in ['founders', 'friends', 'clients']:
                    for key_data in group_keys:
                        owners_in_iteration.append(key_data['owner'])
                        tasks.append(process_account(key_data, tickers_data, redis_client))
            if tasks:
                results = await asyncio.gather(*tasks, return_exceptions=True)
                all_successful = all(result is True for result in results)
                owners_text = ", ".join(owners_in_iteration) if owners_in_iteration else "-"
                log.info(
                    "Цикл завершён: %s тикеров, аккаунты: %s, успех: %s",
                    len(tickers_data),
                    owners_text,
                    all_successful,
                )
                if all_successful:
                    READY_FILE.touch()
                else:
                    retry_in = ERROR_RETRY_INTERVAL
            else:
                log.error("В founders/friends/clients не найдено аккаунтов")
                retry_in = ERROR_RETRY_INTERVAL
        except Exception as e:
            log.error("Ошибка основного цикла: %s", e, exc_info=True)
            retry_in = ERROR_RETRY_INTERVAL
        await asyncio.sleep(retry_in)


async def main():
    """
    Главная функция: инициализирует ресурсы и запускает параллельные задачи.
    """
    redis_client = None
    try:
        redis_client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=REDIS_DB, decode_responses=True)
        await redis_client.ping()

        with open(CONFIG_FILE, 'r', encoding='utf-8') as f:
            api_keys_groups = json.load(f)

        target_groups = [
            group
            for name in ("founders", "friends", "clients")
            for group in api_keys_groups.get(name, [])
        ]
        if not target_groups:
            log.error("В файле конфигурации нет аккаунтов founders/friends/clients")
            return
        await run_main_cycle(redis_client, api_keys_groups)

    except FileNotFoundError:
        log.error("Файл конфигурации не найден по пути: %s", CONFIG_FILE)
    except json.JSONDecodeError as e:
        log.error("Ошибка декодирования JSON в файле конфигурации: %s", e)
    except redis.exceptions.ConnectionError as e:
        log.error("Не удалось подключиться к Redis: %s", e)
    except Exception as e:
        log.error("Критическая ошибка в main, скрипт остановлен: %s", e, exc_info=True)
    finally:
        if redis_client:
            await redis_client.aclose()


if __name__ == '__main__':
    asyncio.run(main())

# Развёртывание Inside Bot

Развёртывайте роли отдельно: `listener` в Германии, `trader` (Executor) в Японии. Требуются Ubuntu 22.04 или 24.04, доступ к GitHub и Docker, а также сетевые правила из [`AWS_FIREWALL.md`](AWS_FIREWALL.md).

## Первичная установка

```bash
# Германия
cp .env.listener.example .env
nano .env
sudo bash deploy/install.sh

# Япония
cp .env.trader.example .env
cp config/api_keys.example.json config/api_keys.json
nano .env
nano config/api_keys.json
sudo bash deploy/install.sh
```

В `.env.listener.example` заполните Telegram API ID/hash, ID канала и частный/VPN IP узла в Японии. В `.env.trader.example` заполните долю баланса, TP и SL. Binance ключи вводятся в `config/api_keys.json`. При запросе установщика выберите роль сервера. Если на Германии нет файла `sessions/listener_*.session`, установщик запустит создание Pyrogram-сессии. Listener использует внутренний Redis для атомарной очереди сессий; Executor — отдельный Redis для входящей UDP-очереди и рыночного кэша.

Executor ждёт заполнения рыночного кэша и успешного обновления плеча/режима маржи, прежде чем начинать принимать сигналы для торговли. После первого прохода `account-configurator` повторяет настройку каждые 6 часов. Binance может отклонить смену режима маржи при открытых ордерах или позиции; максимальное плечо зависит от символа. Обязательно заполните все ключи до установки роли `trader`.

## Команды

При необходимости указывайте роль (`listener` или `trader`) аргументом:

| Команда | Действие |
|---|---|
| `sudo bash deploy/install.sh` | Установить Docker, собрать и запустить выбранную роль. |
| `bash deploy/check-config.sh trader` | Проверить наличие настроек и ключей до запуска. |
| `bash deploy/status.sh trader` | Показать состояние контейнеров и проверить локальный Redis. |
| `bash deploy/logs.sh trader` | Показать журналы узла. |
| `sudo bash deploy/restart.sh trader` | Перезапустить роль. |
| `sudo bash deploy/stop.sh trader` | Остановить контейнеры, сохранив данные. |
| `sudo bash deploy/start.sh trader` | Запустить остановленные контейнеры. |
| `sudo bash deploy/update.sh trader` | Получить и применить обновления репозитория. |
| `sudo bash deploy/backup.sh trader` | Сохранить настройки, Binance ключи, журналы и снимок Redis/очереди. |

Для Германии команда резервного копирования сохраняет `.env`, Telegram-сессии, журналы и снимок Redis/очереди. Архивы обеих ролей содержат секреты и сигналы; ограничьте доступ и храните их в защищённом месте.

## Переход со старых служб systemd

Установщик проверяет, не запущены ли старые systemd-службы с таким же Listener или Executor. Остановите и отключите их перед запуском Docker, иначе возможны повторные сигналы или ордера. Установщик не меняет службы сам.

## Сеть

На узле в Японии откройте входящий UDP/5005 только для IP Listener или его Security Group. Redis на обоих узлах доступен только контейнерам своей Docker-сети и не публикуется в интернет. Подробные правила приведены в [`AWS_FIREWALL.md`](AWS_FIREWALL.md).

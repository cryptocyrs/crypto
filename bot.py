"""Телеграм-бот с актуальными курсами криптовалют.

/start -> приветствие + выбор монеты из топ-5
потом выбор интервала (10-60 сек) -> бот присылает курс каждые N секунд
"""

import asyncio
import html
import json
import logging
import os
import time
from datetime import datetime
from urllib.parse import quote

import aiohttp
from aiogram import Bot, Dispatcher, F
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError
from aiogram.filters import Command, CommandStart
from aiogram.types import CallbackQuery, Message
from aiogram.utils.keyboard import InlineKeyboardBuilder
from dotenv import load_dotenv

load_dotenv()

BOT_TOKEN = os.getenv("BOT_TOKEN")
if not BOT_TOKEN:
    raise SystemExit(
        "BOT_TOKEN не задан. Создай файл .env рядом с bot.py и добавь туда строку:\n"
        "BOT_TOKEN=1234567890:AA..._твой_токен_от_BotFather"
    )

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
log = logging.getLogger("crypto-bot")

# Топ-5 популярных монет.
# binance/paprika — тикеры у источников курсов (paprika=None — монеты там нет).
COINS = [
    {"id": "bitcoin", "name": "Bitcoin", "symbol": "BTC",
     "binance": "BTCUSDT", "paprika": "btc-bitcoin"},
    {"id": "ethereum", "name": "Ethereum", "symbol": "ETH",
     "binance": "ETHUSDT", "paprika": "eth-ethereum"},
    {"id": "solana", "name": "Solana", "symbol": "SOL",
     "binance": "SOLUSDT", "paprika": "sol-solana"},
    {"id": "ripple", "name": "XRP", "symbol": "XRP",
     "binance": "XRPUSDT", "paprika": "xrp-xrp"},
    {"id": "gram", "name": "Грам", "symbol": "GRAM",
     "binance": "GRAMUSDT", "paprika": "toncoin-the-open-network", "unit": "грамм"},
]
COIN_BY_ID = {c["id"]: c for c in COINS}
INTERVALS = [10, 20, 30, 40, 50, 60]

CACHE_SECONDS = 5  # кэш снимка курсов, чтобы несколько подписок не множили запросы

dp = Dispatcher()

http = None  # aiohttp.ClientSession, создаётся в main()
TASKS = {}  # chat_id -> {"task", "stop", "coin", "interval"}


# ------------------------- данные -------------------------

async def _fetch_binance(session):
    """Снимок курсов с Binance: цена в USDT (≈USD) + % за 24ч."""
    symbols = json.dumps([c["binance"] for c in COINS], separators=(",", ":"))
    url = "https://api.binance.com/api/v3/ticker/24hr?symbols=" + quote(symbols, safe="")
    async with session.get(url, timeout=aiohttp.ClientTimeout(total=10)) as resp:
        if resp.status != 200:
            log.warning("Binance: HTTP %s", resp.status)
            return None
        tickers = await resp.json()
    if not isinstance(tickers, list):
        return None
    by_symbol = {t["symbol"]: t for t in tickers}
    result = {}
    for c in COINS:
        t = by_symbol.get(c["binance"])
        if t:
            result[c["id"]] = {
                "price": float(t["lastPrice"]),
                "change": float(t["priceChangePercent"]),
            }
    return result or None


async def _fetch_paprika(session):
    """Запасной источник (CoinPaprika): все монеты одним запросом, кроме TON."""
    async with session.get(
        "https://api.coinpaprika.com/v1/tickers",
        timeout=aiohttp.ClientTimeout(total=25),
    ) as resp:
        if resp.status != 200:
            log.warning("CoinPaprika: HTTP %s", resp.status)
            return None
        tickers = await resp.json()
    by_id = {t["id"]: t for t in tickers}
    result = {}
    for c in COINS:
        t = by_id.get(c["paprika"]) if c["paprika"] else None
        if t:
            usd = t.get("quotes", {}).get("USD", {})
            if usd.get("price") is not None:
                result[c["id"]] = {
                    "price": usd["price"],
                    "change": usd.get("percent_change_24h"),
                }
    return result or None


_snapshot = None  # {coin_id: {"price", "change"}}
_snapshot_ts = 0.0

async def get_price(coin_id):
    global _snapshot, _snapshot_ts
    now = time.monotonic()
    if _snapshot is not None and now - _snapshot_ts < CACHE_SECONDS:
        return _snapshot.get(coin_id)
    for fetch in (_fetch_binance, _fetch_paprika):
        try:
            snapshot = await fetch(http)
        except (aiohttp.ClientError, asyncio.TimeoutError) as e:
            log.warning("%s недоступен: %s", fetch.__name__, e)
            continue
        if snapshot:
            _snapshot, _snapshot_ts = snapshot, now
            return snapshot.get(coin_id)
    return None


def fmt_usd(value):
    if value >= 1000:
        return f"{value:,.2f}".replace(",", " ")
    if value >= 1:
        return f"{value:.2f}"
    return f"{value:.6f}".rstrip("0").rstrip(".") or "0"


def format_price(coin, data):
    change = data.get("change")
    unit = coin.get("unit")
    if unit:
        price_line = f"💵 1 <b>{unit}</b> = <b>{fmt_usd(data['price'])} $</b>"
    else:
        price_line = f"💵 Курс: <b>{fmt_usd(data['price'])} $</b>"
    lines = [
        f"💱 <b>{coin['name']} ({coin['symbol']})</b>",
        price_line,
    ]
    if change is not None:
        sign = "+" if change >= 0 else ""
        emoji = "🟢" if change >= 0 else "🔴"
        lines.append(f"{emoji} {sign}{change:.2f}% за 24ч")
    lines.append(f"🕐 {datetime.now().strftime('%H:%M:%S')}")
    return "\n".join(lines)


# ------------------------- подписки -------------------------

async def stop_subscription(chat_id, notify=False):
    info = TASKS.pop(chat_id, None)
    if info is None:
        return False
    info["stop"].set()
    info["task"].cancel()
    if notify:
        try:
            await BOT.send_message(chat_id, "⏹ <b>Подписка остановлена.</b>")
        except TelegramForbiddenError:
            pass
    return True


async def start_subscription(chat_id, coin, interval):
    await stop_subscription(chat_id)
    stop = asyncio.Event()
    task = asyncio.create_task(price_loop(chat_id, coin, interval, stop))
    TASKS[chat_id] = {"task": task, "stop": stop, "coin": coin, "interval": interval}


async def price_loop(chat_id, coin, interval, stop):
    log.info("Подписка: %s каждые %s сек, chat %s", coin["symbol"], interval, chat_id)
    while not stop.is_set():
        data = await get_price(coin["id"])
        try:
            if data:
                await BOT.send_message(chat_id, format_price(coin, data))
            else:
                await BOT.send_message(
                    chat_id,
                    f"⚠️ Не удалось получить курс {coin['symbol']}, "
                    f"попробую ещё раз через {interval} сек.",
                )
        except TelegramForbiddenError:
            log.info("Пользователь %s заблокировал бота, останавливаю подписку", chat_id)
            TASKS.pop(chat_id, None)
            return
        try:
            await asyncio.wait_for(stop.wait(), timeout=interval)
        except asyncio.TimeoutError:
            pass


# ------------------------- клавиатуры -------------------------

def coins_kb():
    kb = InlineKeyboardBuilder()
    for c in COINS:
        kb.button(text=f"{c['symbol']} — {c['name']}", callback_data=f"coin:{c['id']}")
    kb.adjust(1)
    return kb.as_markup()


def intervals_kb(coin_id):
    kb = InlineKeyboardBuilder()
    for sec in INTERVALS:
        kb.button(text=f"⏱ {sec} сек", callback_data=f"int:{coin_id}:{sec}")
    kb.button(text="⬅️ Назад", callback_data="back")
    kb.adjust(3, 3, 1)
    return kb.as_markup()


def running_kb():
    kb = InlineKeyboardBuilder()
    kb.button(text="⏹ Стоп", callback_data="stop")
    kb.button(text="🔄 Сменить монету", callback_data="change")
    kb.adjust(2)
    return kb.as_markup()


# ------------------------- хендлеры -------------------------

@dp.message(CommandStart())
async def cmd_start(message: Message):
    await stop_subscription(message.chat.id)
    name = html.escape(message.from_user.first_name or "друг")
    await message.answer(
        f"👋 Привет, {name}!\n\n"
        "Я присылаю актуальный курс криптовалют прямо в чат.\n"
        "Выбери монету 👇",
        reply_markup=coins_kb(),
    )


@dp.message(Command("stop"))
async def cmd_stop(message: Message):
    stopped = await stop_subscription(message.chat.id, notify=True)
    if not stopped:
        await message.answer("Нет активной подписки 🙂")


@dp.callback_query(F.data == "back")
@dp.callback_query(F.data == "change")
async def cb_back(cb: CallbackQuery):
    if cb.message is None:
        await cb.answer()
        return
    await stop_subscription(cb.message.chat.id)
    try:
        await cb.message.edit_text("Выбери монету 👇", reply_markup=coins_kb())
    except TelegramBadRequest:
        pass
    await cb.answer()


@dp.callback_query(F.data.startswith("coin:"))
async def cb_coin(cb: CallbackQuery):
    coin = COIN_BY_ID.get(cb.data.split(":", 1)[1])
    if coin is None or cb.message is None:
        await cb.answer("Монета не найдена", show_alert=True)
        return
    try:
        await cb.message.edit_text(
            f"🪙 <b>{coin['name']} ({coin['symbol']})</b>\nКак часто присылать курс?",
            reply_markup=intervals_kb(coin["id"]),
        )
    except TelegramBadRequest:
        pass
    await cb.answer()


@dp.callback_query(F.data.startswith("int:"))
async def cb_interval(cb: CallbackQuery):
    try:
        _, coin_id, secs = cb.data.split(":")
        interval = int(secs)
    except ValueError:
        interval = 0
    coin = COIN_BY_ID.get(coin_id)
    if coin is None or cb.message is None or interval not in INTERVALS:
        await cb.answer("Неверные данные", show_alert=True)
        return
    chat_id = cb.message.chat.id
    await start_subscription(chat_id, coin, interval)
    try:
        await cb.message.edit_text(
            "✅ <b>Подписка запущена!</b>\n\n"
            f"💱 {coin['name']} ({coin['symbol']}) — каждые {interval} сек.\n"
            "Курс будет приходить в этот чат.",
            reply_markup=running_kb(),
        )
    except TelegramBadRequest:
        pass
    await cb.answer(f"Подписка на {coin['symbol']} запущена 🚀")


@dp.callback_query(F.data == "stop")
async def cb_stop(cb: CallbackQuery):
    if cb.message is None:
        await cb.answer()
        return
    stopped = await stop_subscription(cb.message.chat.id)
    if stopped:
        try:
            await cb.message.edit_text(
                "⏹ <b>Подписка остановлена.</b>\n\nНажми /start, чтобы запустить заново.",
                reply_markup=None,
            )
        except TelegramBadRequest:
            pass
        await cb.answer("Остановлено")
    else:
        await cb.answer("Нет активной подписки 🙂", show_alert=True)


# ------------------------- health-check (для хостинга) -------------------------

async def start_health_server():
    """Мини-HTTP-сервер для бесплатных хостингов (Hugging Face Spaces и т.п.),
    чтобы у контейнера был живой веб-порт и внешние пинги не давали ему заснуть."""
    from aiohttp import web

    async def health(request):
        return web.json_response({
            "status": "ok",
            "active_subscriptions": len(TASKS),
            "time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        })

    app = web.Application()
    app.router.add_get("/", health)
    runner = web.AppRunner(app)
    await runner.setup()
    port = int(os.getenv("PORT", "7860"))
    await web.TCPSite(runner, "0.0.0.0", port).start()
    log.info("Health-check сервер запущен на порту %s", port)


# ------------------------- запуск -------------------------

async def main():
    global http, BOT
    BOT = Bot(BOT_TOKEN, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
    async with aiohttp.ClientSession(
        headers={"User-Agent": "Mozilla/5.0 crypto-price-telegram-bot"}
    ) as session:
        http = session
        if os.getenv("HEALTHCHECK") == "1":
            await start_health_server()
        await BOT.delete_webhook(drop_pending_updates=True)
        await dp.start_polling(BOT)


if __name__ == "__main__":
    asyncio.run(main())

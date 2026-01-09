import asyncio
import os
import time
import uuid
import json
import html
from dataclasses import dataclass
from collections import defaultdict, deque

import aiosqlite
from aiogram import Bot, Dispatcher, F, Router
from aiogram.filters import Command, CommandStart
from aiogram.types import (
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    LabeledPrice,
    Message,
    PreCheckoutQuery,
)
from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError
from dotenv import load_dotenv

load_dotenv()
BOT_TOKEN = os.getenv("BOT_TOKEN")
if not BOT_TOKEN:
    raise RuntimeError("Set BOT_TOKEN in .env (BOT_TOKEN=...)")

DB_PATH = "barista.sqlite3"
CONFIG_PATH = "config.json"

# =======================
# Config
# =======================
DEFAULT_CONFIG = {
    "click_cooldown_sec": 2.0,
    "free_cooldown_sec": 3600,
    "star_price": 1,
    "default_brew_seconds": 8,
    "draft_ttl_sec": 300,
    "draft_cleanup_interval_sec": 60,
    "drinks": [
        {"title": "Эспрессо", "code": "espresso", "brew_seconds": 6},
        {"title": "Американо", "code": "americano", "brew_seconds": 7},
        {"title": "Капучино", "code": "cappuccino", "brew_seconds": 10},
        {"title": "Латте", "code": "latte", "brew_seconds": 11},
    ],
}
CONFIG = DEFAULT_CONFIG.copy()


def load_config():
    global CONFIG
    if not os.path.exists(CONFIG_PATH):
        CONFIG = DEFAULT_CONFIG.copy()
        return
    with open(CONFIG_PATH, "r", encoding="utf-8") as f:
        data = json.load(f)

    merged = DEFAULT_CONFIG.copy()
    merged.update({k: v for k, v in data.items() if k != "drinks"})
    if isinstance(data.get("drinks"), list) and data["drinks"]:
        merged["drinks"] = data["drinks"]
    CONFIG = merged


def get_star_price() -> int:
    try:
        v = int(CONFIG.get("star_price", 1))
    except Exception:
        v = 1
    return max(1, v)


def get_drinks():
    return [(d["title"], d["code"]) for d in CONFIG["drinks"]]


def drink_title(code: str) -> str | None:
    for d in CONFIG["drinks"]:
        if d["code"] == code:
            return d["title"]
    return None


def brew_seconds(code: str) -> int:
    for d in CONFIG["drinks"]:
        if d["code"] == code:
            return int(d.get("brew_seconds", CONFIG["default_brew_seconds"]))
    return int(CONFIG["default_brew_seconds"])


# =======================
# Runtime
# =======================
LAST_CLICK_TS: dict[int, float] = defaultdict(float)

# runtime queue (for speed) — restored from DB on startup
CHAT_QUEUES: dict[int, deque[str]] = defaultdict(deque)  # chat_id -> deque[order_id]
CHAT_BUSY: dict[int, bool] = defaultdict(bool)


# =======================
# Models
# =======================
@dataclass
class Order:
    order_id: str
    chat_id: int
    requester_id: int
    requester_name: str
    target_id: int
    target_name: str
    drink_code: str
    drink_title: str
    created_ts: int
    status: str  # draft | awaiting_payment | accepted | preparing | done | cancelled
    pay_required: int
    invoice_payload: str | None


# =======================
# Helpers
# =======================
def mention_html(user_id: int, name: str) -> str:
    return f'<a href="tg://user?id={user_id}">{html.escape(name)}</a>'


async def safe_cb_answer(cb: CallbackQuery, text: str = "", show_alert: bool = False):
    try:
        await cb.answer(text, show_alert=show_alert)
    except TelegramBadRequest as e:
        s = str(e)
        if "query is too old" in s or "response timeout expired" in s or "query ID is invalid" in s:
            return
        raise


# =======================
# DB init & helpers
# =======================
ACTIVE_STATUSES = ("draft", "awaiting_payment", "accepted", "preparing")


async def init_db():
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("""
        CREATE TABLE IF NOT EXISTS users (
            user_id INTEGER PRIMARY KEY,
            last_free_ts INTEGER NOT NULL DEFAULT 0
        )""")

        await db.execute("""
        CREATE TABLE IF NOT EXISTS orders (
            order_id TEXT PRIMARY KEY,
            chat_id INTEGER NOT NULL,
            requester_id INTEGER NOT NULL,
            requester_name TEXT NOT NULL,
            target_id INTEGER NOT NULL,
            target_name TEXT NOT NULL,
            drink_code TEXT NOT NULL,
            drink_title TEXT NOT NULL,
            created_ts INTEGER NOT NULL,
            status TEXT NOT NULL,
            pay_required INTEGER NOT NULL,
            invoice_payload TEXT
        )""")

        # session for deep-link menu: token -> chat/target
        await db.execute("""
        CREATE TABLE IF NOT EXISTS sessions (
            token TEXT PRIMARY KEY,
            chat_id INTEGER NOT NULL,
            requester_id INTEGER NOT NULL,
            requester_name TEXT NOT NULL,
            target_id INTEGER NOT NULL,
            target_name TEXT NOT NULL,
            created_ts INTEGER NOT NULL
        )""")

        # one DM status message per (chat_id, requester_id)
        await db.execute("""
        CREATE TABLE IF NOT EXISTS dm_status_messages (
            chat_id INTEGER NOT NULL,
            requester_id INTEGER NOT NULL,
            message_id INTEGER NOT NULL,
            PRIMARY KEY(chat_id, requester_id)
        )""")

        # one queue message per group chat
        await db.execute("""
        CREATE TABLE IF NOT EXISTS chat_queue_messages (
            chat_id INTEGER PRIMARY KEY,
            message_id INTEGER NOT NULL
        )""")

        await db.execute("CREATE INDEX IF NOT EXISTS idx_orders_chat_status ON orders(chat_id, status)")
        await db.execute("CREATE INDEX IF NOT EXISTS idx_orders_req_chat_status ON orders(requester_id, chat_id, status)")
        await db.execute("CREATE INDEX IF NOT EXISTS idx_orders_payload ON orders(invoice_payload)")
        await db.execute("CREATE INDEX IF NOT EXISTS idx_sessions_req_chat ON sessions(requester_id, chat_id)")
        await db.commit()


async def get_last_free(user_id: int) -> int:
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute("SELECT last_free_ts FROM users WHERE user_id=?", (user_id,))
        r = await cur.fetchone()
        return int(r[0]) if r else 0


async def set_last_free(user_id: int, ts: int):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "INSERT INTO users(user_id,last_free_ts) VALUES(?,?) "
            "ON CONFLICT(user_id) DO UPDATE SET last_free_ts=excluded.last_free_ts",
            (user_id, ts),
        )
        await db.commit()


async def save_order(o: Order):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("""
        INSERT INTO orders(order_id, chat_id, requester_id, requester_name, target_id, target_name,
                          drink_code, drink_title, created_ts, status, pay_required, invoice_payload)
        VALUES(?,?,?,?,?,?,?,?,?,?,?,?)
        """, (
            o.order_id, o.chat_id, o.requester_id, o.requester_name, o.target_id, o.target_name,
            o.drink_code, o.drink_title, o.created_ts, o.status, o.pay_required, o.invoice_payload
        ))
        await db.commit()


async def get_order(order_id: str) -> Order | None:
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute("""
        SELECT order_id, chat_id, requester_id, requester_name, target_id, target_name,
               drink_code, drink_title, created_ts, status, pay_required, invoice_payload
        FROM orders WHERE order_id=?
        """, (order_id,))
        r = await cur.fetchone()
        return Order(*r) if r else None


async def set_order_status(order_id: str, status: str):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("UPDATE orders SET status=? WHERE order_id=?", (status, order_id))
        await db.commit()


async def set_order_drink(order_id: str, code: str, title: str):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("UPDATE orders SET drink_code=?, drink_title=? WHERE order_id=?", (code, title, order_id))
        await db.commit()


async def set_order_payment(order_id: str, status: str, pay_required: int, payload: str | None):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "UPDATE orders SET status=?, pay_required=?, invoice_payload=? WHERE order_id=?",
            (status, pay_required, payload, order_id),
        )
        await db.commit()


async def get_order_by_payload(payload: str) -> Order | None:
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute("""
        SELECT order_id, chat_id, requester_id, requester_name, target_id, target_name,
               drink_code, drink_title, created_ts, status, pay_required, invoice_payload
        FROM orders WHERE invoice_payload=?
        """, (payload,))
        r = await cur.fetchone()
        return Order(*r) if r else None


async def get_active_order(requester_id: int, chat_id: int) -> Order | None:
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute(
            f"""
            SELECT order_id, chat_id, requester_id, requester_name, target_id, target_name,
                   drink_code, drink_title, created_ts, status, pay_required, invoice_payload
            FROM orders
            WHERE requester_id=? AND chat_id=? AND status IN ({",".join(["?"]*len(ACTIVE_STATUSES))})
            ORDER BY created_ts DESC
            LIMIT 1
            """,
            (requester_id, chat_id, *ACTIVE_STATUSES),
        )
        r = await cur.fetchone()
        return Order(*r) if r else None


# Sessions (deep-link)
async def save_session(token: str, chat_id: int, requester_id: int, requester_name: str, target_id: int, target_name: str):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("""
        INSERT INTO sessions(token, chat_id, requester_id, requester_name, target_id, target_name, created_ts)
        VALUES(?,?,?,?,?,?,?)
        """, (token, chat_id, requester_id, requester_name, target_id, target_name, int(time.time())))
        await db.commit()


async def get_session(token: str):
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute("""
        SELECT token, chat_id, requester_id, requester_name, target_id, target_name, created_ts
        FROM sessions WHERE token=?
        """, (token,))
        return await cur.fetchone()


async def delete_session(token: str):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("DELETE FROM sessions WHERE token=?", (token,))
        await db.commit()


# DM status message id per (chat_id, requester_id)
async def get_dm_mid(chat_id: int, requester_id: int) -> int | None:
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute(
            "SELECT message_id FROM dm_status_messages WHERE chat_id=? AND requester_id=?",
            (chat_id, requester_id),
        )
        r = await cur.fetchone()
        return int(r[0]) if r else None


async def set_dm_mid(chat_id: int, requester_id: int, message_id: int):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("""
        INSERT INTO dm_status_messages(chat_id, requester_id, message_id)
        VALUES(?,?,?)
        ON CONFLICT(chat_id, requester_id) DO UPDATE SET message_id=excluded.message_id
        """, (chat_id, requester_id, message_id))
        await db.commit()


async def upsert_dm_status(bot: Bot, chat_id: int, requester_id: int, text: str, reply_markup=None):
    mid = await get_dm_mid(chat_id, requester_id)
    if mid:
        try:
            await bot.edit_message_text(
                chat_id=requester_id,
                message_id=mid,
                text=text,
                parse_mode="HTML",
                reply_markup=reply_markup,
                disable_web_page_preview=True,
            )
            return
        except TelegramBadRequest:
            pass

    msg = await bot.send_message(
        requester_id,
        text,
        parse_mode="HTML",
        reply_markup=reply_markup,
        disable_web_page_preview=True,
    )
    await set_dm_mid(chat_id, requester_id, msg.message_id)


# Queue message id per group chat
async def get_queue_mid(chat_id: int) -> int | None:
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute("SELECT message_id FROM chat_queue_messages WHERE chat_id=?", (chat_id,))
        r = await cur.fetchone()
        return int(r[0]) if r else None


async def set_queue_mid(chat_id: int, message_id: int):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("""
        INSERT INTO chat_queue_messages(chat_id, message_id)
        VALUES(?,?)
        ON CONFLICT(chat_id) DO UPDATE SET message_id=excluded.message_id
        """, (chat_id, message_id))
        await db.commit()


# =======================
# UI: keyboards
# =======================
def open_bot_keyboard(bot_username: str, token: str) -> InlineKeyboardMarkup:
    url = f"https://t.me/{bot_username}?start={token}"
    return InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="☕️ Открыть меню в личке", url=url)]])


def dm_drinks_keyboard(token: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text=title, callback_data=f"dm_d|{token}|{code}")]
        for title, code in get_drinks()
    ])


def dm_cancel_keyboard(chat_id: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="❌ Отменить заказ", callback_data=f"dm_cancel|{chat_id}")]
    ])


def dm_confirm_cancel_keyboard(chat_id: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="✅ Да, отменить", callback_data=f"dm_cancel_yes|{chat_id}")],
        [InlineKeyboardButton(text="↩️ Нет", callback_data=f"dm_cancel_no|{chat_id}")],
    ])


def dm_pay_keyboard(invoice_link: str, chat_id: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text=f"Оплатить {get_star_price()}⭐", url=invoice_link)],
        [InlineKeyboardButton(text="❌ Отменить", callback_data=f"dm_cancel|{chat_id}")],
    ])


# =======================
# Render texts
# =======================
def dm_text(o: Order, extra: str | None = None) -> str:
    target = mention_html(o.target_id, o.target_name)
    drink = html.escape(o.drink_title or "—")
    st = html.escape(o.status)
    base = (
        f"☕️ <b>Бариста</b>\n"
        f"Чат: <code>{o.chat_id}</code>\n"
        f"Для: {target}\n"
        f"Напиток: <b>{drink}</b>\n"
        f"Статус: <i>{st}</i>"
    )
    if extra:
        base += f"\n\n{extra}"
    return base


async def render_queue_text(chat_id: int, footer: str | None = None) -> str:
    async with aiosqlite.connect(DB_PATH) as db:
        cur_p = await db.execute("""
            SELECT drink_title, target_id, target_name
            FROM orders
            WHERE chat_id=? AND status='preparing'
            ORDER BY created_ts ASC
            LIMIT 1
        """, (chat_id,))
        prep = await cur_p.fetchone()

        cur_q = await db.execute("""
            SELECT requester_id, requester_name, drink_title, target_id, target_name
            FROM orders
            WHERE chat_id=? AND status='accepted'
            ORDER BY created_ts ASC
            LIMIT 12
        """, (chat_id,))
        rows = await cur_q.fetchall()

    lines = ["🧾 <b>Очередь Баристы</b>"]
    if prep:
        d, tid, tname = prep
        lines.append(f"☕️ Сейчас готовится: <b>{html.escape(d)}</b> для {mention_html(tid, tname)}")
    else:
        lines.append("☕️ Сейчас: ничего не готовится")

    if rows:
        lines.append("\n<b>Следующие:</b>")
        for i, (rid, rname, d, tid, tname) in enumerate(rows, start=1):
            lines.append(f"{i}. {mention_html(rid, rname)} → <b>{html.escape(d)}</b> для {mention_html(tid, tname)}")
    else:
        lines.append("\nОчередь пуста ✅")

    if footer:
        lines.append("\n" + footer)

    return "\n".join(lines)


async def upsert_queue_message(bot: Bot, chat_id: int, footer: str | None = None):
    text = await render_queue_text(chat_id, footer=footer)
    mid = await get_queue_mid(chat_id)
    if mid:
        try:
            await bot.edit_message_text(chat_id=chat_id, message_id=mid, text=text, parse_mode="HTML")
            return
        except TelegramBadRequest:
            pass
    msg = await bot.send_message(chat_id, text, parse_mode="HTML")
    await set_queue_mid(chat_id, msg.message_id)


# =======================
# Queue runtime + restore
# =======================
def queue_append(chat_id: int, order_id: str):
    CHAT_QUEUES[chat_id].append(order_id)


def queue_remove(chat_id: int, order_id: str) -> bool:
    q = CHAT_QUEUES.get(chat_id)
    if not q:
        return False
    removed = False
    new_q = deque()
    while q:
        oid = q.popleft()
        if oid == order_id and not removed:
            removed = True
            continue
        new_q.append(oid)
    CHAT_QUEUES[chat_id] = new_q
    return removed


async def restore_queue_runtime(bot: Bot):
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute("SELECT DISTINCT chat_id FROM orders WHERE status IN ('preparing','accepted')")
        chats = await cur.fetchall()

    for (chat_id,) in chats:
        async with aiosqlite.connect(DB_PATH) as db:
            cur = await db.execute("""
                SELECT order_id
                FROM orders
                WHERE chat_id=? AND status IN ('preparing','accepted')
                ORDER BY CASE status WHEN 'preparing' THEN 0 ELSE 1 END, created_ts ASC
            """, (chat_id,))
            ids = [r[0] for r in await cur.fetchall()]

        CHAT_QUEUES[chat_id].clear()
        for oid in ids:
            CHAT_QUEUES[chat_id].append(oid)

        CHAT_BUSY[chat_id] = False
        asyncio.create_task(process_queue(chat_id, bot))
        await upsert_queue_message(bot, chat_id)


async def get_queue_position_db(chat_id: int, order_id: str) -> int | None:
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute("""
            SELECT order_id FROM orders
            WHERE chat_id=? AND status='accepted'
            ORDER BY created_ts ASC
        """, (chat_id,))
        ids = [r[0] for r in await cur.fetchall()]
    if order_id in ids:
        return ids.index(order_id) + 1
    return None


async def process_queue(chat_id: int, bot: Bot):
    if CHAT_BUSY[chat_id]:
        return
    CHAT_BUSY[chat_id] = True
    try:
        q = CHAT_QUEUES[chat_id]
        while q:
            oid = q[0]
            o = await get_order(oid)
            if not o or o.status == "cancelled":
                q.popleft()
                await upsert_queue_message(bot, chat_id)
                continue

            # mark preparing
            await set_order_status(o.order_id, "preparing")
            o.status = "preparing"

            footer = f"☕️ Начинаю готовить <b>{html.escape(o.drink_title)}</b> для {mention_html(o.target_id, o.target_name)}."
            await upsert_queue_message(bot, chat_id, footer=footer)

            # DM status
            await upsert_dm_status(
                bot,
                chat_id=o.chat_id,
                requester_id=o.requester_id,
                text=dm_text(o, extra="☕️ Готовлю…"),
                reply_markup=None,
            )

            await asyncio.sleep(brew_seconds(o.drink_code))

            o2 = await get_order(oid)
            if not o2 or o2.status == "cancelled":
                q.popleft()
                await upsert_queue_message(bot, chat_id)
                continue

            await set_order_status(o2.order_id, "done")
            o2.status = "done"

            # NEW message in group: done
            await bot.send_message(
                chat_id,
                f"✅ {mention_html(o2.target_id, o2.target_name)}, ваш <b>{html.escape(o2.drink_title)}</b> готов! Приятного ☕️",
                parse_mode="HTML",
            )

            # update queue (no footer)
            q.popleft()
            await upsert_queue_message(bot, chat_id)

            # DM status
            await upsert_dm_status(
                bot,
                chat_id=o2.chat_id,
                requester_id=o2.requester_id,
                text=dm_text(o2, extra="✅ Готово!"),
                reply_markup=None,
            )

    finally:
        CHAT_BUSY[chat_id] = False


# =======================
# Cleanup old drafts
# =======================
async def cleanup_old_drafts_forever():
    ttl = int(CONFIG["draft_ttl_sec"])
    interval = int(CONFIG["draft_cleanup_interval_sec"])
    while True:
        try:
            cutoff = int(time.time()) - ttl
            async with aiosqlite.connect(DB_PATH) as db:
                await db.execute("UPDATE orders SET status='cancelled' WHERE status='draft' AND created_ts < ?", (cutoff,))
                await db.commit()
        except Exception:
            pass
        await asyncio.sleep(interval)


# =======================
# Cancel logic
# =======================
async def cancel_order(bot: Bot, o: Order):
    if o.status in ("preparing", "done"):
        await upsert_dm_status(bot, o.chat_id, o.requester_id, dm_text(o, extra="Нельзя отменить: уже готовится/готово ✅"))
        return

    await set_order_status(o.order_id, "cancelled")
    if o.status == "accepted":
        queue_remove(o.chat_id, o.order_id)
        await upsert_queue_message(bot, o.chat_id)

    o.status = "cancelled"
    await upsert_dm_status(bot, o.chat_id, o.requester_id, dm_text(o, extra="❌ Заказ отменён."), reply_markup=None)


# =======================
# Router
# =======================
router = Router()


@router.message(CommandStart())
async def cmd_start(message: Message):
    # /start <token> opens menu in DM
    args = message.text.split(maxsplit=1)
    if len(args) == 2:
        token = args[1].strip()
        s = await get_session(token)
        if not s:
            await message.answer("Ссылка устарела. Вернись в группу и вызови /barista ещё раз.")
            return

        _token, chat_id, requester_id, requester_name, target_id, target_name, _ts = s
        if message.from_user.id != requester_id:
            await message.answer("Эта ссылка не для тебя 🙂 Вызови /barista в группе сам.")
            return

        await message.answer(
            f"Меню заказа для чата <code>{chat_id}</code>\n"
            f"Для: {mention_html(target_id, target_name)}\n\n"
            f"Выбери напиток:",
            parse_mode="HTML",
            reply_markup=dm_drinks_keyboard(token),
        )
        return

    await message.answer("Привет! В группе вызывай /barista, а меню я пришлю сюда ☕️")


@router.message(Command("barista", "coffee"))
async def cmd_barista_group(message: Message, bot: Bot):
    if not message.from_user:
        return

    chat_id = message.chat.id
    requester = message.from_user
    requester_id = requester.id
    requester_name = requester.full_name

    # one active order per user in this chat
    active = await get_active_order(requester_id, chat_id)
    if active:
        await message.reply("У тебя уже есть активный заказ. Проверь личку с ботом ☕️")
        await upsert_queue_message(bot, chat_id)
        return

    # target: reply -> replied user, else requester
    if message.reply_to_message and message.reply_to_message.from_user:
        target = message.reply_to_message.from_user
    else:
        target = requester

    token = uuid.uuid4().hex[:20]
    await save_session(token, chat_id, requester_id, requester_name, target.id, target.full_name)

    me = await bot.get_me()

    # Update queue table (single message per chat)
    await upsert_queue_message(bot, chat_id)

    # Try DM the user (works only if user started bot before)
    try:
        await bot.send_message(
            requester_id,
            f"Открываю меню заказа для чата <code>{chat_id}</code>\n"
            f"Для: {mention_html(target.id, target.full_name)}\n\n"
            f"Нажми кнопку:",
            parse_mode="HTML",
            reply_markup=open_bot_keyboard(me.username, token),
        )
        await message.reply("Меню отправил в личку ☕️")
    except TelegramForbiddenError:
        await message.reply(
            "Чтобы я мог отправить меню в личку — открой бота по кнопке и нажми Start.",
            reply_markup=open_bot_keyboard(me.username, token),
        )


@router.callback_query(F.data.startswith("dm_d|"))
async def dm_choose_drink(cb: CallbackQuery, bot: Bot):
    if not cb.from_user:
        return

    now_f = time.time()
    last = LAST_CLICK_TS[cb.from_user.id]
    if now_f - last < float(CONFIG["click_cooldown_sec"]):
        await safe_cb_answer(cb, "Не так быстро 🙂", show_alert=False)
        return
    LAST_CLICK_TS[cb.from_user.id] = now_f

    _, token, code = cb.data.split("|", 2)
    s = await get_session(token)
    if not s:
        await safe_cb_answer(cb, "Сессия устарела. Вызови /barista в группе заново.", show_alert=True)
        return

    _token, chat_id, requester_id, requester_name, target_id, target_name, _ts = s
    if cb.from_user.id != requester_id:
        await safe_cb_answer(cb, "Это меню не твоё 🙂", show_alert=True)
        return

    title = drink_title(code)
    if not title:
        await safe_cb_answer(cb, "Не знаю такой напиток.", show_alert=True)
        return

    await safe_cb_answer(cb)

    # create draft order with selected drink
    o = Order(
        order_id=uuid.uuid4().hex,
        chat_id=chat_id,
        requester_id=requester_id,
        requester_name=requester_name,
        target_id=target_id,
        target_name=target_name,
        drink_code=code,
        drink_title=title,
        created_ts=int(time.time()),
        status="draft",
        pay_required=0,
        invoice_payload=None,
    )
    await save_order(o)
    await delete_session(token)

    # free check
    now = int(time.time())
    last_free = await get_last_free(requester_id)
    free_available = (target_id == requester_id) and (now - last_free >= int(CONFIG["free_cooldown_sec"]))

    if free_available:
        await set_last_free(requester_id, now)
        await set_order_payment(o.order_id, status="accepted", pay_required=0, payload=None)
        o.status = "accepted"

        queue_append(chat_id, o.order_id)
        asyncio.create_task(process_queue(chat_id, bot))
        await upsert_queue_message(bot, chat_id)

        pos = await get_queue_position_db(chat_id, o.order_id)
        await upsert_dm_status(
            bot, chat_id, requester_id,
            dm_text(o, extra=f"✅ Принято бесплатно. Позиция в очереди: <b>{pos}</b>."),
            reply_markup=dm_cancel_keyboard(chat_id),
        )
        return

    # paid
    payload = f"barista:{o.order_id}"
    star_price = get_star_price()
    prices = [LabeledPrice(label=o.drink_title, amount=star_price)]
    try:
        invoice_link = await bot.create_invoice_link(
            title=f"Кофе: {o.drink_title}",
            description="Оплата заказа кофе у Баристы",
            payload=payload,
            currency="XTR",
            prices=prices,
            provider_token="",
        )
    except TelegramBadRequest:
        await upsert_dm_status(
            bot, chat_id, requester_id,
            dm_text(o, extra="Не удалось создать оплату ⭐. Проверь star_price в config.json (>=1)."),
            reply_markup=dm_cancel_keyboard(chat_id),
        )
        return

    await set_order_payment(o.order_id, status="awaiting_payment", pay_required=1, payload=payload)
    o.status = "awaiting_payment"
    o.pay_required = 1
    o.invoice_payload = payload

    reason = "заказ для другого" if target_id != requester_id else "бесплатный лимит — 1 раз в час"
    await upsert_dm_status(
        bot, chat_id, requester_id,
        dm_text(o, extra=f"Нужна оплата <b>{star_price}⭐</b> ({html.escape(reason)})."),
        reply_markup=dm_pay_keyboard(invoice_link, chat_id),
    )


@router.pre_checkout_query()
async def on_pre_checkout_query(pcq: PreCheckoutQuery, bot: Bot):
    o = await get_order_by_payload(pcq.invoice_payload)
    if not o or o.status != "awaiting_payment":
        await bot.answer_pre_checkout_query(pcq.id, ok=False, error_message="Заказ устарел или уже не ждёт оплату.")
        return
    await bot.answer_pre_checkout_query(pcq.id, ok=True)


@router.message(F.successful_payment)
async def on_successful_payment(message: Message, bot: Bot):
    sp = message.successful_payment
    if not sp:
        return

    o = await get_order_by_payload(sp.invoice_payload)
    if not o:
        return

    if o.status == "cancelled":
        await upsert_dm_status(bot, o.chat_id, o.requester_id, dm_text(o, extra="Платёж пришёл, но заказ отменён."))
        return

    await set_order_status(o.order_id, "accepted")
    o.status = "accepted"

    queue_append(o.chat_id, o.order_id)
    asyncio.create_task(process_queue(o.chat_id, bot))
    await upsert_queue_message(bot, o.chat_id)

    pos = await get_queue_position_db(o.chat_id, o.order_id)
    await upsert_dm_status(
        bot, o.chat_id, o.requester_id,
        dm_text(o, extra=f"✅ Оплата получена. Позиция в очереди: <b>{pos}</b>."),
        reply_markup=dm_cancel_keyboard(o.chat_id),
    )


@router.message(Command("cancel"))
async def dm_cancel_cmd(message: Message, bot: Bot):
    """
    /cancel в личке.
    Если пользователь в нескольких чатах — /cancel <chat_id>
    """
    if not message.from_user:
        return

    parts = message.text.split(maxsplit=1)
    chat_id = None
    if len(parts) == 2:
        try:
            chat_id = int(parts[1])
        except ValueError:
            chat_id = None

    if chat_id is None:
        # find chats with active orders
        async with aiosqlite.connect(DB_PATH) as db:
            cur = await db.execute(
                f"""
                SELECT DISTINCT chat_id
                FROM orders
                WHERE requester_id=? AND status IN ({",".join(["?"]*len(ACTIVE_STATUSES))})
                """,
                (message.from_user.id, *ACTIVE_STATUSES),
            )
            chats = [r[0] for r in await cur.fetchall()]
        if len(chats) == 0:
            await message.answer("У тебя нет активных заказов.")
            return
        if len(chats) > 1:
            await message.answer("У тебя активные заказы в нескольких чатах. Используй: /cancel <chat_id>")
            return
        chat_id = chats[0]

    o = await get_active_order(message.from_user.id, chat_id)
    if not o:
        await message.answer("Нет активного заказа в этом чате.")
        return

    if o.status == "accepted":
        pos = await get_queue_position_db(chat_id, o.order_id)
        if pos == 1:
            await upsert_dm_status(
                bot, chat_id, o.requester_id,
                dm_text(o, extra="⚠️ Ты следующий в очереди. Точно отменить?"),
                reply_markup=dm_confirm_cancel_keyboard(chat_id),
            )
            return

    await cancel_order(bot, o)


@router.callback_query(F.data.startswith("dm_cancel|"))
async def dm_cancel_button(cb: CallbackQuery, bot: Bot):
    if not cb.from_user:
        return

    _, chat_id_s = cb.data.split("|", 1)
    try:
        chat_id = int(chat_id_s)
    except ValueError:
        await safe_cb_answer(cb, "Ошибка.", show_alert=True)
        return

    o = await get_active_order(cb.from_user.id, chat_id)
    if not o:
        await safe_cb_answer(cb, "Нет активного заказа.", show_alert=False)
        return

    if o.status == "accepted":
        pos = await get_queue_position_db(chat_id, o.order_id)
        if pos == 1:
            await safe_cb_answer(cb)
            await upsert_dm_status(
                bot, chat_id, o.requester_id,
                dm_text(o, extra="⚠️ Ты следующий в очереди. Точно отменить?"),
                reply_markup=dm_confirm_cancel_keyboard(chat_id),
            )
            return

    await safe_cb_answer(cb)
    await cancel_order(bot, o)


@router.callback_query(F.data.startswith("dm_cancel_yes|"))
async def dm_cancel_yes(cb: CallbackQuery, bot: Bot):
    if not cb.from_user:
        return
    _, chat_id_s = cb.data.split("|", 1)
    chat_id = int(chat_id_s)

    o = await get_active_order(cb.from_user.id, chat_id)
    await safe_cb_answer(cb)
    if not o:
        return
    await cancel_order(bot, o)


@router.callback_query(F.data.startswith("dm_cancel_no|"))
async def dm_cancel_no(cb: CallbackQuery, bot: Bot):
    if not cb.from_user:
        return
    _, chat_id_s = cb.data.split("|", 1)
    chat_id = int(chat_id_s)
    o = await get_active_order(cb.from_user.id, chat_id)
    await safe_cb_answer(cb)
    if not o:
        return

    # revert UI
    if o.status == "accepted":
        pos = await get_queue_position_db(chat_id, o.order_id)
        await upsert_dm_status(
            bot, chat_id, o.requester_id,
            dm_text(o, extra=f"Позиция в очереди: <b>{pos}</b>."),
            reply_markup=dm_cancel_keyboard(chat_id),
        )
    elif o.status == "awaiting_payment":
        payload = f"barista:{o.order_id}"
        star_price = get_star_price()
        prices = [LabeledPrice(label=o.drink_title, amount=star_price)]
        try:
            invoice_link = await bot.create_invoice_link(
                title=f"Кофе: {o.drink_title}",
                description="Оплата заказа кофе у Баристы",
                payload=payload,
                currency="XTR",
                prices=prices,
                provider_token="",
            )
            await upsert_dm_status(
                bot, chat_id, o.requester_id,
                dm_text(o, extra=f"Нужна оплата <b>{star_price}⭐</b>."),
                reply_markup=dm_pay_keyboard(invoice_link, chat_id),
            )
        except TelegramBadRequest:
            await upsert_dm_status(
                bot, chat_id, o.requester_id,
                dm_text(o, extra="Нужна оплата, но инвойс не создался."),
                reply_markup=dm_cancel_keyboard(chat_id),
            )
    else:
        await upsert_dm_status(bot, chat_id, o.requester_id, dm_text(o), reply_markup=None)


# =======================
# Main
# =======================
async def main():
    load_config()
    await init_db()

    bot = Bot(BOT_TOKEN)
    dp = Dispatcher()
    dp.include_router(router)

    # restore runtime queues and queue tables
    await restore_queue_runtime(bot)

    # cleanup drafts
    asyncio.create_task(cleanup_old_drafts_forever())

    await dp.start_polling(bot)


if __name__ == "__main__":
    asyncio.run(main())

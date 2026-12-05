"""
ClerkDesk — Telegram Business chat automation bot.

Run as a Render Background Worker (long polling).
Python 3.11+ recommended. Data is stored in SQLite at DB_PATH.

Important:
- Enable Business Mode / Secretary Mode for the bot in @BotFather.
- Connect the bot in Telegram Business settings and grant the required rights:
  can_reply, can_read_messages, can_delete_all_messages (for auto-delete).
- Set ADMIN_IDS to the Telegram numeric user ID(s) of the account owner/admins.
- Business chat commands are sent by the connected account owner in the relevant
  customer chat: .mute, .mute 10m, .unmute, .ban, .unban, .spam.
"""

from __future__ import annotations

import asyncio
import logging
import os
import re
import time
from collections import defaultdict, deque
from datetime import datetime, timezone
from typing import Optional

import aiosqlite
from aiogram import Bot, Dispatcher, F, Router
from aiogram.enums import ChatType
from aiogram.exceptions import TelegramAPIError
from aiogram.filters import Command, CommandStart
from aiogram.types import (
    BusinessConnection,
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Message,
)
from dotenv import load_dotenv

load_dotenv()

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
ADMIN_IDS = {
    int(value.strip())
    for value in os.getenv("ADMIN_IDS", "").split(",")
    if value.strip().isdigit()
}
DB_PATH = os.getenv("DB_PATH", "/var/data/clerkdesk.sqlite3")
OPENAI_API_KEY = os.getenv("OPENAI_API_KEY", "").strip()
TRANSCRIPTION_MODEL = os.getenv("TRANSCRIPTION_MODEL", "gpt-4o-mini-transcribe")
SPAM_WINDOW_SECONDS = int(os.getenv("SPAM_WINDOW_SECONDS", "10"))
SPAM_MAX_MESSAGES = int(os.getenv("SPAM_MAX_MESSAGES", "6"))
SPAM_DUPLICATE_LIMIT = int(os.getenv("SPAM_DUPLICATE_LIMIT", "3"))
SPAM_MUTE_MINUTES = int(os.getenv("SPAM_MUTE_MINUTES", "10"))
AUTO_DELETE_SPAM = os.getenv("AUTO_DELETE_SPAM", "true").lower() == "true"

if not BOT_TOKEN:
    raise RuntimeError("BOT_TOKEN is required. Add it to Render environment variables.")

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
log = logging.getLogger("clerkdesk")

router = Router()
dp = Dispatcher()
dp.include_router(router)

# In-memory rate window. The durable mute/ban state lives in SQLite.
message_windows: dict[tuple[str, int], deque[float]] = defaultdict(deque)
duplicate_windows: dict[tuple[str, int], deque[tuple[float, str]]] = defaultdict(deque)

db: Optional[aiosqlite.Connection] = None
openai_client = None


def utc_now() -> int:
    return int(time.time())


def is_admin(user_id: Optional[int]) -> bool:
    return bool(user_id and user_id in ADMIN_IDS)


def main_menu() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="⚙️ Автоответы", callback_data="menu:rules")],
        [InlineKeyboardButton(text="💬 Быстрые ответы", callback_data="menu:templates")],
        [InlineKeyboardButton(text="🛡 Антиспам и блокировки", callback_data="menu:security")],
        [InlineKeyboardButton(text="📊 Статистика", callback_data="menu:stats")],
        [InlineKeyboardButton(text="❔ Инструкция", callback_data="menu:help")],
    ])


def back_menu() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="⬅️ Главное меню", callback_data="menu:home")]
    ])


async def init_db() -> None:
    global db
    os.makedirs(os.path.dirname(DB_PATH) or ".", exist_ok=True)
    db = await aiosqlite.connect(DB_PATH)
    db.row_factory = aiosqlite.Row
    await db.execute("PRAGMA journal_mode=WAL")
    await db.execute("PRAGMA foreign_keys=ON")
    await db.executescript("""
    CREATE TABLE IF NOT EXISTS connections (
        connection_id TEXT PRIMARY KEY,
        owner_id INTEGER NOT NULL,
        is_enabled INTEGER NOT NULL DEFAULT 1,
        can_reply INTEGER NOT NULL DEFAULT 0,
        can_read_messages INTEGER NOT NULL DEFAULT 0,
        can_delete_all_messages INTEGER NOT NULL DEFAULT 0,
        updated_at INTEGER NOT NULL
    );
    CREATE TABLE IF NOT EXISTS chat_state (
        connection_id TEXT NOT NULL,
        chat_id INTEGER NOT NULL,
        status TEXT NOT NULL DEFAULT 'active',
        muted_until INTEGER,
        reason TEXT,
        updated_at INTEGER NOT NULL,
        PRIMARY KEY(connection_id, chat_id)
    );
    CREATE TABLE IF NOT EXISTS rules (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        owner_id INTEGER NOT NULL,
        match_type TEXT NOT NULL CHECK(match_type IN ('keyword','contains','exact')),
        phrase TEXT NOT NULL,
        response TEXT NOT NULL,
        enabled INTEGER NOT NULL DEFAULT 1,
        created_at INTEGER NOT NULL
    );
    CREATE TABLE IF NOT EXISTS templates (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        owner_id INTEGER NOT NULL,
        title TEXT NOT NULL,
        body TEXT NOT NULL,
        created_at INTEGER NOT NULL
    );
    CREATE TABLE IF NOT EXISTS counters (
        key TEXT PRIMARY KEY,
        value INTEGER NOT NULL DEFAULT 0
    );
    CREATE TABLE IF NOT EXISTS violations (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        connection_id TEXT NOT NULL,
        chat_id INTEGER NOT NULL,
        kind TEXT NOT NULL,
        details TEXT,
        created_at INTEGER NOT NULL
    );
    """)
    await db.commit()


async def db_execute(sql: str, params: tuple = ()) -> None:
    assert db is not None
    await db.execute(sql, params)
    await db.commit()


async def db_fetchone(sql: str, params: tuple = ()):
    assert db is not None
    async with db.execute(sql, params) as cur:
        return await cur.fetchone()


async def db_fetchall(sql: str, params: tuple = ()):
    assert db is not None
    async with db.execute(sql, params) as cur:
        return await cur.fetchall()


async def increment(key: str, amount: int = 1) -> None:
    await db_execute(
        """INSERT INTO counters(key,value) VALUES(?,?)
           ON CONFLICT(key) DO UPDATE SET value=value+excluded.value""",
        (key, amount),
    )


async def connection_rights(connection: BusinessConnection) -> None:
    rights = connection.rights
    await db_execute(
        """INSERT INTO connections
        (connection_id,owner_id,is_enabled,can_reply,can_read_messages,
         can_delete_all_messages,updated_at)
        VALUES(?,?,?,?,?,?,?)
        ON CONFLICT(connection_id) DO UPDATE SET
        owner_id=excluded.owner_id,is_enabled=excluded.is_enabled,
        can_reply=excluded.can_reply,can_read_messages=excluded.can_read_messages,
        can_delete_all_messages=excluded.can_delete_all_messages,
        updated_at=excluded.updated_at""",
        (
            connection.id,
            connection.user.id,
            int(connection.is_enabled),
            int(bool(rights and rights.can_reply)),
            int(bool(rights and rights.can_read_messages)),
            int(bool(rights and rights.can_delete_all_messages)),
            utc_now(),
        ),
    )
    log.info("Business connection updated: owner=%s enabled=%s rights=%s",
             connection.user.id, connection.is_enabled, rights)


async def get_connection(connection_id: str):
    return await db_fetchone(
        "SELECT * FROM connections WHERE connection_id=?", (connection_id,)
    )


async def get_chat_state(connection_id: str, chat_id: int):
    row = await db_fetchone(
        "SELECT * FROM chat_state WHERE connection_id=? AND chat_id=?",
        (connection_id, chat_id),
    )
    if row and row["status"] == "muted" and row["muted_until"]:
        if row["muted_until"] <= utc_now():
            await db_execute(
                "UPDATE chat_state SET status='active',muted_until=NULL,reason=NULL,updated_at=? "
                "WHERE connection_id=? AND chat_id=?",
                (utc_now(), connection_id, chat_id),
            )
            return None
    return row


async def set_chat_status(connection_id: str, chat_id: int, status: str,
                          duration_seconds: Optional[int] = None, reason: str = "") -> None:
    until = utc_now() + duration_seconds if duration_seconds else None
    await db_execute(
        """INSERT INTO chat_state(connection_id,chat_id,status,muted_until,reason,updated_at)
        VALUES(?,?,?,?,?,?)
        ON CONFLICT(connection_id,chat_id) DO UPDATE SET
        status=excluded.status,muted_until=excluded.muted_until,
        reason=excluded.reason,updated_at=excluded.updated_at""",
        (connection_id, chat_id, status, until, reason, utc_now()),
    )


def parse_duration(value: str) -> Optional[int]:
    match = re.fullmatch(r"(\d+)(s|m|h|d)", value.lower())
    if not match:
        return None
    number = int(match.group(1))
    multiplier = {"s": 1, "m": 60, "h": 3600, "d": 86400}[match.group(2)]
    seconds = number * multiplier
    return seconds if 1 <= seconds <= 30 * 86400 else None


async def business_send(bot: Bot, message: Message, text: str) -> None:
    if not message.business_connection_id:
        return
    await bot.send_message(
        chat_id=message.chat.id,
        text=text,
        business_connection_id=message.business_connection_id,
    )


async def business_delete(bot: Bot, message: Message) -> bool:
    if not message.business_connection_id:
        return False
    connection = await get_connection(message.business_connection_id)
    if not connection or not connection["can_delete_all_messages"]:
        return False
    try:
        await bot.delete_business_messages(
            business_connection_id=message.business_connection_id,
            message_ids=[message.message_id],
        )
        return True
    except TelegramAPIError as exc:
        log.warning("Could not delete business message %s: %s", message.message_id, exc)
        return False


async def notify_admins(bot: Bot, text: str) -> None:
    for admin_id in ADMIN_IDS:
        try:
            await bot.send_message(admin_id, text)
        except TelegramAPIError:
            log.warning("Could not notify admin %s. The admin may need to press /start.", admin_id)


async def owner_notice(bot: Bot, owner_id: int, text: str) -> None:
    """Send command feedback privately, never into the customer's business chat."""
    try:
        await bot.send_message(owner_id, text)
    except TelegramAPIError:
        log.warning("Could not send private notice to owner %s; ask them to /start the bot.", owner_id)


async def handle_owner_command(bot: Bot, message: Message, owner_id: int) -> bool:
    """Handle commands typed by the connected account owner inside a managed chat."""
    text = (message.text or "").strip()
    if not text.startswith(".") or message.from_user is None:
        return False
    if message.from_user.id != owner_id or not is_admin(owner_id):
        return False

    parts = text.split()
    command = parts[0].lower()
    connection_id = message.business_connection_id
    chat_id = message.chat.id

    if command == ".mute":
        duration = parse_duration(parts[1]) if len(parts) > 1 else None
        if len(parts) > 1 and duration is None:
            await owner_notice(bot, owner_id, "Формат: .mute, .mute 10m, .mute 1h или .mute 1d")
            return True
        await set_chat_status(connection_id, chat_id, "muted", duration, "manual mute")
        await business_delete(bot, message)  # remove the owner's moderation command if permitted
        await owner_notice(bot, owner_id, f"🔇 Мут включён для чата {chat_id}." +
                           (f" Срок: {parts[1]}." if duration else " Без срока."))
        return True

    if command == ".unmute":
        await set_chat_status(connection_id, chat_id, "active")
        await business_delete(bot, message)
        await owner_notice(bot, owner_id, f"🔊 Мут снят для чата {chat_id}.")
        return True

    if command == ".ban":
        await set_chat_status(connection_id, chat_id, "banned", reason="manual ban")
        await business_delete(bot, message)
        await owner_notice(bot, owner_id, f"⛔ Автоматизация отключена для чата {chat_id}.")
        return True

    if command == ".unban":
        await set_chat_status(connection_id, chat_id, "active")
        await business_delete(bot, message)
        await owner_notice(bot, owner_id, f"✅ Блокировка снята для чата {chat_id}.")
        return True

    if command == ".spam":
        await set_chat_status(connection_id, chat_id, "banned", reason="marked as spam")
        await db_execute(
            "INSERT INTO violations(connection_id,chat_id,kind,details,created_at) VALUES(?,?,?,?,?)",
            (connection_id, chat_id, "manual_spam", "Marked by owner with .spam", utc_now()),
        )
        await increment("spam_marked")
        await business_delete(bot, message)
        await owner_notice(bot, owner_id, f"🚫 Чат {chat_id} отмечен как спам.")
        return True

    return False


async def detect_spam(message: Message) -> tuple[bool, str]:
    connection_id = message.business_connection_id or ""
    chat_id = message.chat.id
    key = (connection_id, chat_id)
    now = time.monotonic()
    window = message_windows[key]
    while window and now - window[0] > SPAM_WINDOW_SECONDS:
        window.popleft()
    window.append(now)

    text = (message.text or message.caption or "").strip().lower()
    duplicates = duplicate_windows[key]
    while duplicates and now - duplicates[0][0] > 60:
        duplicates.popleft()
    if text:
        duplicates.append((now, text[:500]))

    if len(window) > SPAM_MAX_MESSAGES:
        return True, f"more than {SPAM_MAX_MESSAGES} messages in {SPAM_WINDOW_SECONDS}s"
    if text and sum(1 for _, item in duplicates if item == text) >= SPAM_DUPLICATE_LIMIT:
        return True, "repeated identical message"
    if len(re.findall(r"https?://|t\.me/|www\.", text)) >= 3:
        return True, "multiple links in one message"
    return False, ""


async def transcribe_voice(bot: Bot, message: Message) -> Optional[str]:
    if not OPENAI_API_KEY or not message.voice:
        return None
    global openai_client
    if openai_client is None:
        from openai import AsyncOpenAI
        openai_client = AsyncOpenAI(api_key=OPENAI_API_KEY)

    import tempfile
    from pathlib import Path

    file = await bot.get_file(message.voice.file_id)
    suffix = ".ogg"
    with tempfile.NamedTemporaryFile(suffix=suffix, delete=False) as tmp:
        temp_path = tmp.name
    try:
        await bot.download_file(file.file_path, destination=temp_path)
        with open(temp_path, "rb") as audio:
            result = await openai_client.audio.transcriptions.create(
                model=TRANSCRIPTION_MODEL,
                file=audio,
            )
        return (result.text or "").strip()
    except Exception:
        log.exception("Voice transcription failed")
        return None
    finally:
        try:
            Path(temp_path).unlink(missing_ok=True)
        except OSError:
            pass


async def find_auto_reply(owner_id: int, text: str) -> Optional[str]:
    if not text:
        return None
    rules = await db_fetchall(
        "SELECT match_type,phrase,response FROM rules WHERE owner_id=? AND enabled=1 ORDER BY id DESC",
        (owner_id,),
    )
    normalized = text.casefold()
    for rule in rules:
        phrase = rule["phrase"].casefold()
        mode = rule["match_type"]
        if (mode == "exact" and normalized == phrase) or \
           (mode == "contains" and phrase in normalized) or \
           (mode == "keyword" and re.search(r"(?<!\w)" + re.escape(phrase) + r"(?!\w)", normalized)):
            return rule["response"]
    return None


async def process_business_message(bot: Bot, message: Message) -> None:
    if not message.business_connection_id or message.chat.type != ChatType.PRIVATE:
        return
    connection = await get_connection(message.business_connection_id)
    if not connection or not connection["is_enabled"]:
        return
    owner_id = int(connection["owner_id"])

    # Owner commands are typed in the target customer chat; no user ID is required.
    if await handle_owner_command(bot, message, owner_id):
        return

    # Ignore outgoing owner messages and messages from other bots.
    if message.from_user and (message.from_user.id == owner_id or message.from_user.is_bot):
        return

    state = await get_chat_state(message.business_connection_id, message.chat.id)
    if state and state["status"] in ("muted", "banned"):
        if AUTO_DELETE_SPAM:
            await business_delete(bot, message)
        await increment("blocked_messages")
        return

    is_spam, reason = await detect_spam(message)
    if is_spam:
        await db_execute(
            "INSERT INTO violations(connection_id,chat_id,kind,details,created_at) VALUES(?,?,?,?,?)",
            (message.business_connection_id, message.chat.id, "auto_spam", reason, utc_now()),
        )
        await set_chat_status(
            message.business_connection_id, message.chat.id, "muted",
            SPAM_MUTE_MINUTES * 60, "automatic anti-spam",
        )
        await increment("spam_detected")
        if AUTO_DELETE_SPAM:
            await business_delete(bot, message)
        await notify_admins(
            bot,
            f"🛡 ClerkDesk обнаружил спам\nЧат: {message.chat.id}\nПричина: {reason}\n"
            f"Автомут: {SPAM_MUTE_MINUTES} мин.",
        )
        return

    # Voice messages: transcribe and run the same text rules.
    incoming_text = message.text or message.caption or ""
    if message.voice:
        transcript = await transcribe_voice(bot, message)
        if transcript:
            await increment("voice_transcribed")
            await notify_admins(
                bot,
                f"🎙 Распознано голосовое из чата {message.chat.id}:\n{transcript[:3500]}",
            )
            incoming_text = transcript
        else:
            return

    response = await find_auto_reply(owner_id, incoming_text)
    if response:
        rights = await get_connection(message.business_connection_id)
        if rights and rights["can_reply"]:
            await bot.send_message(
                chat_id=message.chat.id,
                text=response,
                business_connection_id=message.business_connection_id,
            )
            await increment("auto_replies")
            return

    # No automatic reply configured. The message remains in the owner's Telegram chat.


@router.business_connection()
async def on_business_connection(connection: BusinessConnection) -> None:
    await connection_rights(connection)
    if not connection.is_enabled:
        log.info("Business connection disabled: %s", connection.id)


@router.business_message()
async def on_business_message(message: Message, bot: Bot) -> None:
    try:
        await process_business_message(bot, message)
    except Exception:
        log.exception("Failed to process business message")


@router.message(CommandStart())
async def start(message: Message) -> None:
    if not is_admin(message.from_user.id if message.from_user else None):
        await message.answer("ClerkDesk работает как подключаемый Telegram Business-бот.")
        return
    await message.answer(
        "👋 <b>ClerkDesk</b>\n\n"
        "Панель управления автоматизацией Telegram Business.\n"
        "Подключи меня в настройках Telegram Business, затем выдай необходимые права.",
        reply_markup=main_menu(),
        parse_mode="HTML",
    )


@router.message(Command("id"))
async def show_id(message: Message) -> None:
    if message.from_user:
        await message.answer(f"Твой Telegram ID: <code>{message.from_user.id}</code>", parse_mode="HTML")


@router.callback_query(F.data.startswith("menu:"))
async def menu_callback(call: CallbackQuery) -> None:
    if not call.from_user or not is_admin(call.from_user.id):
        await call.answer("Нет доступа", show_alert=True)
        return
    action = call.data.split(":", 1)[1]
    if action == "home":
        await call.message.edit_text("👋 <b>ClerkDesk</b>\nПанель управления.", reply_markup=main_menu(), parse_mode="HTML")
    elif action == "rules":
        rows = await db_fetchall("SELECT id,match_type,phrase,response FROM rules WHERE owner_id=? ORDER BY id DESC LIMIT 20", (call.from_user.id,))
        body = "\n".join(f"#{r['id']} [{r['match_type']}] {r['phrase']} → {r['response'][:60]}" for r in rows) or "Правил пока нет."
        body += "\n\nДобавить: /addrule keyword|contains|exact|фраза|ответ"
        await call.message.edit_text("⚙️ <b>Автоответы</b>\n\n" + body, reply_markup=back_menu(), parse_mode="HTML")
    elif action == "templates":
        rows = await db_fetchall("SELECT id,title,body FROM templates WHERE owner_id=? ORDER BY id DESC LIMIT 20", (call.from_user.id,))
        body = "\n".join(f"#{r['id']} {r['title']}: {r['body'][:70]}" for r in rows) or "Шаблонов пока нет."
        body += "\n\nДобавить: /addtemplate название|текст"
        await call.message.edit_text("💬 <b>Быстрые ответы</b>\n\n" + body, reply_markup=back_menu(), parse_mode="HTML")
    elif action == "security":
        rows = await db_fetchall("SELECT chat_id,status,muted_until,reason FROM chat_state WHERE status!='active' ORDER BY updated_at DESC LIMIT 30")
        body = "\n".join(
            f"Чат {r['chat_id']}: {r['status']}" +
            (f" до {datetime.fromtimestamp(r['muted_until'], timezone.utc).strftime('%d.%m %H:%M UTC')}" if r['muted_until'] else "") +
            (f" ({r['reason']})" if r['reason'] else "")
            for r in rows
        ) or "Активных блокировок нет."
        body += "\n\nКоманды в нужном бизнес-чате: .mute, .mute 10m, .unmute, .ban, .unban, .spam"
        await call.message.edit_text("🛡 <b>Защита</b>\n\n" + body, reply_markup=back_menu(), parse_mode="HTML")
    elif action == "stats":
        rows = await db_fetchall("SELECT key,value FROM counters ORDER BY key")
        body = "\n".join(f"{r['key']}: {r['value']}" for r in rows) or "Статистика пока пустая."
        await call.message.edit_text("📊 <b>Статистика</b>\n\n" + body, reply_markup=back_menu(), parse_mode="HTML")
    elif action == "help":
        await call.message.edit_text(
            "❔ <b>Инструкция</b>\n\n"
            "1. В @BotFather включи Business Mode / Secretary Mode.\n"
            "2. Подключи бота в Telegram → Настройки → Telegram Business → Чат-боты.\n"
            "3. Разреши доступ к нужным личным чатам.\n"
            "4. Выдай can_reply и can_read_messages. Для удаления входящих сообщений — can_delete_all_messages.\n\n"
            "<b>Команды в конкретном чате:</b>\n"
            ".mute — без срока; .mute 10m — на 10 минут; .unmute — снять мут;\n"
            ".ban — постоянная блокировка автоматизации; .unban — снять;\n"
            ".spam — отметить чат как спам.\n\n"
            "Бот не удаляет сообщения задним числом. Telegram ограничивает удаление сообщений сроком и правами.",
            reply_markup=back_menu(), parse_mode="HTML",
        )
    await call.answer()


@router.message(Command("addrule"))
async def add_rule(message: Message) -> None:
    if not message.from_user or not is_admin(message.from_user.id):
        return
    payload = (message.text or "").partition(" ")[2]
    parts = payload.split("|", 2)
    if len(parts) != 3 or parts[0].strip() not in {"keyword", "contains", "exact"}:
        await message.answer("Формат: /addrule keyword|contains|exact|фраза|ответ")
        return
    mode, phrase, response = (part.strip() for part in parts)
    if not phrase or not response:
        await message.answer("Фраза и ответ не должны быть пустыми.")
        return
    await db_execute(
        "INSERT INTO rules(owner_id,match_type,phrase,response,created_at) VALUES(?,?,?,?,?)",
        (message.from_user.id, mode, phrase, response, utc_now()),
    )
    await message.answer("✅ Правило добавлено.")


@router.message(Command("delrule"))
async def delete_rule(message: Message) -> None:
    if not message.from_user or not is_admin(message.from_user.id):
        return
    value = (message.text or "").partition(" ")[2].strip()
    if not value.isdigit():
        await message.answer("Формат: /delrule ID")
        return
    await db_execute("DELETE FROM rules WHERE id=? AND owner_id=?", (int(value), message.from_user.id))
    await message.answer("Правило удалено, если оно принадлежало тебе.")


@router.message(Command("addtemplate"))
async def add_template(message: Message) -> None:
    if not message.from_user or not is_admin(message.from_user.id):
        return
    parts = (message.text or "").partition(" ")[2].split("|", 1)
    if len(parts) != 2 or not all(p.strip() for p in parts):
        await message.answer("Формат: /addtemplate название|текст ответа")
        return
    await db_execute(
        "INSERT INTO templates(owner_id,title,body,created_at) VALUES(?,?,?,?)",
        (message.from_user.id, parts[0].strip(), parts[1].strip(), utc_now()),
    )
    await message.answer("✅ Шаблон сохранён.")


@router.message(Command("templates"))
async def list_templates(message: Message) -> None:
    if not message.from_user or not is_admin(message.from_user.id):
        return
    rows = await db_fetchall("SELECT id,title,body FROM templates WHERE owner_id=? ORDER BY id DESC", (message.from_user.id,))
    if not rows:
        await message.answer("Шаблонов пока нет. Добавить: /addtemplate название|текст")
        return
    await message.answer("\n\n".join(f"#{r['id']} — {r['title']}\n{r['body']}" for r in rows))


@router.message(Command("deltemplate"))
async def delete_template(message: Message) -> None:
    if not message.from_user or not is_admin(message.from_user.id):
        return
    value = (message.text or "").partition(" ")[2].strip()
    if not value.isdigit():
        await message.answer("Формат: /deltemplate ID")
        return
    await db_execute("DELETE FROM templates WHERE id=? AND owner_id=?", (int(value), message.from_user.id))
    await message.answer("Шаблон удалён, если он принадлежал тебе.")


async def main() -> None:
    await init_db()
    bot = Bot(BOT_TOKEN)
    me = await bot.get_me()
    log.info("Starting @%s", me.username)
    try:
        await dp.start_polling(
            bot,
            allowed_updates=[
                "message",
                "business_connection",
                "business_message",
                "edited_business_message",
                "deleted_business_messages",
                "callback_query",
            ],
            close_bot_session=True,
        )
    finally:
        if db:
            await db.close()


if __name__ == "__main__":
    asyncio.run(main())

import asyncio
import logging
import os
import re
import time
from collections import defaultdict, deque
from datetime import datetime, timedelta
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit
from zoneinfo import ZoneInfo

import asyncpg
from aiogram import Bot, Dispatcher, F
from aiohttp import web
from aiogram.filters import Command, CommandObject
from aiogram.types import (BusinessConnection, BusinessMessagesDeleted, CallbackQuery,
                           ChatPermissions, InlineKeyboardButton, InlineKeyboardMarkup, Message)
from dotenv import load_dotenv

load_dotenv()
bot = Bot(os.environ["BOT_TOKEN"])
dp = Dispatcher()
TZ = ZoneInfo(os.getenv("TZ_NAME", "Europe/Moscow"))
DATABASE_URL = os.environ["DATABASE_URL"]
pool = None
RETENTION = 30 * 86400  # архив 30 дней

SCHEMA = """
CREATE TABLE IF NOT EXISTS conns(id TEXT PRIMARY KEY, owner BIGINT, enabled INTEGER);
CREATE TABLE IF NOT EXISTS msgs(conn TEXT, chat BIGINT, mid BIGINT, uid BIGINT, name TEXT, text TEXT,
  ctype TEXT, fid TEXT, ts BIGINT, deleted INTEGER DEFAULT 0, PRIMARY KEY(conn, chat, mid));
CREATE INDEX IF NOT EXISTS msgs_ts ON msgs(ts);
CREATE TABLE IF NOT EXISTS rules(id BIGSERIAL PRIMARY KEY, scope BIGINT, kw TEXT, reply TEXT, h1 INTEGER, h2 INTEGER);
CREATE TABLE IF NOT EXISTS snips(scope BIGINT, name TEXT, text TEXT, PRIMARY KEY(scope, name));
CREATE TABLE IF NOT EXISTS lib(scope BIGINT, name TEXT, kind TEXT, fid TEXT, PRIMARY KEY(scope, name, kind));
CREATE TABLE IF NOT EXISTS warns(chat BIGINT, uid BIGINT, n INTEGER, PRIMARY KEY(chat, uid));
CREATE TABLE IF NOT EXISTS gset(chat BIGINT PRIMARY KEY, antilinks INTEGER DEFAULT 0, warns INTEGER DEFAULT 3,
  mute_min INTEGER DEFAULT 60, flood INTEGER DEFAULT 0);
CREATE TABLE IF NOT EXISTS posts(id BIGSERIAL PRIMARY KEY, owner BIGINT, target TEXT, text TEXT, ts BIGINT, sent INTEGER DEFAULT 0);
"""


def _pg(sql):
    n, out = 0, []
    for ch in sql:
        if ch == "?":
            n += 1
            out.append(f"${n}")
        else:
            out.append(ch)
    return "".join(out)


def _dsn(url):
    p = urlsplit(url)
    qs = [(k, v) for k, v in parse_qsl(p.query) if k != "channel_binding"]
    return urlunsplit(p._replace(query=urlencode(qs)))


async def init_db():
    global pool
    pool = await asyncpg.create_pool(_dsn(DATABASE_URL), min_size=1, max_size=5, statement_cache_size=0,
                                     max_inactive_connection_lifetime=60)
    async with pool.acquire() as c:
        await c.execute(SCHEMA)


async def q(sql, args=(), one=False):
    sql = _pg(sql)
    for attempt in (1, 2):
        try:
            async with pool.acquire() as c:
                if sql.lstrip()[:6].upper() == "SELECT":
                    return await (c.fetchrow(sql, *args) if one else c.fetch(sql, *args))
                if "RETURNING" in sql:
                    return await c.fetchval(sql, *args)
                await c.execute(sql, *args)
                return None
        except (OSError, asyncpg.PostgresConnectionError):
            if attempt == 2:
                raise
            await asyncio.sleep(1)


# ---------- общие хелперы ----------

def fid_of(m: Message):
    if m.photo:
        return m.photo[-1].file_id
    for a in ("video", "voice", "document", "animation", "video_note", "audio", "sticker"):
        o = getattr(m, a, None)
        if o:
            return o.file_id


async def resend(chat, ctype, fid, caption=None, **kw):
    fn = {"photo": bot.send_photo, "video": bot.send_video, "voice": bot.send_voice,
          "document": bot.send_document, "animation": bot.send_animation,
          "video_note": bot.send_video_note, "audio": bot.send_audio,
          "sticker": bot.send_sticker}[ctype]
    extra = {}
    if caption:
        if ctype in ("video_note", "sticker"):
            await bot.send_message(chat, caption, **kw)
        else:
            extra["caption"] = caption
    await fn(chat, fid, **extra, **kw)


def in_window(h1, h2):
    if h1 is None:
        return True
    h = datetime.now(TZ).hour
    return h1 <= h < h2 if h1 <= h2 else (h >= h1 or h < h2)


last_hit = {}


async def match_rule(scope, chat, text):
    t = (text or "").lower()
    for rid, kw, reply, h1, h2 in await q("SELECT id,kw,reply,h1,h2 FROM rules WHERE scope=?", (scope,)):
        if not (kw == "*" or kw in t) or not in_window(h1, h2):
            continue
        cooldown = 6 * 3600 if kw == "*" else 30
        if time.time() - last_hit.get((rid, chat), 0) < cooldown:
            continue
        last_hit[(rid, chat)] = time.time()
        return reply


_adm = {}


async def is_admin(chat, uid):
    k, v = (chat, uid), _adm.get((chat, uid))
    if v and time.time() - v[0] < 60:
        return v[1]
    try:
        ok = (await bot.get_chat_member(chat, uid)).status in ("administrator", "creator")
    except Exception:
        ok = False
    _adm[k] = (time.time(), ok)
    return ok


async def allowed(m: Message):
    return m.chat.type == "private" or await is_admin(m.chat.id, m.from_user.id)


# ---------- меню ----------

SECTIONS = {
    "rules": "Автоответы\n/rule слово | ответ | 22-8 — триггер (часы необязательны; слово * = любое сообщение, ответ раз в 6 ч на чат)\n/rules — список, /delrule № — удалить\nРаботает в личных чатах (Business) и в группах (в группе команды — только админы).",
    "snips": "Шаблоны\n/snip имя | текст — сохранить\n/snips — список, /delsnip имя — удалить\nВ любом личном чате (Business) напиши .s имя — твоё сообщение заменится шаблоном.",
    "arch": "Архив\n/archive — последние удалённые собеседниками сообщения (хранение 30 дней).\nБот также сам присылает уведомления об удалённых и изменённых сообщениях.",
    "lib": "Библиотека\nПришли боту голосовое или GIF с подписью /lib имя.\nВ личном чате напиши .voice имя или .gif имя — бот отправит файл от твоего имени.",
    "mod": "Модерация (в группе, бот — админ)\n/warn, /unwarn, /mute [мин], /unmute — ответом на сообщение\n/set antilinks 0|1 · /set warns 3 · /set mute 60 · /set flood 6",
    "post": "Постинг\n/post @канал | 2026-12-06 18:30 | текст — отложенный пост (бот — админ канала)\n/posts — очередь, /delpost № — отменить",
}


def kb():
    names = [("Автоответы", "rules"), ("Шаблоны", "snips"), ("Архив", "arch"),
             ("Библиотека", "lib"), ("Модерация", "mod"), ("Постинг", "post")]
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text=n, callback_data=f"h:{k}") for n, k in names[i:i + 2]] for i in range(0, 6, 2)])


@dp.message(Command("start", "help"), F.chat.type == "private")
async def c_start(m: Message):
    await m.answer("Подключение: Telegram → Настройки → Telegram для бизнеса → Чат-боты → выбери этого бота "
                   "(нужен Premium; дай права отвечать и удалять сообщения). Разделы:", reply_markup=kb())


@dp.callback_query(F.data.startswith("h:"))
async def cb_help(c: CallbackQuery):
    try:
        await c.message.edit_text(SECTIONS[c.data[2:]], reply_markup=kb())
    except Exception:
        pass
    await c.answer()


# ---------- Telegram Business ----------

async def owner_of(conn):
    r = await q("SELECT owner FROM conns WHERE id=?", (conn,), one=True)
    return r[0] if r else None


async def cache(m: Message):
    u = m.from_user
    ct = getattr(m.content_type, "value", str(m.content_type))
    await q("INSERT INTO msgs(conn,chat,mid,uid,name,text,ctype,fid,ts) VALUES(?,?,?,?,?,?,?,?,?) "
            "ON CONFLICT(conn,chat,mid) DO UPDATE SET uid=EXCLUDED.uid, name=EXCLUDED.name, text=EXCLUDED.text, "
            "ctype=EXCLUDED.ctype, fid=EXCLUDED.fid, ts=EXCLUDED.ts, deleted=0",
            (m.business_connection_id, m.chat.id, m.message_id, u.id if u else 0,
             u.full_name if u else "", m.text or m.caption, ct, fid_of(m), int(time.time())))


@dp.business_connection()
async def on_conn(c: BusinessConnection):
    await q("INSERT INTO conns VALUES(?,?,?) ON CONFLICT(id) DO UPDATE SET owner=EXCLUDED.owner, enabled=EXCLUDED.enabled", (c.id, c.user.id, int(c.is_enabled)))
    if c.is_enabled:
        try:
            await bot.send_message(c.user_chat_id, "Бизнес-подключение активно. /start — меню.")
        except Exception:
            pass


@dp.business_message()
async def on_bmsg(m: Message):
    owner = await owner_of(m.business_connection_id)
    await cache(m)
    if owner is None or not m.from_user:
        return
    if m.from_user.id == owner:
        await own_cmd(m, owner)
        return
    r = await match_rule(owner, m.chat.id, m.text or m.caption)
    if r:
        await bot.send_message(m.chat.id, r, business_connection_id=m.business_connection_id)


async def own_cmd(m: Message, owner: int):
    t = (m.text or "").strip()
    if not t.startswith("."):
        return
    cmd, _, arg = t[1:].partition(" ")
    cmd, arg, bc = cmd.lower(), arg.strip().lower(), m.business_connection_id
    if cmd == "s":
        r = await q("SELECT text FROM snips WHERE scope=? AND name=?", (owner, arg), one=True)
        if r:
            await bot.edit_message_text(r[0], business_connection_id=bc, chat_id=m.chat.id, message_id=m.message_id)
    elif cmd in ("voice", "gif"):
        kind = "voice" if cmd == "voice" else "animation"
        r = await q("SELECT fid FROM lib WHERE scope=? AND name=? AND kind=?", (owner, arg, kind), one=True)
        if r:
            await bot.delete_business_messages(bc, [m.message_id])
            await resend(m.chat.id, kind, r[0], business_connection_id=bc)


@dp.edited_business_message()
async def on_bedit(m: Message):
    owner = await owner_of(m.business_connection_id)
    old = await q("SELECT text FROM msgs WHERE conn=? AND chat=? AND mid=?",
                  (m.business_connection_id, m.chat.id, m.message_id), one=True)
    await cache(m)
    new = m.text or m.caption
    if owner and m.from_user and m.from_user.id != owner and old and old[0] != new:
        await bot.send_message(owner, f"✏️ {m.from_user.full_name} изменил(а) сообщение\n"
                                      f"Было: {old[0] or '—'}\nСтало: {new or '—'}")


@dp.deleted_business_messages()
async def on_bdel(d: BusinessMessagesDeleted):
    owner = await owner_of(d.business_connection_id)
    if owner is None:
        return
    for mid in d.message_ids:
        key = (d.business_connection_id, d.chat.id, mid)
        r = await q("SELECT uid,name,text,ctype,fid FROM msgs WHERE conn=? AND chat=? AND mid=?", key, one=True)
        if not r:
            continue
        await q("UPDATE msgs SET deleted=1 WHERE conn=? AND chat=? AND mid=?", key)
        uid, name, text, ctype, fid = r
        if uid == owner:
            continue
        head = f"🗑 {name} удалил(а) сообщение"
        if ctype == "text" or not fid:
            await bot.send_message(owner, f"{head}:\n{text or '[' + ctype + ']'}")
        else:
            await resend(owner, ctype, fid, f"{head}\n{text or ''}".strip())


# ---------- команды в личке с ботом и в группах: правила, шаблоны, библиотека ----------

@dp.message(Command("rule"))
async def c_rule(m: Message, command: CommandObject):
    if not await allowed(m):
        return
    p = [x.strip() for x in (command.args or "").split("|", 2)]
    if len(p) < 2 or not p[0] or not p[1]:
        return await m.reply("Формат: /rule слово | ответ | 22-8 (часы необязательны; * — любое сообщение)")
    h1 = h2 = None
    if len(p) > 2:
        mm = re.fullmatch(r"(\d{1,2})-(\d{1,2})", p[2])
        if mm:
            h1, h2 = int(mm[1]), int(mm[2])
    rid = await q("INSERT INTO rules(scope,kw,reply,h1,h2) VALUES(?,?,?,?,?) RETURNING id", (m.chat.id, p[0].lower(), p[1], h1, h2))
    await m.reply(f"Правило #{rid} добавлено.")


@dp.message(Command("rules"))
async def c_rules(m: Message):
    if not await allowed(m):
        return
    rows = await q("SELECT id,kw,reply,h1,h2 FROM rules WHERE scope=?", (m.chat.id,))
    await m.reply("\n".join(f"#{i} [{k}] → {r}" + (f" ({a}-{b} ч)" if a is not None else "")
                            for i, k, r, a, b in rows) or "Правил нет.")


@dp.message(Command("delrule"))
async def c_delrule(m: Message, command: CommandObject):
    if await allowed(m) and (command.args or "").isdigit():
        await q("DELETE FROM rules WHERE id=? AND scope=?", (int(command.args), m.chat.id))
        await m.reply("Удалено.")


@dp.message(Command("snip"), F.chat.type == "private")
async def c_snip(m: Message, command: CommandObject):
    p = [x.strip() for x in (command.args or "").split("|", 1)]
    if len(p) < 2 or not p[0] or not p[1]:
        return await m.reply("Формат: /snip имя | текст")
    await q("INSERT INTO snips VALUES(?,?,?) ON CONFLICT(scope,name) DO UPDATE SET text=EXCLUDED.text", (m.chat.id, p[0].lower(), p[1]))
    await m.reply(f"Шаблон «{p[0].lower()}» сохранён. В чате: .s {p[0].lower()}")


@dp.message(Command("snips"), F.chat.type == "private")
async def c_snips(m: Message):
    rows = await q("SELECT name,text FROM snips WHERE scope=?", (m.chat.id,))
    await m.reply("\n".join(f"{n} → {t}" for n, t in rows)[:4000] or "Шаблонов нет.")


@dp.message(Command("delsnip"), F.chat.type == "private")
async def c_delsnip(m: Message, command: CommandObject):
    await q("DELETE FROM snips WHERE scope=? AND name=?", (m.chat.id, (command.args or "").strip().lower()))
    await m.reply("Удалено.")


@dp.message(F.chat.type == "private", F.caption.startswith("/lib "), F.voice | F.animation)
async def c_lib(m: Message):
    name = m.caption[5:].strip().lower()
    kind, fid = ("voice", m.voice.file_id) if m.voice else ("animation", m.animation.file_id)
    await q("INSERT INTO lib VALUES(?,?,?,?) ON CONFLICT(scope,name,kind) DO UPDATE SET fid=EXCLUDED.fid", (m.chat.id, name, kind, fid))
    await m.reply(f"Сохранено: {name} ({kind}). В чате: .{'voice' if m.voice else 'gif'} {name}")


@dp.message(Command("archive"), F.chat.type == "private")
async def c_archive(m: Message):
    uid = m.from_user.id
    rows = await q("SELECT s.name,s.text,s.ctype,s.ts FROM msgs s JOIN conns c ON c.id=s.conn "
                   "WHERE c.owner=? AND s.deleted=1 AND s.uid!=? ORDER BY s.ts DESC LIMIT 20", (uid, uid))
    if not rows:
        return await m.answer("Архив пуст.")
    await m.answer("\n\n".join(f"{datetime.fromtimestamp(ts, TZ):%d.%m %H:%M} · {n}: {t or '[' + c + ']'}"
                               for n, t, c, ts in rows)[:4000])


# ---------- отложенный постинг ----------

@dp.message(Command("post"), F.chat.type == "private")
async def c_post(m: Message, command: CommandObject):
    p = [x.strip() for x in (command.args or "").split("|", 2)]
    try:
        assert len(p) == 3 and p[0] and p[2]
        dt = datetime.strptime(p[1], "%Y-%m-%d %H:%M").replace(tzinfo=TZ)
    except Exception:
        return await m.reply("Формат: /post @канал | 2026-12-06 18:30 | текст\nБот должен быть админом канала.")
    pid = await q("INSERT INTO posts(owner,target,text,ts) VALUES(?,?,?,?) RETURNING id",
                  (m.from_user.id, p[0], p[2], int(dt.timestamp())))
    await m.reply(f"Пост #{pid} запланирован на {dt:%d.%m.%Y %H:%M}.")


@dp.message(Command("posts"), F.chat.type == "private")
async def c_posts(m: Message):
    rows = await q("SELECT id,target,ts,text FROM posts WHERE owner=? AND sent=0 ORDER BY ts", (m.from_user.id,))
    await m.reply("\n".join(f"#{i} {t} · {datetime.fromtimestamp(ts, TZ):%d.%m %H:%M} · {x[:40]}"
                            for i, t, ts, x in rows) or "Очередь пуста.")


@dp.message(Command("delpost"), F.chat.type == "private")
async def c_delpost(m: Message, command: CommandObject):
    if (command.args or "").isdigit():
        await q("DELETE FROM posts WHERE id=? AND owner=? AND sent=0", (int(command.args), m.from_user.id))
        await m.reply("Отменено.")


async def worker():
    while True:
        try:
            now = int(time.time())
            for pid, owner, target, text in await q("SELECT id,owner,target,text FROM posts WHERE sent=0 AND ts<=?", (now,)):
                await q("UPDATE posts SET sent=1 WHERE id=?", (pid,))
                try:
                    await bot.send_message(target, text)
                except Exception as e:
                    await bot.send_message(owner, f"Пост #{pid} не отправлен: {e}")
            await q("DELETE FROM msgs WHERE ts<?", (now - RETENTION,))
        except Exception:
            logging.exception("worker")
        await asyncio.sleep(20)


# ---------- модерация групп ----------

G = F.chat.type.in_({"group", "supergroup"})
LINK = re.compile(r"(https?://|t\.me/|www\.)", re.I)
flood = defaultdict(deque)
KEYS = {"antilinks": "antilinks", "warns": "warns", "mute": "mute_min", "flood": "flood"}
FULL = ChatPermissions(can_send_messages=True, can_send_audios=True, can_send_documents=True, can_send_photos=True,
                       can_send_videos=True, can_send_video_notes=True, can_send_voice_notes=True,
                       can_send_polls=True, can_send_other_messages=True, can_add_web_page_previews=True)


async def gset(chat):
    await q("INSERT INTO gset(chat) VALUES(?) ON CONFLICT DO NOTHING", (chat,))
    return await q("SELECT antilinks,warns,mute_min,flood FROM gset WHERE chat=?", (chat,), one=True)


async def mute(chat, uid, minutes):
    await bot.restrict_chat_member(chat, uid, ChatPermissions(can_send_messages=False),
                                   until_date=datetime.now(TZ) + timedelta(minutes=minutes))


async def add_warn(chat, user, reason):
    _, limit, mins, _ = await gset(chat)
    await q("INSERT INTO warns VALUES(?,?,1) ON CONFLICT(chat,uid) DO UPDATE SET n=warns.n+1", (chat, user.id))
    n = (await q("SELECT n FROM warns WHERE chat=? AND uid=?", (chat, user.id), one=True))[0]
    if n >= limit:
        await q("DELETE FROM warns WHERE chat=? AND uid=?", (chat, user.id))
        await mute(chat, user.id, mins)
        await bot.send_message(chat, f"{user.full_name}: {reason}. Лимит предупреждений ({limit}) — мут на {mins} мин.")
    else:
        await bot.send_message(chat, f"{user.full_name}: {reason}. Предупреждение {n}/{limit}.")


@dp.message(Command("warn"), G, F.reply_to_message)
async def g_warn(m: Message):
    if await is_admin(m.chat.id, m.from_user.id):
        await add_warn(m.chat.id, m.reply_to_message.from_user, "нарушение правил")


@dp.message(Command("unwarn"), G, F.reply_to_message)
async def g_unwarn(m: Message):
    if await is_admin(m.chat.id, m.from_user.id):
        await q("DELETE FROM warns WHERE chat=? AND uid=?", (m.chat.id, m.reply_to_message.from_user.id))
        await m.reply("Предупреждения сняты.")


@dp.message(Command("mute"), G, F.reply_to_message)
async def g_mute(m: Message, command: CommandObject):
    if await is_admin(m.chat.id, m.from_user.id):
        mins = int(command.args) if (command.args or "").isdigit() else 60
        await mute(m.chat.id, m.reply_to_message.from_user.id, mins)
        await m.reply(f"Мут на {mins} мин.")


@dp.message(Command("unmute"), G, F.reply_to_message)
async def g_unmute(m: Message):
    if await is_admin(m.chat.id, m.from_user.id):
        await bot.restrict_chat_member(m.chat.id, m.reply_to_message.from_user.id, FULL)
        await m.reply("Мут снят.")


@dp.message(Command("set"), G)
async def g_set(m: Message, command: CommandObject):
    if not await is_admin(m.chat.id, m.from_user.id):
        return
    a = (command.args or "").split()
    if len(a) != 2 or a[0] not in KEYS or not a[1].isdigit():
        return await m.reply("/set antilinks 0|1 · /set warns 3 · /set mute 60 · /set flood 6 (сообщений за 10 с, 0 — выкл.)")
    await gset(m.chat.id)
    await q(f"UPDATE gset SET {KEYS[a[0]]}=? WHERE chat=?", (int(a[1]), m.chat.id))
    await m.reply("Ок.")


@dp.message(G)  # регистрировать последним среди message-хендлеров
async def g_any(m: Message):
    if not m.from_user or m.from_user.is_bot:
        return
    anti, _, _, fl = await gset(m.chat.id)
    if not await is_admin(m.chat.id, m.from_user.id):
        ents = m.entities or m.caption_entities or []
        if anti and (LINK.search(m.text or m.caption or "") or any(e.type in ("url", "text_link") for e in ents)):
            await m.delete()
            return await add_warn(m.chat.id, m.from_user, "ссылки запрещены")
        if fl:
            d, now = flood[(m.chat.id, m.from_user.id)], time.time()
            d.append(now)
            while d and now - d[0] > 10:
                d.popleft()
            if len(d) > fl:
                d.clear()
                await m.delete()
                return await add_warn(m.chat.id, m.from_user, "флуд")
    r = await match_rule(m.chat.id, m.chat.id, m.text or m.caption)
    if r:
        await m.reply(r)


async def health_server():
    app = web.Application()
    app.router.add_get("/", lambda r: web.Response(text="ok"))
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, "0.0.0.0", int(os.getenv("PORT", "10000"))).start()


async def main():
    logging.basicConfig(level=logging.INFO)
    await init_db()
    await health_server()
    task = asyncio.create_task(worker())
    try:
        await dp.start_polling(bot, allowed_updates=dp.resolve_used_update_types())
    finally:
        task.cancel()


if __name__ == "__main__":
    asyncio.run(main())

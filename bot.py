#!/usr/bin/env python3
"""
USERNAME FINDER — Premium Edition
Telegram bot for searching free usernames via public t.me + Fragment checks.
Python 3.11+, aiogram 3.x, aiohttp, aiosqlite.
"""

from __future__ import annotations

import asyncio
import csv
import hashlib
import io
import json
import logging
import random
import re
import string
import time
from datetime import datetime, timedelta
from typing import Any, Optional

import aiohttp
import aiosqlite
from aiogram import Bot, Dispatcher, F, Router
from aiogram.filters import Command, CommandStart, StateFilter
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types import (
    BufferedInputFile,
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Message,
)
from aiogram.utils.keyboard import InlineKeyboardBuilder

import config

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("username_finder")

# ---------------------------------------------------------------------------
# FSM
# ---------------------------------------------------------------------------
class AccessState(StatesGroup):
    waiting_code = State()


class SearchState(StatesGroup):
    custom_length = State()
    custom_count = State()
    quick_check = State()
    starts_with = State()
    ends_with = State()
    contains = State()
    excludes = State()


# ---------------------------------------------------------------------------
# Database
# ---------------------------------------------------------------------------
class Database:
    def __init__(self, path: str = config.DB_PATH):
        self.path = path
        self._lock = asyncio.Lock()

    async def init(self) -> None:
        async with aiosqlite.connect(self.path) as db:
            await db.executescript(
                """
                CREATE TABLE IF NOT EXISTS users (
                    user_id     INTEGER PRIMARY KEY,
                    access_granted INTEGER DEFAULT 0,
                    attempts    INTEGER DEFAULT 0,
                    locked_until TEXT,
                    created_at  TEXT
                );

                CREATE TABLE IF NOT EXISTS search_sessions (
                    id              INTEGER PRIMARY KEY AUTOINCREMENT,
                    user_id         INTEGER,
                    filters_json    TEXT,
                    started_at      TEXT,
                    finished_at     TEXT,
                    status          TEXT DEFAULT 'running',
                    total_checked   INTEGER DEFAULT 0,
                    free_count      INTEGER DEFAULT 0,
                    taken_count     INTEGER DEFAULT 0,
                    fragment_count  INTEGER DEFAULT 0,
                    unknown_count   INTEGER DEFAULT 0
                );

                CREATE TABLE IF NOT EXISTS usernames (
                    id              INTEGER PRIMARY KEY AUTOINCREMENT,
                    username        TEXT,
                    telegram_status TEXT,
                    fragment_status TEXT,
                    checked_at      TEXT,
                    fragment_url    TEXT,
                    session_id      INTEGER,
                    UNIQUE(username, session_id)
                );

                CREATE TABLE IF NOT EXISTS favorites (
                    id          INTEGER PRIMARY KEY AUTOINCREMENT,
                    user_id     INTEGER,
                    username    TEXT,
                    added_at    TEXT,
                    UNIQUE(user_id, username)
                );

                CREATE TABLE IF NOT EXISTS settings (
                    user_id     INTEGER PRIMARY KEY,
                    settings_json TEXT
                );

                CREATE TABLE IF NOT EXISTS access_codes (
                    id          INTEGER PRIMARY KEY AUTOINCREMENT,
                    code_hash   TEXT,
                    is_active   INTEGER DEFAULT 1,
                    created_at  TEXT
                );
                """
            )
            await db.commit()

            # seed access code hash if empty
            cur = await db.execute("SELECT COUNT(*) FROM access_codes")
            cnt = (await cur.fetchone())[0]
            if cnt == 0:
                h = hashlib.sha256(config.ACCESS_CODE.encode()).hexdigest()
                await db.execute(
                    "INSERT INTO access_codes (code_hash, is_active, created_at) VALUES (?,1,?)",
                    (h, datetime.utcnow().isoformat()),
                )
                await db.commit()

    async def is_authorized(self, user_id: int) -> bool:
        async with aiosqlite.connect(self.path) as db:
            cur = await db.execute(
                "SELECT access_granted, locked_until FROM users WHERE user_id=?",
                (user_id,),
            )
            row = await cur.fetchone()
            if not row:
                return False
            granted, locked = row
            if locked:
                try:
                    if datetime.fromisoformat(locked) > datetime.utcnow():
                        return False
                except Exception:
                    pass
            return bool(granted)

    async def ensure_user(self, user_id: int) -> None:
        async with aiosqlite.connect(self.path) as db:
            await db.execute(
                "INSERT OR IGNORE INTO users (user_id, created_at) VALUES (?,?)",
                (user_id, datetime.utcnow().isoformat()),
            )
            await db.commit()

    async def try_access(self, user_id: int, code: str) -> tuple[bool, str]:
        await self.ensure_user(user_id)
        async with aiosqlite.connect(self.path) as db:
            cur = await db.execute(
                "SELECT attempts, locked_until FROM users WHERE user_id=?",
                (user_id,),
            )
            row = await cur.fetchone()
            attempts, locked = row or (0, None)
            if locked:
                try:
                    until = datetime.fromisoformat(locked)
                    if until > datetime.utcnow():
                        left = int((until - datetime.utcnow()).total_seconds() // 60) + 1
                        return False, f"🔒 Доступ временно заблокирован. Подождите ~{left} мин."
                except Exception:
                    pass

            h = hashlib.sha256(code.strip().encode()).hexdigest()
            cur = await db.execute(
                "SELECT id FROM access_codes WHERE code_hash=? AND is_active=1",
                (h,),
            )
            if await cur.fetchone():
                await db.execute(
                    "UPDATE users SET access_granted=1, attempts=0, locked_until=NULL WHERE user_id=?",
                    (user_id,),
                )
                await db.commit()
                return True, "✅ Доступ открыт."
            else:
                attempts += 1
                locked_until = None
                if attempts >= config.MAX_ACCESS_ATTEMPTS:
                    locked_until = (
                        datetime.utcnow() + timedelta(minutes=config.ACCESS_LOCK_MINUTES)
                    ).isoformat()
                    attempts = 0
                await db.execute(
                    "UPDATE users SET attempts=?, locked_until=? WHERE user_id=?",
                    (attempts, locked_until, user_id),
                )
                await db.commit()
                left = config.MAX_ACCESS_ATTEMPTS - attempts
                if locked_until:
                    return False, f"❌ Неверный код. Доступ заблокирован на {config.ACCESS_LOCK_MINUTES} мин."
                return False, f"❌ Неверный код. Осталось попыток: {left}."

    async def revoke_access(self, user_id: int) -> None:
        async with aiosqlite.connect(self.path) as db:
            await db.execute(
                "UPDATE users SET access_granted=0 WHERE user_id=?",
                (user_id,),
            )
            await db.commit()

    async def get_settings(self, user_id: int) -> dict:
        async with aiosqlite.connect(self.path) as db:
            cur = await db.execute(
                "SELECT settings_json FROM settings WHERE user_id=?",
                (user_id,),
            )
            row = await cur.fetchone()
            if row and row[0]:
                return json.loads(row[0])
        return {
            "length": config.DEFAULT_LENGTH,
            "count": config.DEFAULT_COUNT,
            "speed": config.DEFAULT_SPEED,
            "char_type": "alnum",  # letters / digits / alnum / alnum_us
            "starts_with": "",
            "ends_with": "",
            "contains": "",
            "excludes": "",
            "no_repeat": False,
            "same_chars": False,
            "symmetric": False,
        }

    async def save_settings(self, user_id: int, settings: dict) -> None:
        async with aiosqlite.connect(self.path) as db:
            await db.execute(
                "INSERT OR REPLACE INTO settings (user_id, settings_json) VALUES (?,?)",
                (user_id, json.dumps(settings, ensure_ascii=False)),
            )
            await db.commit()

    async def create_session(self, user_id: int, filters: dict) -> int:
        async with aiosqlite.connect(self.path) as db:
            cur = await db.execute(
                """INSERT INTO search_sessions
                   (user_id, filters_json, started_at, status)
                   VALUES (?,?,?, 'running')""",
                (user_id, json.dumps(filters, ensure_ascii=False), datetime.utcnow().isoformat()),
            )
            await db.commit()
            return cur.lastrowid

    async def update_session(
        self,
        session_id: int,
        *,
        status: str | None = None,
        total: int | None = None,
        free: int | None = None,
        taken: int | None = None,
        fragment: int | None = None,
        unknown: int | None = None,
        finished: bool = False,
    ) -> None:
        parts = []
        vals: list[Any] = []
        if status is not None:
            parts.append("status=?")
            vals.append(status)
        if total is not None:
            parts.append("total_checked=?")
            vals.append(total)
        if free is not None:
            parts.append("free_count=?")
            vals.append(free)
        if taken is not None:
            parts.append("taken_count=?")
            vals.append(taken)
        if fragment is not None:
            parts.append("fragment_count=?")
            vals.append(fragment)
        if unknown is not None:
            parts.append("unknown_count=?")
            vals.append(unknown)
        if finished:
            parts.append("finished_at=?")
            vals.append(datetime.utcnow().isoformat())
        if not parts:
            return
        vals.append(session_id)
        async with aiosqlite.connect(self.path) as db:
            await db.execute(
                f"UPDATE search_sessions SET {', '.join(parts)} WHERE id=?",
                vals,
            )
            await db.commit()

    async def add_username(
        self,
        session_id: int,
        username: str,
        tg_status: str,
        fr_status: str,
        fr_url: str | None = None,
    ) -> None:
        async with aiosqlite.connect(self.path) as db:
            await db.execute(
                """INSERT OR IGNORE INTO usernames
                   (username, telegram_status, fragment_status, checked_at, fragment_url, session_id)
                   VALUES (?,?,?,?,?,?)""",
                (
                    username,
                    tg_status,
                    fr_status,
                    datetime.utcnow().isoformat(),
                    fr_url,
                    session_id,
                ),
            )
            await db.commit()

    async def get_session_results(
        self, session_id: int, status_filter: str | None = None, limit: int = 50, offset: int = 0
    ) -> list[dict]:
        q = "SELECT username, telegram_status, fragment_status, checked_at, fragment_url FROM usernames WHERE session_id=?"
        params: list[Any] = [session_id]
        if status_filter == "free":
            q += " AND telegram_status='FREE'"
        elif status_filter == "taken":
            q += " AND telegram_status='TAKEN'"
        elif status_filter == "fragment":
            q += " AND fragment_status='LISTED'"
        elif status_filter == "unknown":
            q += " AND telegram_status='UNKNOWN'"
        q += " ORDER BY id LIMIT ? OFFSET ?"
        params.extend([limit, offset])
        async with aiosqlite.connect(self.path) as db:
            db.row_factory = aiosqlite.Row
            cur = await db.execute(q, params)
            rows = await cur.fetchall()
            return [dict(r) for r in rows]

    async def get_session_stats(self, session_id: int) -> dict:
        async with aiosqlite.connect(self.path) as db:
            cur = await db.execute(
                "SELECT total_checked, free_count, taken_count, fragment_count, unknown_count, status, started_at, finished_at FROM search_sessions WHERE id=?",
                (session_id,),
            )
            row = await cur.fetchone()
            if not row:
                return {}
            return {
                "total": row[0],
                "free": row[1],
                "taken": row[2],
                "fragment": row[3],
                "unknown": row[4],
                "status": row[5],
                "started_at": row[6],
                "finished_at": row[7],
            }

    async def list_sessions(self, user_id: int, limit: int = 20) -> list[dict]:
        async with aiosqlite.connect(self.path) as db:
            db.row_factory = aiosqlite.Row
            cur = await db.execute(
                """SELECT id, started_at, finished_at, status, total_checked, free_count, taken_count, fragment_count
                   FROM search_sessions WHERE user_id=? ORDER BY id DESC LIMIT ?""",
                (user_id, limit),
            )
            return [dict(r) for r in await cur.fetchall()]

    async def add_favorite(self, user_id: int, username: str) -> bool:
        async with aiosqlite.connect(self.path) as db:
            try:
                await db.execute(
                    "INSERT INTO favorites (user_id, username, added_at) VALUES (?,?,?)",
                    (user_id, username.lower(), datetime.utcnow().isoformat()),
                )
                await db.commit()
                return True
            except aiosqlite.IntegrityError:
                return False

    async def remove_favorite(self, user_id: int, username: str) -> None:
        async with aiosqlite.connect(self.path) as db:
            await db.execute(
                "DELETE FROM favorites WHERE user_id=? AND username=?",
                (user_id, username.lower()),
            )
            await db.commit()

    async def list_favorites(self, user_id: int) -> list[str]:
        async with aiosqlite.connect(self.path) as db:
            cur = await db.execute(
                "SELECT username FROM favorites WHERE user_id=? ORDER BY added_at DESC",
                (user_id,),
            )
            return [r[0] for r in await cur.fetchall()]

    async def global_stats(self, user_id: int) -> dict:
        async with aiosqlite.connect(self.path) as db:
            cur = await db.execute(
                """SELECT COALESCE(SUM(total_checked),0), COALESCE(SUM(free_count),0),
                          COALESCE(SUM(taken_count),0), COALESCE(SUM(fragment_count),0)
                   FROM search_sessions WHERE user_id=?""",
                (user_id,),
            )
            row = await cur.fetchone()
            return {
                "checked": row[0] or 0,
                "free": row[1] or 0,
                "taken": row[2] or 0,
                "fragment": row[3] or 0,
            }


db = Database()

# ---------------------------------------------------------------------------
# Username generation
# ---------------------------------------------------------------------------
LETTERS = string.ascii_lowercase
DIGITS = string.digits
ALNUM = LETTERS + DIGITS
ALNUM_US = ALNUM + "_"


def is_valid_telegram_username(name: str) -> bool:
    if not (config.MIN_USERNAME_LEN <= len(name) <= config.MAX_USERNAME_LEN):
        return False
    if not re.match(r"^[a-z][a-z0-9_]*$", name):
        return False
    if name.endswith("_") or "__" in name:
        return False
    if name.endswith("bot"):  # reserved-ish for bots
        return False
    return True


def generate_usernames(
    length: int,
    count: int,
    char_type: str = "alnum",
    starts_with: str = "",
    ends_with: str = "",
    contains: str = "",
    excludes: str = "",
    no_repeat: bool = False,
    same_chars: bool = False,
    symmetric: bool = False,
    existing: set[str] | None = None,
) -> list[str]:
    """Generate unique valid usernames according to filters."""
    existing = existing or set()
    charset = {
        "letters": LETTERS,
        "digits": DIGITS,
        "alnum": ALNUM,
        "alnum_us": ALNUM_US,
    }.get(char_type, ALNUM)

    results: list[str] = []
    seen = set(existing)
    attempts = 0
    max_attempts = count * 80 + 500

    while len(results) < count and attempts < max_attempts:
        attempts += 1
        if same_chars:
            ch = random.choice(charset)
            name = ch * length
        elif symmetric and length >= 4:
            half = (length + 1) // 2
            left = "".join(random.choice(charset) for _ in range(half))
            name = left + left[: length - half][::-1]
        else:
            name = "".join(random.choice(charset) for _ in range(length))

        if starts_with and not name.startswith(starts_with.lower()):
            continue
        if ends_with and not name.endswith(ends_with.lower()):
            continue
        if contains and contains.lower() not in name:
            continue
        if excludes:
            if any(c in name for c in excludes.lower()):
                continue
        if no_repeat and len(set(name)) < len(name):
            continue
        if not is_valid_telegram_username(name):
            continue
        if name in seen:
            continue
        seen.add(name)
        results.append(name)

    return results


# ---------------------------------------------------------------------------
# Checkers (public mechanisms only)
# ---------------------------------------------------------------------------
async def check_telegram(session: aiohttp.ClientSession, username: str) -> str:
    """
    Public check via t.me page.
    Presence of tgme_page_title ≈ TAKEN (public profile exists).
    Absence ≈ potentially FREE (or private / restricted / not yet claimable).
    We never claim absolute FREE — only what public page shows.
    """
    url = f"https://t.me/{username}"
    try:
        async with session.get(
            url,
            timeout=aiohttp.ClientTimeout(total=8),
            allow_redirects=True,
            headers={"User-Agent": config.USER_AGENT},
        ) as resp:
            if resp.status != 200:
                return "UNKNOWN"
            text = await resp.text()
            # reliable signal from public HTML
            if "tgme_page_title" in text:
                return "TAKEN"
            if "tgme_page_icon" in text or "If you have Telegram, you can contact" in text:
                return "FREE"  # public page shows no profile → candidate free
            return "UNKNOWN"
    except asyncio.TimeoutError:
        return "UNKNOWN"
    except Exception as e:
        logger.debug("TG check error %s: %s", username, e)
        return "UNKNOWN"


async def check_fragment(session: aiohttp.ClientSession, username: str) -> tuple[str, str | None]:
    """
    Public Fragment check.
    LISTED if page exists and indicates collectible / auction / sold.
    NOT FOUND if 404-like or empty.
    """
    url = f"https://fragment.com/username/{username}"
    try:
        async with session.get(
            url,
            timeout=aiohttp.ClientTimeout(total=8),
            allow_redirects=True,
            headers={"User-Agent": config.USER_AGENT},
        ) as resp:
            text = await resp.text()
            if resp.status == 404:
                return "NOT FOUND", None
            # rough heuristics on public HTML
            low = text.lower()
            if any(
                x in low
                for x in (
                    "on auction",
                    "for sale",
                    "sold",
                    "collectible",
                    "make an offer",
                    "highest bid",
                    "buy now",
                )
            ):
                return "LISTED", url
            if "not found" in low or "does not exist" in low:
                return "NOT FOUND", None
            # page returned 200 but no clear signal
            if resp.status == 200 and len(text) > 500:
                # many times Fragment still shows a page shell
                if username.lower() in low:
                    return "LISTED", url
            return "NOT FOUND", None
    except Exception as e:
        logger.debug("Fragment check error %s: %s", username, e)
        return "UNKNOWN", None


async def check_one(
    session: aiohttp.ClientSession, username: str
) -> tuple[str, str, str | None]:
    tg, (fr, url) = await asyncio.gather(
        check_telegram(session, username),
        check_fragment(session, username),
    )
    return tg, fr, url


# ---------------------------------------------------------------------------
# Active search control
# ---------------------------------------------------------------------------
class SearchController:
    def __init__(self):
        self.tasks: dict[int, asyncio.Task] = {}  # user_id -> task
        self.pause: dict[int, bool] = {}
        self.stop: dict[int, bool] = {}
        self.progress_msg: dict[int, int] = {}  # user_id -> message_id
        self.session_ids: dict[int, int] = {}

    def is_running(self, user_id: int) -> bool:
        t = self.tasks.get(user_id)
        return t is not None and not t.done()

    def request_pause(self, user_id: int) -> None:
        self.pause[user_id] = True

    def request_resume(self, user_id: int) -> None:
        self.pause[user_id] = False

    def request_stop(self, user_id: int) -> None:
        self.stop[user_id] = True
        self.pause[user_id] = False


search_ctrl = SearchController()


# ---------------------------------------------------------------------------
# Keyboards
# ---------------------------------------------------------------------------
def kb_access() -> InlineKeyboardMarkup:
    b = InlineKeyboardBuilder()
    b.button(text="🔑 Ввести код", callback_data="access:enter")
    return b.as_markup()


def kb_main() -> InlineKeyboardMarkup:
    b = InlineKeyboardBuilder()
    b.button(text="🔎 Начать поиск", callback_data="menu:search")
    b.button(text="⚡ Quick Check", callback_data="menu:quick")
    b.button(text="⚙️ Настройки", callback_data="menu:settings")
    b.button(text="⭐ Избранное", callback_data="menu:fav")
    b.button(text="📁 История", callback_data="menu:history")
    b.button(text="📊 Статистика", callback_data="menu:stats")
    b.button(text="ℹ️ Помощь", callback_data="menu:help")
    b.adjust(1, 1, 2, 2, 1)
    return b.as_markup()


def kb_search_presets() -> InlineKeyboardMarkup:
    b = InlineKeyboardBuilder()
    b.button(text="💎 Premium Names", callback_data="preset:premium")
    b.button(text="🔢 Numeric Mix", callback_data="preset:numeric")
    b.button(text="🔤 Clean Names", callback_data="preset:clean")
    b.button(text="⚡ Random", callback_data="preset:random")
    b.button(text="🎯 Custom", callback_data="preset:custom")
    b.button(text="▶️ Запустить с текущими", callback_data="search:start")
    b.button(text="◀️ Назад", callback_data="menu:main")
    b.adjust(1, 1, 1, 1, 1, 1, 1)
    return b.as_markup()


def kb_settings(s: dict) -> InlineKeyboardMarkup:
    b = InlineKeyboardBuilder()
    b.button(text=f"Длина: {s['length']}", callback_data="set:length")
    b.button(text=f"Кол-во: {s['count']}", callback_data="set:count")
    b.button(text=f"Скорость: {s['speed']}", callback_data="set:speed")
    char_map = {
        "letters": "Только буквы",
        "digits": "Только цифры",
        "alnum": "Буквы+цифры",
        "alnum_us": "Буквы+цифры+_",
    }
    b.button(text=f"Символы: {char_map.get(s['char_type'], s['char_type'])}", callback_data="set:chars")
    b.button(text="Фильтры…", callback_data="set:filters")
    b.button(text="◀️ Назад", callback_data="menu:main")
    b.adjust(2, 2, 1, 1)
    return b.as_markup()


def kb_length() -> InlineKeyboardMarkup:
    b = InlineKeyboardBuilder()
    for L in range(5, 12):
        b.button(text=str(L), callback_data=f"len:{L}")
    b.button(text="Своя…", callback_data="len:custom")
    b.button(text="◀️", callback_data="menu:settings")
    b.adjust(4, 4, 1, 1)
    return b.as_markup()


def kb_count() -> InlineKeyboardMarkup:
    b = InlineKeyboardBuilder()
    for c in (10, 25, 50, 100, 200, 500):
        b.button(text=str(c), callback_data=f"cnt:{c}")
    b.button(text="Своё…", callback_data="cnt:custom")
    b.button(text="◀️", callback_data="menu:settings")
    b.adjust(3, 3, 1, 1)
    return b.as_markup()


def kb_speed() -> InlineKeyboardMarkup:
    b = InlineKeyboardBuilder()
    b.button(text="🐢 Slow", callback_data="spd:slow")
    b.button(text="⚖️ Standard", callback_data="spd:standard")
    b.button(text="🚀 Fast", callback_data="spd:fast")
    b.button(text="◀️", callback_data="menu:settings")
    b.adjust(3, 1)
    return b.as_markup()


def kb_chars() -> InlineKeyboardMarkup:
    b = InlineKeyboardBuilder()
    b.button(text="Только буквы", callback_data="chr:letters")
    b.button(text="Только цифры", callback_data="chr:digits")
    b.button(text="Буквы + цифры", callback_data="chr:alnum")
    b.button(text="Буквы + цифры + _", callback_data="chr:alnum_us")
    b.button(text="◀️", callback_data="menu:settings")
    b.adjust(1)
    return b.as_markup()


def kb_filters(s: dict) -> InlineKeyboardMarkup:
    b = InlineKeyboardBuilder()
    b.button(text=f"Начинается: {s['starts_with'] or '—'}", callback_data="flt:starts")
    b.button(text=f"Заканчивается: {s['ends_with'] or '—'}", callback_data="flt:ends")
    b.button(text=f"Содержит: {s['contains'] or '—'}", callback_data="flt:contains")
    b.button(text=f"Исключить: {s['excludes'] or '—'}", callback_data="flt:excludes")
    b.button(
        text=f"{'✅' if s['no_repeat'] else '⬜'} Без повторов",
        callback_data="flt:toggle_norepeat",
    )
    b.button(
        text=f"{'✅' if s['same_chars'] else '⬜'} Одинаковые символы",
        callback_data="flt:toggle_same",
    )
    b.button(
        text=f"{'✅' if s['symmetric'] else '⬜'} Симметричные",
        callback_data="flt:toggle_sym",
    )
    b.button(text="◀️ Назад", callback_data="menu:settings")
    b.adjust(1)
    return b.as_markup()


def kb_search_control(paused: bool = False) -> InlineKeyboardMarkup:
    b = InlineKeyboardBuilder()
    if paused:
        b.button(text="▶️ Продолжить", callback_data="search:resume")
    else:
        b.button(text="⏸ Пауза", callback_data="search:pause")
    b.button(text="⛔ Остановить", callback_data="search:stop")
    b.adjust(2)
    return b.as_markup()


def kb_results(session_id: int) -> InlineKeyboardMarkup:
    b = InlineKeyboardBuilder()
    b.button(text="🟢 Свободные", callback_data=f"res:{session_id}:free:0")
    b.button(text="🔴 Занятые", callback_data=f"res:{session_id}:taken:0")
    b.button(text="💎 Fragment", callback_data=f"res:{session_id}:fragment:0")
    b.button(text="🟡 Непроверенные", callback_data=f"res:{session_id}:unknown:0")
    b.button(text="📥 Экспорт TXT", callback_data=f"exp:{session_id}:txt")
    b.button(text="📥 Экспорт CSV", callback_data=f"exp:{session_id}:csv")
    b.button(text="🏠 Главное меню", callback_data="menu:main")
    b.adjust(2, 2, 2, 1)
    return b.as_markup()


def kb_page(session_id: int, kind: str, page: int, has_next: bool) -> InlineKeyboardMarkup:
    b = InlineKeyboardBuilder()
    if page > 0:
        b.button(text="◀️", callback_data=f"res:{session_id}:{kind}:{page-1}")
    if has_next:
        b.button(text="▶️", callback_data=f"res:{session_id}:{kind}:{page+1}")
    b.button(text="🏠 Меню", callback_data="menu:main")
    b.adjust(2 if page > 0 and has_next else 1, 1)
    return b.as_markup()


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def progress_bar(pct: float, width: int = 10) -> str:
    filled = int(pct / 100 * width)
    return "█" * filled + "░" * (width - filled)


def fmt_time(seconds: float) -> str:
    m, s = divmod(int(seconds), 60)
    return f"{m:02d}:{s:02d}"


async def require_auth(user_id: int) -> bool:
    return await db.is_authorized(user_id)


# ---------------------------------------------------------------------------
# Handlers
# ---------------------------------------------------------------------------
router = Router()


@router.message(CommandStart())
async def cmd_start(message: Message, state: FSMContext):
    await db.ensure_user(message.from_user.id)
    if await db.is_authorized(message.from_user.id):
        stats = await db.global_stats(message.from_user.id)
        text = (
            "👑 <b>USERNAME FINDER</b>\n"
            "Premium Edition\n\n"
            "📊 Ваша статистика:\n"
            f"• Проверено: <b>{stats['checked']}</b>\n"
            f"• Свободных: <b>{stats['free']}</b>\n"
            f"• Занятых: <b>{stats['taken']}</b>\n"
            f"• Fragment: <b>{stats['fragment']}</b>"
        )
        await message.answer(text, reply_markup=kb_main(), parse_mode="HTML")
    else:
        await message.answer(
            "👑 <b>USERNAME FINDER</b>\n"
            "Premium Username Search Engine\n\n"
            "🔐 Доступ ограничен.\n"
            "Введите персональный код доступа для продолжения.",
            reply_markup=kb_access(),
            parse_mode="HTML",
        )


@router.callback_query(F.data == "access:enter")
async def access_enter(cb: CallbackQuery, state: FSMContext):
    await state.set_state(AccessState.waiting_code)
    await cb.message.edit_text(
        "🔑 Введите код доступа:\n\n"
        "<i>Отправьте код одним сообщением.</i>",
        parse_mode="HTML",
    )
    await cb.answer()


@router.message(AccessState.waiting_code)
async def access_code(message: Message, state: FSMContext):
    code = (message.text or "").strip()
    # never log the code
    ok, msg = await db.try_access(message.from_user.id, code)
    if ok:
        await state.clear()
        stats = await db.global_stats(message.from_user.id)
        text = (
            f"{msg}\n\n"
            "👑 <b>USERNAME FINDER</b>\n"
            "Premium Edition\n\n"
            "📊 Ваша статистика:\n"
            f"• Проверено: <b>{stats['checked']}</b>\n"
            f"• Свободных: <b>{stats['free']}</b>\n"
            f"• Занятых: <b>{stats['taken']}</b>\n"
            f"• Fragment: <b>{stats['fragment']}</b>"
        )
        await message.answer(text, reply_markup=kb_main(), parse_mode="HTML")
    else:
        await message.answer(msg)


@router.callback_query(F.data == "menu:main")
async def menu_main(cb: CallbackQuery, state: FSMContext):
    if not await require_auth(cb.from_user.id):
        await cb.answer("Нет доступа", show_alert=True)
        return
    await state.clear()
    stats = await db.global_stats(cb.from_user.id)
    text = (
        "👑 <b>USERNAME FINDER</b>\n"
        "Premium Edition\n\n"
        "📊 Ваша статистика:\n"
        f"• Проверено: <b>{stats['checked']}</b>\n"
        f"• Свободных: <b>{stats['free']}</b>\n"
        f"• Занятых: <b>{stats['taken']}</b>\n"
        f"• Fragment: <b>{stats['fragment']}</b>"
    )
    await cb.message.edit_text(text, reply_markup=kb_main(), parse_mode="HTML")
    await cb.answer()


@router.callback_query(F.data == "menu:search")
async def menu_search(cb: CallbackQuery):
    if not await require_auth(cb.from_user.id):
        await cb.answer("Нет доступа", show_alert=True)
        return
    if search_ctrl.is_running(cb.from_user.id):
        await cb.answer("Поиск уже идёт", show_alert=True)
        return
    s = await db.get_settings(cb.from_user.id)
    text = (
        "🔎 <b>ПОИСК USERNAME</b>\n\n"
        f"Текущие параметры:\n"
        f"• Длина: <b>{s['length']}</b>\n"
        f"• Кол-во: <b>{s['count']}</b>\n"
        f"• Скорость: <b>{s['speed']}</b>\n"
        f"• Символы: <b>{s['char_type']}</b>\n\n"
        "Выберите пресет или запустите с текущими настройками."
    )
    await cb.message.edit_text(text, reply_markup=kb_search_presets(), parse_mode="HTML")
    await cb.answer()


@router.callback_query(F.data.startswith("preset:"))
async def apply_preset(cb: CallbackQuery):
    if not await require_auth(cb.from_user.id):
        await cb.answer("Нет доступа", show_alert=True)
        return
    kind = cb.data.split(":")[1]
    s = await db.get_settings(cb.from_user.id)
    if kind == "premium":
        s.update({"length": 5, "char_type": "letters", "no_repeat": True, "symmetric": False})
    elif kind == "numeric":
        s.update({"length": 6, "char_type": "alnum", "no_repeat": False})
    elif kind == "clean":
        s.update({"length": 5, "char_type": "letters", "no_repeat": True})
    elif kind == "random":
        s.update({"length": random.randint(5, 8), "char_type": "alnum"})
    elif kind == "custom":
        await cb.message.edit_text(
            "🎯 Custom — настройте параметры в ⚙️ Настройки, затем вернитесь и нажмите «Запустить».",
            reply_markup=kb_search_presets(),
        )
        await cb.answer()
        return
    await db.save_settings(cb.from_user.id, s)
    await cb.answer(f"Пресет «{kind}» применён")
    # refresh
    text = (
        "🔎 <b>ПОИСК USERNAME</b>\n\n"
        f"Текущие параметры:\n"
        f"• Длина: <b>{s['length']}</b>\n"
        f"• Кол-во: <b>{s['count']}</b>\n"
        f"• Скорость: <b>{s['speed']}</b>\n"
        f"• Символы: <b>{s['char_type']}</b>\n\n"
        "Выберите пресет или запустите с текущими настройками."
    )
    await cb.message.edit_text(text, reply_markup=kb_search_presets(), parse_mode="HTML")


@router.callback_query(F.data == "search:start")
async def search_start(cb: CallbackQuery):
    if not await require_auth(cb.from_user.id):
        await cb.answer("Нет доступа", show_alert=True)
        return
    if search_ctrl.is_running(cb.from_user.id):
        await cb.answer("Уже выполняется", show_alert=True)
        return

    s = await db.get_settings(cb.from_user.id)
    session_id = await db.create_session(cb.from_user.id, s)
    search_ctrl.session_ids[cb.from_user.id] = session_id
    search_ctrl.stop[cb.from_user.id] = False
    search_ctrl.pause[cb.from_user.id] = False

    text = (
        "🔎 <b>USERNAME SEARCH</b>\n"
        "━━━━━━━━━━━━━━━━━━\n\n"
        "⚙️ <b>PARAMETERS</b>\n"
        f"├ Length: {s['length']}\n"
        f"├ Characters: {s['char_type']}\n"
        f"├ Target: {s['count']}\n"
        f"└ Speed: {s['speed']}\n\n"
        "📊 <b>SEARCH PROGRESS</b>\n"
        f"{progress_bar(0)} 0%\n\n"
        "Проверено: 0\n"
        "Свободных: 0\n"
        "Занятых: 0\n"
        "Fragment: 0\n"
        "Не проверено: 0\n\n"
        "⏱ Время: 00:00"
    )
    await cb.message.edit_text(text, reply_markup=kb_search_control(), parse_mode="HTML")
    search_ctrl.progress_msg[cb.from_user.id] = cb.message.message_id
    await cb.answer()

    task = asyncio.create_task(run_search(cb.bot, cb.from_user.id, cb.message.chat.id, session_id, s))
    search_ctrl.tasks[cb.from_user.id] = task


async def run_search(bot: Bot, user_id: int, chat_id: int, session_id: int, settings: dict):
    length = settings["length"]
    target = settings["count"]
    speed = settings.get("speed", "standard")
    spd = config.SPEED_SETTINGS.get(speed, config.SPEED_SETTINGS["standard"])
    concurrency = spd["concurrency"]
    delay = spd["delay"]

    usernames = generate_usernames(
        length=length,
        count=target,
        char_type=settings.get("char_type", "alnum"),
        starts_with=settings.get("starts_with", ""),
        ends_with=settings.get("ends_with", ""),
        contains=settings.get("contains", ""),
        excludes=settings.get("excludes", ""),
        no_repeat=settings.get("no_repeat", False),
        same_chars=settings.get("same_chars", False),
        symmetric=settings.get("symmetric", False),
    )
    if not usernames:
        await bot.send_message(chat_id, "Не удалось сгенерировать username по заданным фильтрам.")
        await db.update_session(session_id, status="failed", finished=True)
        return

    free = taken = fragment = unknown = 0
    checked = 0
    start_ts = time.time()
    last_update = 0.0

    connector = aiohttp.TCPConnector(limit=concurrency)
    async with aiohttp.ClientSession(connector=connector) as session:
        sem = asyncio.Semaphore(concurrency)

        async def worker(name: str):
            async with sem:
                if search_ctrl.stop.get(user_id):
                    return name, "STOP", "STOP", None
                while search_ctrl.pause.get(user_id):
                    await asyncio.sleep(0.4)
                    if search_ctrl.stop.get(user_id):
                        return name, "STOP", "STOP", None
                return (name, *await check_one(session, name))

        # process in batches for progress updates
        batch_size = max(concurrency, 5)
        idx = 0
        while idx < len(usernames):
            if search_ctrl.stop.get(user_id):
                break
            batch = usernames[idx : idx + batch_size]
            idx += batch_size
            results = await asyncio.gather(*[worker(u) for u in batch])
            for name, tg, fr, url in results:
                if tg == "STOP":
                    continue
                checked += 1
                if tg == "FREE":
                    free += 1
                elif tg == "TAKEN":
                    taken += 1
                else:
                    unknown += 1
                if fr == "LISTED":
                    fragment += 1
                await db.add_username(session_id, name, tg, fr, url)

            # update DB stats
            await db.update_session(
                session_id,
                total=checked,
                free=free,
                taken=taken,
                fragment=fragment,
                unknown=unknown,
            )

            # throttle UI updates
            now = time.time()
            if now - last_update >= 1.5 or checked >= target:
                last_update = now
                pct = min(100.0, checked / target * 100)
                elapsed = now - start_ts
                text = (
                    "🔎 <b>USERNAME SEARCH</b>\n"
                    "━━━━━━━━━━━━━━━━━━\n\n"
                    "⚙️ <b>PARAMETERS</b>\n"
                    f"├ Length: {length}\n"
                    f"├ Characters: {settings.get('char_type')}\n"
                    f"├ Target: {target}\n"
                    f"└ Speed: {speed}\n\n"
                    "📊 <b>SEARCH PROGRESS</b>\n"
                    f"{progress_bar(pct)} {pct:.0f}%\n\n"
                    f"Проверено: {checked}\n"
                    f"Свободных: {free}\n"
                    f"Занятых: {taken}\n"
                    f"Fragment: {fragment}\n"
                    f"Не проверено: {unknown}\n\n"
                    f"⏱ Время: {fmt_time(elapsed)}"
                )
                try:
                    await bot.edit_message_text(
                        text,
                        chat_id=chat_id,
                        message_id=search_ctrl.progress_msg.get(user_id),
                        reply_markup=kb_search_control(paused=search_ctrl.pause.get(user_id, False)),
                        parse_mode="HTML",
                    )
                except Exception:
                    pass
            await asyncio.sleep(delay)

    # finish
    status = "stopped" if search_ctrl.stop.get(user_id) else "completed"
    await db.update_session(
        session_id,
        status=status,
        total=checked,
        free=free,
        taken=taken,
        fragment=fragment,
        unknown=unknown,
        finished=True,
    )
    elapsed = time.time() - start_ts
    text = (
        "👑 <b>SEARCH COMPLETED</b>\n"
        "━━━━━━━━━━━━━━━━━━\n\n"
        "📊 <b>SEARCH RESULTS</b>\n\n"
        f"Всего проверено: <b>{checked}</b>\n\n"
        f"🟢 Свободные: <b>{free}</b>\n"
        f"🔴 Занятые: <b>{taken}</b>\n"
        f"💎 Fragment: <b>{fragment}</b>\n"
        f"🟡 Не проверено: <b>{unknown}</b>\n\n"
        f"⏱ Время поиска: {fmt_time(elapsed)}\n"
        "━━━━━━━━━━━━━━━━━━"
    )
    try:
        await bot.edit_message_text(
            text,
            chat_id=chat_id,
            message_id=search_ctrl.progress_msg.get(user_id),
            reply_markup=kb_results(session_id),
            parse_mode="HTML",
        )
    except Exception:
        await bot.send_message(chat_id, text, reply_markup=kb_results(session_id), parse_mode="HTML")

    search_ctrl.tasks.pop(user_id, None)
    search_ctrl.stop.pop(user_id, None)
    search_ctrl.pause.pop(user_id, None)


@router.callback_query(F.data == "search:pause")
async def search_pause(cb: CallbackQuery):
    search_ctrl.request_pause(cb.from_user.id)
    await cb.answer("Пауза")
    # UI will update on next tick


@router.callback_query(F.data == "search:resume")
async def search_resume(cb: CallbackQuery):
    search_ctrl.request_resume(cb.from_user.id)
    await cb.answer("Продолжаем")


@router.callback_query(F.data == "search:stop")
async def search_stop(cb: CallbackQuery):
    search_ctrl.request_stop(cb.from_user.id)
    await cb.answer("Остановка…")


@router.callback_query(F.data.startswith("res:"))
async def show_results(cb: CallbackQuery):
    if not await require_auth(cb.from_user.id):
        await cb.answer("Нет доступа", show_alert=True)
        return
    parts = cb.data.split(":")
    session_id = int(parts[1])
    kind = parts[2]
    page = int(parts[3])
    page_size = 8
    rows = await db.get_session_results(session_id, kind if kind != "all" else None, limit=page_size + 1, offset=page * page_size)
    has_next = len(rows) > page_size
    rows = rows[:page_size]

    title = {
        "free": "🟢 FREE USERNAMES",
        "taken": "🔴 TAKEN USERNAMES",
        "fragment": "💎 FRAGMENT",
        "unknown": "🟡 UNKNOWN",
    }.get(kind, "RESULTS")

    if not rows:
        text = f"{title}\n\nНет результатов."
    else:
        lines = [f"<b>{title}</b>\n"]
        for i, r in enumerate(rows, start=page * page_size + 1):
            fr = r["fragment_status"]
            lines.append(
                f"{i}. <code>{r['username']}</code>\n"
                f"    TG: {r['telegram_status']} | FR: {fr}"
            )
        text = "\n".join(lines)

    await cb.message.edit_text(
        text,
        reply_markup=kb_page(session_id, kind, page, has_next),
        parse_mode="HTML",
    )
    await cb.answer()


@router.callback_query(F.data.startswith("exp:"))
async def export_results(cb: CallbackQuery):
    if not await require_auth(cb.from_user.id):
        await cb.answer("Нет доступа", show_alert=True)
        return
    _, sid, fmt = cb.data.split(":")
    session_id = int(sid)
    rows = await db.get_session_results(session_id, None, limit=10000, offset=0)
    if not rows:
        await cb.answer("Нет данных", show_alert=True)
        return

    if fmt == "txt":
        buf = io.StringIO()
        for r in rows:
            buf.write(f"{r['username']}\t{r['telegram_status']}\t{r['fragment_status']}\n")
        data = buf.getvalue().encode()
        file = BufferedInputFile(data, filename=f"usernames_{session_id}.txt")
    else:
        buf = io.StringIO()
        w = csv.writer(buf)
        w.writerow(["username", "telegram_status", "fragment_status", "checked_at", "fragment_url"])
        for r in rows:
            w.writerow([r["username"], r["telegram_status"], r["fragment_status"], r["checked_at"], r["fragment_url"] or ""])
        data = buf.getvalue().encode()
        file = BufferedInputFile(data, filename=f"usernames_{session_id}.csv")

    await cb.message.answer_document(file, caption=f"Экспорт сессии #{session_id}")
    await cb.answer()


@router.callback_query(F.data == "menu:settings")
async def menu_settings(cb: CallbackQuery):
    if not await require_auth(cb.from_user.id):
        await cb.answer("Нет доступа", show_alert=True)
        return
    s = await db.get_settings(cb.from_user.id)
    text = (
        "⚙️ <b>НАСТРОЙКИ</b>\n\n"
        f"Длина: <b>{s['length']}</b>\n"
        f"Количество: <b>{s['count']}</b>\n"
        f"Скорость: <b>{s['speed']}</b>\n"
        f"Тип символов: <b>{s['char_type']}</b>\n"
        f"Фильтры: starts={s['starts_with'] or '—'}, ends={s['ends_with'] or '—'}"
    )
    await cb.message.edit_text(text, reply_markup=kb_settings(s), parse_mode="HTML")
    await cb.answer()


@router.callback_query(F.data == "set:length")
async def set_length(cb: CallbackQuery):
    await cb.message.edit_text("Выберите длину username:", reply_markup=kb_length())
    await cb.answer()


@router.callback_query(F.data.startswith("len:"))
async def len_chosen(cb: CallbackQuery, state: FSMContext):
    val = cb.data.split(":")[1]
    if val == "custom":
        await state.set_state(SearchState.custom_length)
        await cb.message.edit_text("Введите длину (5–32):")
        await cb.answer()
        return
    s = await db.get_settings(cb.from_user.id)
    s["length"] = int(val)
    await db.save_settings(cb.from_user.id, s)
    await cb.answer(f"Длина = {val}")
    await menu_settings(cb)


@router.message(SearchState.custom_length)
async def custom_length(message: Message, state: FSMContext):
    try:
        L = int(message.text.strip())
        if not (5 <= L <= 32):
            raise ValueError
    except Exception:
        await message.answer("Нужно число от 5 до 32.")
        return
    s = await db.get_settings(message.from_user.id)
    s["length"] = L
    await db.save_settings(message.from_user.id, s)
    await state.clear()
    await message.answer(f"Длина установлена: {L}", reply_markup=kb_main())


@router.callback_query(F.data == "set:count")
async def set_count(cb: CallbackQuery):
    await cb.message.edit_text("Количество вариантов:", reply_markup=kb_count())
    await cb.answer()


@router.callback_query(F.data.startswith("cnt:"))
async def cnt_chosen(cb: CallbackQuery, state: FSMContext):
    val = cb.data.split(":")[1]
    if val == "custom":
        await state.set_state(SearchState.custom_count)
        await cb.message.edit_text("Введите количество (1–2000):")
        await cb.answer()
        return
    s = await db.get_settings(cb.from_user.id)
    s["count"] = int(val)
    await db.save_settings(cb.from_user.id, s)
    await cb.answer(f"Кол-во = {val}")
    await menu_settings(cb)


@router.message(SearchState.custom_count)
async def custom_count(message: Message, state: FSMContext):
    try:
        n = int(message.text.strip())
        if not (1 <= n <= 2000):
            raise ValueError
    except Exception:
        await message.answer("Нужно число от 1 до 2000.")
        return
    s = await db.get_settings(message.from_user.id)
    s["count"] = n
    await db.save_settings(message.from_user.id, s)
    await state.clear()
    await message.answer(f"Количество: {n}", reply_markup=kb_main())


@router.callback_query(F.data == "set:speed")
async def set_speed(cb: CallbackQuery):
    await cb.message.edit_text("Скорость поиска:", reply_markup=kb_speed())
    await cb.answer()


@router.callback_query(F.data.startswith("spd:"))
async def spd_chosen(cb: CallbackQuery):
    val = cb.data.split(":")[1]
    s = await db.get_settings(cb.from_user.id)
    s["speed"] = val
    await db.save_settings(cb.from_user.id, s)
    await cb.answer(f"Скорость = {val}")
    await menu_settings(cb)


@router.callback_query(F.data == "set:chars")
async def set_chars(cb: CallbackQuery):
    await cb.message.edit_text("Тип символов:", reply_markup=kb_chars())
    await cb.answer()


@router.callback_query(F.data.startswith("chr:"))
async def chr_chosen(cb: CallbackQuery):
    val = cb.data.split(":")[1]
    s = await db.get_settings(cb.from_user.id)
    s["char_type"] = val
    await db.save_settings(cb.from_user.id, s)
    await cb.answer(f"Символы = {val}")
    await menu_settings(cb)


@router.callback_query(F.data == "set:filters")
async def set_filters(cb: CallbackQuery):
    s = await db.get_settings(cb.from_user.id)
    await cb.message.edit_text("Фильтры генерации:", reply_markup=kb_filters(s))
    await cb.answer()


@router.callback_query(F.data.startswith("flt:"))
async def flt_action(cb: CallbackQuery, state: FSMContext):
    action = cb.data.split(":")[1]
    s = await db.get_settings(cb.from_user.id)
    if action == "toggle_norepeat":
        s["no_repeat"] = not s.get("no_repeat", False)
        await db.save_settings(cb.from_user.id, s)
        await cb.message.edit_reply_markup(reply_markup=kb_filters(s))
        await cb.answer()
        return
    if action == "toggle_same":
        s["same_chars"] = not s.get("same_chars", False)
        await db.save_settings(cb.from_user.id, s)
        await cb.message.edit_reply_markup(reply_markup=kb_filters(s))
        await cb.answer()
        return
    if action == "toggle_sym":
        s["symmetric"] = not s.get("symmetric", False)
        await db.save_settings(cb.from_user.id, s)
        await cb.message.edit_reply_markup(reply_markup=kb_filters(s))
        await cb.answer()
        return
    # text inputs
    mapping = {
        "starts": (SearchState.starts_with, "Введите начало username (или — чтобы очистить):"),
        "ends": (SearchState.ends_with, "Введите окончание (или — чтобы очистить):"),
        "contains": (SearchState.contains, "Введите подстроку (или — чтобы очистить):"),
        "excludes": (SearchState.excludes, "Символы для исключения (или — чтобы очистить):"),
    }
    if action in mapping:
        st, prompt = mapping[action]
        await state.set_state(st)
        await cb.message.edit_text(prompt)
        await cb.answer()


@router.message(SearchState.starts_with)
@router.message(SearchState.ends_with)
@router.message(SearchState.contains)
@router.message(SearchState.excludes)
async def filter_text(message: Message, state: FSMContext):
    val = (message.text or "").strip().lower()
    if val in ("—", "-", "none", "очистить"):
        val = ""
    s = await db.get_settings(message.from_user.id)
    st = await state.get_state()
    if st == SearchState.starts_with.state:
        s["starts_with"] = val
    elif st == SearchState.ends_with.state:
        s["ends_with"] = val
    elif st == SearchState.contains.state:
        s["contains"] = val
    elif st == SearchState.excludes.state:
        s["excludes"] = val
    await db.save_settings(message.from_user.id, s)
    await state.clear()
    await message.answer("Фильтр сохранён.", reply_markup=kb_main())


@router.callback_query(F.data == "menu:quick")
async def menu_quick(cb: CallbackQuery, state: FSMContext):
    if not await require_auth(cb.from_user.id):
        await cb.answer("Нет доступа", show_alert=True)
        return
    await state.set_state(SearchState.quick_check)
    await cb.message.edit_text(
        "⚡ <b>Quick Check</b>\n\nВведите username (без @):",
        parse_mode="HTML",
    )
    await cb.answer()


@router.message(SearchState.quick_check)
async def quick_check(message: Message, state: FSMContext):
    name = (message.text or "").strip().lstrip("@").lower()
    if not is_valid_telegram_username(name):
        await message.answer("Некорректный username (5–32, a-z0-9_, начинается с буквы).")
        return
    await state.clear()
    await message.answer(f"Проверяю <code>{name}</code>…", parse_mode="HTML")
    async with aiohttp.ClientSession() as session:
        tg, fr, url = await check_one(session, name)
    fr_line = f"Fragment: <b>{fr}</b>"
    if url:
        fr_line += f"\n🔗 {url}"
    await message.answer(
        f"Результат для <code>{name}</code>:\n\n"
        f"Telegram: <b>{tg}</b>\n"
        f"{fr_line}\n\n"
        f"<i>Проверено публичными механизмами. FREE не гарантирует возможность регистрации.</i>",
        parse_mode="HTML",
        reply_markup=kb_main(),
    )


@router.callback_query(F.data == "menu:fav")
async def menu_fav(cb: CallbackQuery):
    if not await require_auth(cb.from_user.id):
        await cb.answer("Нет доступа", show_alert=True)
        return
    favs = await db.list_favorites(cb.from_user.id)
    if not favs:
        text = "⭐ <b>Избранное</b>\n\nПусто."
    else:
        text = "⭐ <b>Избранное</b>\n\n" + "\n".join(f"• <code>{u}</code>" for u in favs[:50])
    b = InlineKeyboardBuilder()
    b.button(text="◀️ Назад", callback_data="menu:main")
    await cb.message.edit_text(text, reply_markup=b.as_markup(), parse_mode="HTML")
    await cb.answer()


@router.callback_query(F.data == "menu:history")
async def menu_history(cb: CallbackQuery):
    if not await require_auth(cb.from_user.id):
        await cb.answer("Нет доступа", show_alert=True)
        return
    sessions = await db.list_sessions(cb.from_user.id)
    if not sessions:
        text = "📁 <b>История</b>\n\nПоисков ещё не было."
        b = InlineKeyboardBuilder()
        b.button(text="◀️ Назад", callback_data="menu:main")
        await cb.message.edit_text(text, reply_markup=b.as_markup(), parse_mode="HTML")
        await cb.answer()
        return
    lines = ["📁 <b>История поисков</b>\n"]
    b = InlineKeyboardBuilder()
    for s in sessions[:10]:
        lines.append(
            f"#{s['id']} | {s['started_at'][:16]} | {s['status']} | "
            f"✓{s['total_checked']} 🟢{s['free_count']} 💎{s['fragment_count']}"
        )
        b.button(text=f"#{s['id']}", callback_data=f"hist:{s['id']}")
    b.button(text="◀️ Назад", callback_data="menu:main")
    b.adjust(5, 5, 1)
    await cb.message.edit_text("\n".join(lines), reply_markup=b.as_markup(), parse_mode="HTML")
    await cb.answer()


@router.callback_query(F.data.startswith("hist:"))
async def hist_open(cb: CallbackQuery):
    sid = int(cb.data.split(":")[1])
    stats = await db.get_session_stats(sid)
    text = (
        f"📁 Сессия <b>#{sid}</b>\n\n"
        f"Статус: {stats.get('status')}\n"
        f"Проверено: {stats.get('total')}\n"
        f"Свободных: {stats.get('free')}\n"
        f"Занятых: {stats.get('taken')}\n"
        f"Fragment: {stats.get('fragment')}\n"
        f"Unknown: {stats.get('unknown')}"
    )
    await cb.message.edit_text(text, reply_markup=kb_results(sid), parse_mode="HTML")
    await cb.answer()


@router.callback_query(F.data == "menu:stats")
async def menu_stats(cb: CallbackQuery):
    if not await require_auth(cb.from_user.id):
        await cb.answer("Нет доступа", show_alert=True)
        return
    stats = await db.global_stats(cb.from_user.id)
    text = (
        "📊 <b>СТАТИСТИКА</b>\n\n"
        f"Всего проверено: <b>{stats['checked']}</b>\n"
        f"Свободных: <b>{stats['free']}</b>\n"
        f"Занятых: <b>{stats['taken']}</b>\n"
        f"На Fragment: <b>{stats['fragment']}</b>"
    )
    b = InlineKeyboardBuilder()
    b.button(text="◀️ Назад", callback_data="menu:main")
    await cb.message.edit_text(text, reply_markup=b.as_markup(), parse_mode="HTML")
    await cb.answer()


@router.callback_query(F.data == "menu:help")
async def menu_help(cb: CallbackQuery):
    text = (
        "ℹ️ <b>ПОМОЩЬ</b>\n\n"
        "Бот ищет потенциально свободные Telegram-username через публичные страницы t.me и Fragment.\n\n"
        "<b>Важно:</b>\n"
        "• FREE = на публичной странице t.me нет профиля. Это не 100% гарантия возможности регистрации.\n"
        "• LISTED = username фигурирует на Fragment (коллекционный / аукцион / продан).\n"
        "• UNKNOWN = сеть/лимиты не позволили достоверно проверить.\n\n"
        "Команды: /start /help /search /check /favorites /history /stats /settings\n\n"
        "Доступ защищён кодом. Код задаётся в config.py / .env."
    )
    b = InlineKeyboardBuilder()
    b.button(text="◀️ Назад", callback_data="menu:main")
    await cb.message.edit_text(text, reply_markup=b.as_markup(), parse_mode="HTML")
    await cb.answer()


@router.message(Command("help"))
async def cmd_help(message: Message):
    if not await require_auth(message.from_user.id):
        await message.answer("Нет доступа.")
        return
    await message.answer(
        "ℹ️ /start — меню\n"
        "/search — поиск\n"
        "/check — быстрая проверка\n"
        "/favorites — избранное\n"
        "/history — история\n"
        "/stats — статистика\n"
        "/settings — настройки"
    )


@router.message(Command("search"))
async def cmd_search(message: Message):
    if not await require_auth(message.from_user.id):
        await message.answer("Нет доступа.")
        return
    # simulate menu
    class FakeCb:
        def __init__(self):
            self.from_user = message.from_user
            self.message = message
            self.data = "menu:search"
            self.answer = lambda *a, **k: asyncio.sleep(0)
    # simpler: just send presets
    s = await db.get_settings(message.from_user.id)
    text = (
        "🔎 <b>ПОИСК</b>\n\n"
        f"Длина {s['length']}, кол-во {s['count']}, скорость {s['speed']}"
    )
    await message.answer(text, reply_markup=kb_search_presets(), parse_mode="HTML")


@router.message(Command("check"))
async def cmd_check(message: Message, state: FSMContext):
    if not await require_auth(message.from_user.id):
        await message.answer("Нет доступа.")
        return
    await state.set_state(SearchState.quick_check)
    await message.answer("Введите username для проверки:")


@router.message(Command("favorites"))
async def cmd_fav(message: Message):
    if not await require_auth(message.from_user.id):
        await message.answer("Нет доступа.")
        return
    favs = await db.list_favorites(message.from_user.id)
    text = "⭐ Избранное пусто." if not favs else "⭐\n" + "\n".join(f"• {u}" for u in favs)
    await message.answer(text)


@router.message(Command("history"))
async def cmd_hist(message: Message):
    if not await require_auth(message.from_user.id):
        await message.answer("Нет доступа.")
        return
    sessions = await db.list_sessions(message.from_user.id, 5)
    if not sessions:
        await message.answer("История пуста.")
        return
    lines = [f"#{s['id']} {s['started_at'][:16]} {s['status']} ✓{s['total_checked']}" for s in sessions]
    await message.answer("📁\n" + "\n".join(lines))


@router.message(Command("stats"))
async def cmd_stats(message: Message):
    if not await require_auth(message.from_user.id):
        await message.answer("Нет доступа.")
        return
    stats = await db.global_stats(message.from_user.id)
    await message.answer(
        f"📊 Проверено: {stats['checked']}\n"
        f"Свободных: {stats['free']}\n"
        f"Занятых: {stats['taken']}\n"
        f"Fragment: {stats['fragment']}"
    )


@router.message(Command("settings"))
async def cmd_settings(message: Message):
    if not await require_auth(message.from_user.id):
        await message.answer("Нет доступа.")
        return
    s = await db.get_settings(message.from_user.id)
    await message.answer(
        f"⚙️ Длина={s['length']}, count={s['count']}, speed={s['speed']}, chars={s['char_type']}",
        reply_markup=kb_settings(s),
    )


@router.message(Command("access"))
async def cmd_access(message: Message):
    ok = await db.is_authorized(message.from_user.id)
    await message.answer("Доступ: " + ("✅ открыт" if ok else "❌ закрыт"))


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
async def main():
    if not config.BOT_TOKEN or config.BOT_TOKEN == "YOUR_BOT_TOKEN_HERE":
        print("Ошибка: укажите BOT_TOKEN в config.py или .env")
        return
    await db.init()
    bot = Bot(token=config.BOT_TOKEN)
    dp = Dispatcher(storage=MemoryStorage())
    dp.include_router(router)
    logger.info("USERNAME FINDER starting…")
    await dp.start_polling(bot)


if __name__ == "__main__":
    asyncio.run(main())

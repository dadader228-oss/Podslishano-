#!/usr/bin/env python3
"""
Telegram Username Finder
Полностью готовый бот для поиска коротких свободных Telegram-юзернеймов.
Весь код в одном файле.
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import os
import random
import re
import string
import sys
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from enum import Enum
from pathlib import Path
from typing import Any, Optional

import aiosqlite
from aiogram import Bot, Dispatcher, F, Router
from aiogram.enums import ParseMode
from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError, TelegramRetryAfter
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
from dotenv import load_dotenv

# ───────────────────────────── Конфигурация ─────────────────────────────

load_dotenv()

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
OWNER_ID = int(os.getenv("OWNER_ID", "0") or 0)
ACCESS_CODE = os.getenv("ACCESS_CODE", "7878").strip()
DB_PATH = os.getenv("DB_PATH", "bot_data.db").strip()

SESSION_DURATION_MINUTES = 30
MAX_FAILED_ATTEMPTS = 5
LOCKOUT_MINUTES = 15
CHECK_DELAY_MIN = 1.8
CHECK_DELAY_MAX = 3.5
BATCH_SIZE = 8

# ───────────────────────────── Логирование ─────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger("username_finder")

# ───────────────────────────── Константы ─────────────────────────────

USERNAME_RE = re.compile(r"^[a-zA-Z][a-zA-Z0-9_]{3,31}$")
LETTERS = string.ascii_lowercase
DIGITS = string.digits
ALPHANUM = LETTERS + DIGITS

class Status(str, Enum):
    FREE = "free"           # предварительно свободен
    TAKEN = "taken"
    UNKNOWN = "unknown"
    RETRY = "retry"


STATUS_EMOJI = {
    Status.FREE: "🟢",
    Status.TAKEN: "🔴",
    Status.UNKNOWN: "🟡",
    Status.RETRY: "🔄",
}

STATUS_TEXT = {
    Status.FREE: "предварительно свободен",
    Status.TAKEN: "занят",
    Status.UNKNOWN: "не удалось проверить",
    Status.RETRY: "требуется повторная проверка",
}


class SearchMode(str, Enum):
    LETTERS = "letters"
    ALPHANUM = "alphanum"
    BEAUTIFUL = "beautiful"
    RANDOM = "random"
    CUSTOM = "custom"


# ───────────────────────────── FSM ─────────────────────────────

class AuthStates(StatesGroup):
    waiting_code = State()


class SettingsStates(StatesGroup):
    waiting_exclude = State()
    waiting_prefer_letters = State()
    waiting_prefer_digits = State()


# ───────────────────────────── База данных ─────────────────────────────

class Database:
    def __init__(self, path: str):
        self.path = path
        self._conn: Optional[aiosqlite.Connection] = None

    async def connect(self) -> None:
        self._conn = await aiosqlite.connect(self.path)
        self._conn.row_factory = aiosqlite.Row
        await self._conn.execute("PRAGMA journal_mode=WAL")
        await self._conn.execute("PRAGMA foreign_keys=ON")
        await self._init_schema()
        logger.info("База данных подключена: %s", self.path)

    async def close(self) -> None:
        if self._conn:
            await self._conn.close()
            self._conn = None
            logger.info("База данных закрыта")

    @asynccontextmanager
    async def cursor(self):
        assert self._conn is not None
        cur = await self._conn.cursor()
        try:
            yield cur
            await self._conn.commit()
        except Exception:
            await self._conn.rollback()
            raise
        finally:
            await cur.close()

    async def _init_schema(self) -> None:
        assert self._conn is not None
        await self._conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS sessions (
                user_id     INTEGER PRIMARY KEY,
                expires_at  TEXT NOT NULL,
                failed_attempts INTEGER DEFAULT 0,
                locked_until TEXT
            );

            CREATE TABLE IF NOT EXISTS settings (
                key   TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS candidates (
                id          INTEGER PRIMARY KEY AUTOINCREMENT,
                username    TEXT NOT NULL UNIQUE,
                length      INTEGER NOT NULL,
                status      TEXT NOT NULL,
                checked_at  TEXT NOT NULL,
                is_favorite INTEGER DEFAULT 0,
                favorite_at TEXT,
                search_session_id INTEGER
            );

            CREATE TABLE IF NOT EXISTS search_sessions (
                id          INTEGER PRIMARY KEY AUTOINCREMENT,
                started_at  TEXT NOT NULL,
                finished_at TEXT,
                length      INTEGER NOT NULL,
                mode        TEXT NOT NULL,
                checked     INTEGER DEFAULT 0,
                found_free  INTEGER DEFAULT 0,
                found_taken INTEGER DEFAULT 0,
                errors      INTEGER DEFAULT 0,
                is_active   INTEGER DEFAULT 0
            );

            CREATE TABLE IF NOT EXISTS stats (
                key   TEXT PRIMARY KEY,
                value INTEGER DEFAULT 0
            );

            CREATE INDEX IF NOT EXISTS idx_candidates_status ON candidates(status);
            CREATE INDEX IF NOT EXISTS idx_candidates_favorite ON candidates(is_favorite);
            CREATE INDEX IF NOT EXISTS idx_candidates_length ON candidates(length);
            """
        )
        # Значения по умолчанию
        defaults = {
            "length": "4",
            "mode": SearchMode.LETTERS.value,
            "exclude_chars": "",
            "prefer_letters": "",
            "prefer_digits": "",
            "allow_repeats": "1",
            "prefer_symmetric": "0",
            "prefer_same_chars": "0",
        }
        for k, v in defaults.items():
            await self._conn.execute(
                "INSERT OR IGNORE INTO settings (key, value) VALUES (?, ?)", (k, v)
            )
        for k in ("total_checked", "total_free", "total_taken", "total_errors", "total_sessions"):
            await self._conn.execute(
                "INSERT OR IGNORE INTO stats (key, value) VALUES (?, 0)", (k,)
            )
        await self._conn.commit()

    # ── Sessions / Auth ──

    async def get_session(self, user_id: int) -> Optional[dict]:
        async with self.cursor() as cur:
            await cur.execute("SELECT * FROM sessions WHERE user_id = ?", (user_id,))
            row = await cur.fetchone()
            return dict(row) if row else None

    async def upsert_session(
        self,
        user_id: int,
        expires_at: Optional[str] = None,
        failed_attempts: Optional[int] = None,
        locked_until: Optional[str] = None,
    ) -> None:
        async with self.cursor() as cur:
            await cur.execute(
                """
                INSERT INTO sessions (user_id, expires_at, failed_attempts, locked_until)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(user_id) DO UPDATE SET
                    expires_at = COALESCE(excluded.expires_at, sessions.expires_at),
                    failed_attempts = COALESCE(excluded.failed_attempts, sessions.failed_attempts),
                    locked_until = excluded.locked_until
                """,
                (user_id, expires_at or "", failed_attempts if failed_attempts is not None else 0, locked_until),
            )

    async def clear_session(self, user_id: int) -> None:
        async with self.cursor() as cur:
            await cur.execute("DELETE FROM sessions WHERE user_id = ?", (user_id,))

    # ── Settings ──

    async def get_setting(self, key: str, default: str = "") -> str:
        async with self.cursor() as cur:
            await cur.execute("SELECT value FROM settings WHERE key = ?", (key,))
            row = await cur.fetchone()
            return row["value"] if row else default

    async def set_setting(self, key: str, value: str) -> None:
        async with self.cursor() as cur:
            await cur.execute(
                "INSERT INTO settings (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (key, value),
            )

    async def get_all_settings(self) -> dict[str, str]:
        async with self.cursor() as cur:
            await cur.execute("SELECT key, value FROM settings")
            rows = await cur.fetchall()
            return {r["key"]: r["value"] for r in rows}

    # ── Candidates ──

    async def add_candidate(
        self,
        username: str,
        length: int,
        status: str,
        search_session_id: Optional[int] = None,
    ) -> bool:
        """Возвращает True если запись новая."""
        now = datetime.now(timezone.utc).isoformat()
        async with self.cursor() as cur:
            try:
                await cur.execute(
                    """
                    INSERT INTO candidates (username, length, status, checked_at, search_session_id)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (username.lower(), length, status, now, search_session_id),
                )
                return True
            except aiosqlite.IntegrityError:
                # уже есть — обновляем статус
                await cur.execute(
                    "UPDATE candidates SET status = ?, checked_at = ? WHERE username = ?",
                    (status, now, username.lower()),
                )
                return False

    async def update_candidate_status(self, username: str, status: str) -> None:
        now = datetime.now(timezone.utc).isoformat()
        async with self.cursor() as cur:
            await cur.execute(
                "UPDATE candidates SET status = ?, checked_at = ? WHERE username = ?",
                (status, now, username.lower()),
            )

    async def set_favorite(self, username: str, is_favorite: bool) -> bool:
        now = datetime.now(timezone.utc).isoformat() if is_favorite else None
        async with self.cursor() as cur:
            await cur.execute(
                "UPDATE candidates SET is_favorite = ?, favorite_at = ? WHERE username = ?",
                (1 if is_favorite else 0, now, username.lower()),
            )
            return cur.rowcount > 0

    async def get_candidates(
        self,
        status: Optional[str] = None,
        only_favorites: bool = False,
        length: Optional[int] = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[dict]:
        clauses = []
        params: list[Any] = []
        if status:
            clauses.append("status = ?")
            params.append(status)
        if only_favorites:
            clauses.append("is_favorite = 1")
        if length is not None:
            clauses.append("length = ?")
            params.append(length)
        where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
        params.extend([limit, offset])
        async with self.cursor() as cur:
            await cur.execute(
                f"SELECT * FROM candidates {where} ORDER BY checked_at DESC LIMIT ? OFFSET ?",
                params,
            )
            return [dict(r) for r in await cur.fetchall()]

    async def count_candidates(self, status: Optional[str] = None, only_favorites: bool = False) -> int:
        clauses = []
        params: list[Any] = []
        if status:
            clauses.append("status = ?")
            params.append(status)
        if only_favorites:
            clauses.append("is_favorite = 1")
        where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
        async with self.cursor() as cur:
            await cur.execute(f"SELECT COUNT(*) as cnt FROM candidates {where}", params)
            row = await cur.fetchone()
            return int(row["cnt"]) if row else 0

    async def username_exists(self, username: str) -> bool:
        async with self.cursor() as cur:
            await cur.execute("SELECT 1 FROM candidates WHERE username = ?", (username.lower(),))
            return await cur.fetchone() is not None

    # ── Search sessions ──

    async def start_search_session(self, length: int, mode: str) -> int:
        now = datetime.now(timezone.utc).isoformat()
        async with self.cursor() as cur:
            # сбрасываем предыдущие активные
            await cur.execute("UPDATE search_sessions SET is_active = 0, finished_at = ? WHERE is_active = 1", (now,))
            await cur.execute(
                """
                INSERT INTO search_sessions (started_at, length, mode, is_active)
                VALUES (?, ?, ?, 1)
                """,
                (now, length, mode),
            )
            return cur.lastrowid

    async def finish_search_session(self, session_id: int) -> None:
        now = datetime.now(timezone.utc).isoformat()
        async with self.cursor() as cur:
            await cur.execute(
                "UPDATE search_sessions SET is_active = 0, finished_at = ? WHERE id = ?",
                (now, session_id),
            )

    async def update_search_session_stats(
        self, session_id: int, checked: int = 0, free: int = 0, taken: int = 0, errors: int = 0
    ) -> None:
        async with self.cursor() as cur:
            await cur.execute(
                """
                UPDATE search_sessions SET
                    checked = checked + ?,
                    found_free = found_free + ?,
                    found_taken = found_taken + ?,
                    errors = errors + ?
                WHERE id = ?
                """,
                (checked, free, taken, errors, session_id),
            )

    async def get_active_search(self) -> Optional[dict]:
        async with self.cursor() as cur:
            await cur.execute("SELECT * FROM search_sessions WHERE is_active = 1 LIMIT 1")
            row = await cur.fetchone()
            return dict(row) if row else None

    # ── Stats ──

    async def incr_stat(self, key: str, amount: int = 1) -> None:
        async with self.cursor() as cur:
            await cur.execute(
                "UPDATE stats SET value = value + ? WHERE key = ?",
                (amount, key),
            )

    async def get_stats(self) -> dict[str, int]:
        async with self.cursor() as cur:
            await cur.execute("SELECT key, value FROM stats")
            rows = await cur.fetchall()
            return {r["key"]: int(r["value"]) for r in rows}

    async def clear_history(self) -> None:
        async with self.cursor() as cur:
            await cur.execute("DELETE FROM candidates WHERE is_favorite = 0")
            await cur.execute("DELETE FROM search_sessions")
            for k in ("total_checked", "total_free", "total_taken", "total_errors", "total_sessions"):
                await cur.execute("UPDATE stats SET value = 0 WHERE key = ?", (k,))


# ───────────────────────────── Генератор ─────────────────────────────

def is_valid_username(name: str) -> bool:
    if not name or len(name) < 4 or len(name) > 32:
        return False
    if name.startswith("_") or name.endswith("_") or "__" in name:
        return False
    return bool(USERNAME_RE.match(name))


def generate_usernames(
    length: int,
    mode: str,
    count: int = 50,
    exclude_chars: str = "",
    prefer_letters: str = "",
    prefer_digits: str = "",
    allow_repeats: bool = True,
    prefer_symmetric: bool = False,
    prefer_same_chars: bool = False,
) -> list[str]:
    """Генерирует список потенциальных юзернеймов."""
    exclude = set(exclude_chars.lower())
    prefer_l = [c for c in prefer_letters.lower() if c in LETTERS and c not in exclude]
    prefer_d = [c for c in prefer_digits if c in DIGITS and c not in exclude]

    letters = [c for c in LETTERS if c not in exclude]
    digits = [c for c in DIGITS if c not in exclude]
    alphanum = letters + digits

    if not letters:
        letters = list(LETTERS)  # fallback

    result: set[str] = set()
    attempts = 0
    max_attempts = count * 40

    while len(result) < count and attempts < max_attempts:
        attempts += 1
        name = ""

        if mode == SearchMode.LETTERS.value:
            pool = prefer_l if prefer_l and random.random() < 0.6 else letters
            name = "".join(random.choice(pool) for _ in range(length))

        elif mode == SearchMode.ALPHANUM.value:
            # первый символ — буква
            first_pool = prefer_l if prefer_l and random.random() < 0.5 else letters
            rest_pool = (prefer_l + prefer_d) if (prefer_l or prefer_d) and random.random() < 0.5 else alphanum
            if not rest_pool:
                rest_pool = alphanum
            name = random.choice(first_pool) + "".join(random.choice(rest_pool) for _ in range(length - 1))

        elif mode == SearchMode.BEAUTIFUL.value:
            # красивые: повторы, палиндромы, двойные буквы
            patterns = [
                lambda: (random.choice(letters) * length),  # aaaa
                lambda: (random.choice(letters) * 2 + random.choice(letters) * (length - 2)),  # aabbb
                lambda: "".join(random.choice(letters) for _ in range((length + 1) // 2)) + "".join(
                    reversed("".join(random.choice(letters) for _ in range(length // 2)))
                ),  # approx palindrome
                lambda: (random.choice(letters) + random.choice(letters)) * (length // 2) + (
                    random.choice(letters) if length % 2 else ""
                ),
            ]
            name = random.choice(patterns)()
            name = name[:length]

        elif mode == SearchMode.RANDOM.value:
            first = random.choice(letters)
            rest = "".join(random.choice(alphanum) for _ in range(length - 1))
            name = first + rest

        elif mode == SearchMode.CUSTOM.value:
            # с учётом предпочтений
            first_pool = prefer_l or letters
            rest_pool = []
            if prefer_l:
                rest_pool.extend(prefer_l)
            if prefer_d:
                rest_pool.extend(prefer_d)
            if not rest_pool:
                rest_pool = alphanum
            name = random.choice(first_pool) + "".join(random.choice(rest_pool) for _ in range(length - 1))

        else:
            name = "".join(random.choice(letters) for _ in range(length))

        # фильтры
        if not allow_repeats and len(set(name)) < len(name):
            continue
        if prefer_same_chars and len(set(name)) > 2:
            continue
        if prefer_symmetric and name != name[::-1]:
            continue
        if any(c in exclude for c in name):
            continue
        if not is_valid_username(name):
            continue

        result.add(name.lower())

    return list(result)


# ───────────────────────────── Проверка доступности ─────────────────────────────

async def check_username(bot: Bot, username: str) -> Status:
    """
    Проверяет доступность через официальный метод getChat.
    Возвращает Status.FREE только если Telegram явно сказал, что чат не найден.
    """
    try:
        await bot.get_chat(f"@{username}")
        return Status.TAKEN
    except TelegramRetryAfter as e:
        logger.warning("FloodWait %s сек для @%s", e.retry_after, username)
        await asyncio.sleep(e.retry_after + 1)
        return Status.RETRY
    except TelegramBadRequest as e:
        msg = (e.message or str(e)).lower()
        # Типичные ответы Telegram при отсутствии username
        if any(
            phrase in msg
            for phrase in (
                "chat not found",
                "username not occupied",
                "user not found",
                "chat_id is empty",
                "peer_id_invalid",
            )
        ):
            return Status.FREE
        logger.debug("get_chat BadRequest для @%s: %s", username, e.message)
        return Status.UNKNOWN
    except TelegramForbiddenError:
        # бот заблокирован или нет доступа — считаем неизвестным
        return Status.UNKNOWN
    except Exception as e:
        logger.exception("Ошибка проверки @%s: %s", username, e)
        return Status.UNKNOWN


# ───────────────────────────── Авторизация ─────────────────────────────

def _hash_code(code: str) -> str:
    return hashlib.sha256(code.encode("utf-8")).hexdigest()


async def is_authorized(db: Database, user_id: int) -> bool:
    if user_id != OWNER_ID:
        return False
    sess = await db.get_session(user_id)
    if not sess or not sess.get("expires_at"):
        return False
    try:
        expires = datetime.fromisoformat(sess["expires_at"])
        if expires.tzinfo is None:
            expires = expires.replace(tzinfo=timezone.utc)
        return datetime.now(timezone.utc) < expires
    except Exception:
        return False


async def remaining_seconds(db: Database, user_id: int) -> int:
    sess = await db.get_session(user_id)
    if not sess or not sess.get("expires_at"):
        return 0
    try:
        expires = datetime.fromisoformat(sess["expires_at"])
        if expires.tzinfo is None:
            expires = expires.replace(tzinfo=timezone.utc)
        delta = expires - datetime.now(timezone.utc)
        return max(0, int(delta.total_seconds()))
    except Exception:
        return 0


async def is_locked(db: Database, user_id: int) -> tuple[bool, int]:
    sess = await db.get_session(user_id)
    if not sess or not sess.get("locked_until"):
        return False, 0
    try:
        locked = datetime.fromisoformat(sess["locked_until"])
        if locked.tzinfo is None:
            locked = locked.replace(tzinfo=timezone.utc)
        now = datetime.now(timezone.utc)
        if now < locked:
            return True, int((locked - now).total_seconds())
        return False, 0
    except Exception:
        return False, 0


# ───────────────────────────── Клавиатуры ─────────────────────────────

def main_menu_kb() -> InlineKeyboardMarkup:
    b = InlineKeyboardBuilder()
    b.row(InlineKeyboardButton(text="🔎 Начать поиск", callback_data="menu:start_search"))
    b.row(InlineKeyboardButton(text="⚙️ Настройки поиска", callback_data="menu:settings"))
    b.row(InlineKeyboardButton(text="📋 Найденные юзернеймы", callback_data="menu:results"))
    b.row(InlineKeyboardButton(text="⭐ Избранное", callback_data="menu:favorites"))
    b.row(InlineKeyboardButton(text="📊 Статистика", callback_data="menu:stats"))
    b.row(InlineKeyboardButton(text="📁 Экспорт результатов", callback_data="menu:export"))
    b.row(InlineKeyboardButton(text="⏹ Остановить поиск", callback_data="menu:stop_search"))
    b.row(InlineKeyboardButton(text="🔐 Мой доступ", callback_data="menu:access"))
    return b.as_markup()


def length_kb(current: int = 4) -> InlineKeyboardMarkup:
    b = InlineKeyboardBuilder()
    for ln in (4, 5, 6, 7):
        mark = " ✅" if ln == current else ""
        b.add(InlineKeyboardButton(text=f"{ln} символа{mark}", callback_data=f"length:{ln}"))
    b.adjust(2)
    b.row(InlineKeyboardButton(text="▶️ Запустить поиск", callback_data="search:run"))
    b.row(InlineKeyboardButton(text="◀️ Назад", callback_data="menu:main"))
    return b.as_markup()


def settings_kb(settings: dict[str, str]) -> InlineKeyboardMarkup:
    b = InlineKeyboardBuilder()
    mode = settings.get("mode", "letters")
    mode_names = {
        "letters": "Только буквы",
        "alphanum": "Буквы + цифры",
        "beautiful": "Красивые",
        "random": "Случайные",
        "custom": "Свои предпочтения",
    }
    b.row(InlineKeyboardButton(text=f"Режим: {mode_names.get(mode, mode)}", callback_data="set:mode"))
    b.row(InlineKeyboardButton(text=f"Длина: {settings.get('length', '4')}", callback_data="set:length"))
    b.row(InlineKeyboardButton(text="Исключаемые символы", callback_data="set:exclude"))
    b.row(InlineKeyboardButton(text="Предпочитаемые буквы", callback_data="set:prefer_l"))
    b.row(InlineKeyboardButton(text="Предпочитаемые цифры", callback_data="set:prefer_d"))
    repeats = "Вкл" if settings.get("allow_repeats", "1") == "1" else "Выкл"
    b.row(InlineKeyboardButton(text=f"Повторы: {repeats}", callback_data="set:toggle_repeats"))
    sym = "Вкл" if settings.get("prefer_symmetric", "0") == "1" else "Выкл"
    b.row(InlineKeyboardButton(text=f"Симметрия: {sym}", callback_data="set:toggle_sym"))
    same = "Вкл" if settings.get("prefer_same_chars", "0") == "1" else "Выкл"
    b.row(InlineKeyboardButton(text=f"Одинаковые символы: {same}", callback_data="set:toggle_same"))
    b.row(InlineKeyboardButton(text="◀️ Назад", callback_data="menu:main"))
    return b.as_markup()


def mode_kb() -> InlineKeyboardMarkup:
    b = InlineKeyboardBuilder()
    b.row(InlineKeyboardButton(text="Только буквы", callback_data="mode:letters"))
    b.row(InlineKeyboardButton(text="Буквы и цифры", callback_data="mode:alphanum"))
    b.row(InlineKeyboardButton(text="Красивые комбинации", callback_data="mode:beautiful"))
    b.row(InlineKeyboardButton(text="Случайные", callback_data="mode:random"))
    b.row(InlineKeyboardButton(text="Свои предпочтения", callback_data="mode:custom"))
    b.row(InlineKeyboardButton(text="◀️ Назад", callback_data="menu:settings"))
    return b.as_markup()


def result_kb(username: str) -> InlineKeyboardMarkup:
    b = InlineKeyboardBuilder()
    b.row(
        InlineKeyboardButton(text="📋 Скопировать", callback_data=f"copy:{username}"),
        InlineKeyboardButton(text="⭐ В избранное", callback_data=f"fav:{username}"),
    )
    b.row(InlineKeyboardButton(text="🔄 Проверить повторно", callback_data=f"recheck:{username}"))
    return b.as_markup()


def export_kb() -> InlineKeyboardMarkup:
    b = InlineKeyboardBuilder()
    b.row(InlineKeyboardButton(text="Все результаты", callback_data="export:all"))
    b.row(InlineKeyboardButton(text="Только свободные", callback_data="export:free"))
    b.row(InlineKeyboardButton(text="Только избранные", callback_data="export:fav"))
    b.row(InlineKeyboardButton(text="◀️ Назад", callback_data="menu:main"))
    return b.as_markup()


def back_main_kb() -> InlineKeyboardMarkup:
    b = InlineKeyboardBuilder()
    b.row(InlineKeyboardButton(text="◀️ Главное меню", callback_data="menu:main"))
    return b.as_markup()


# ───────────────────────────── Фоновый поиск ─────────────────────────────

class SearchManager:
    def __init__(self, bot: Bot, db: Database):
        self.bot = bot
        self.db = db
        self._task: Optional[asyncio.Task] = None
        self._stop_event = asyncio.Event()
        self._session_id: Optional[int] = None

    @property
    def is_running(self) -> bool:
        return self._task is not None and not self._task.done()

    async def start(self, user_id: int) -> str:
        if self.is_running:
            return "⚠️ Поиск уже запущен. Сначала остановите текущий."

        settings = await self.db.get_all_settings()
        length = int(settings.get("length", "4"))
        mode = settings.get("mode", SearchMode.LETTERS.value)

        self._stop_event.clear()
        self._session_id = await self.db.start_search_session(length, mode)
        await self.db.incr_stat("total_sessions")

        self._task = asyncio.create_task(self._run_loop(user_id, length, mode, settings))
        return f"🔎 Поиск запущен (длина {length}, режим «{mode}»). Результаты будут приходить сюда."

    async def stop(self) -> str:
        if not self.is_running:
            return "ℹ️ Активный поиск не найден."
        self._stop_event.set()
        if self._task:
            try:
                await asyncio.wait_for(self._task, timeout=8)
            except (asyncio.TimeoutError, asyncio.CancelledError):
                self._task.cancel()
        if self._session_id:
            await self.db.finish_search_session(self._session_id)
            self._session_id = None
        return "⏹ Поиск остановлен."

    async def _run_loop(self, user_id: int, length: int, mode: str, settings: dict) -> None:
        checked = free = taken = errors = 0
        try:
            while not self._stop_event.is_set():
                # проверка авторизации
                if not await is_authorized(self.db, user_id):
                    await self.bot.send_message(
                        user_id,
                        "🔐 Сессия истекла. Поиск автоматически остановлен. Введите /start и код заново.",
                    )
                    break

                names = generate_usernames(
                    length=length,
                    mode=mode,
                    count=BATCH_SIZE,
                    exclude_chars=settings.get("exclude_chars", ""),
                    prefer_letters=settings.get("prefer_letters", ""),
                    prefer_digits=settings.get("prefer_digits", ""),
                    allow_repeats=settings.get("allow_repeats", "1") == "1",
                    prefer_symmetric=settings.get("prefer_symmetric", "0") == "1",
                    prefer_same_chars=settings.get("prefer_same_chars", "0") == "1",
                )

                for name in names:
                    if self._stop_event.is_set():
                        break
                    if await self.db.username_exists(name):
                        continue

                    status = await check_username(self.bot, name)
                    is_new = await self.db.add_candidate(
                        name, length, status.value, self._session_id
                    )

                    checked += 1
                    await self.db.incr_stat("total_checked")
                    if status == Status.FREE:
                        free += 1
                        await self.db.incr_stat("total_free")
                        if is_new:
                            text = (
                                f"🔎 <b>Найден кандидат!</b>\n\n"
                                f"Юзернейм: <code>@{name}</code>\n"
                                f"Длина: {length} символа.\n"
                                f"Статус: {STATUS_EMOJI[Status.FREE]} {STATUS_TEXT[Status.FREE]}.\n"
                                f"Время проверки: {datetime.now().strftime('%d.%m.%Y %H:%M:%S')}"
                            )
                            try:
                                await self.bot.send_message(
                                    user_id, text, reply_markup=result_kb(name), parse_mode=ParseMode.HTML
                                )
                            except Exception as e:
                                logger.error("Не удалось отправить результат: %s", e)
                    elif status == Status.TAKEN:
                        taken += 1
                        await self.db.incr_stat("total_taken")
                    else:
                        errors += 1
                        await self.db.incr_stat("total_errors")

                    if self._session_id:
                        await self.db.update_search_session_stats(
                            self._session_id,
                            checked=1,
                            free=1 if status == Status.FREE else 0,
                            taken=1 if status == Status.TAKEN else 0,
                            errors=1 if status not in (Status.FREE, Status.TAKEN) else 0,
                        )

                    delay = random.uniform(CHECK_DELAY_MIN, CHECK_DELAY_MAX)
                    await asyncio.sleep(delay)

                # периодический отчёт
                if checked > 0 and checked % 40 == 0:
                    try:
                        await self.bot.send_message(
                            user_id,
                            f"📊 Прогресс: проверено {checked}, "
                            f"свободных {free}, занятых {taken}, ошибок {errors}",
                        )
                    except Exception:
                        pass

        except asyncio.CancelledError:
            pass
        except Exception as e:
            logger.exception("Ошибка в цикле поиска: %s", e)
            try:
                await self.bot.send_message(user_id, f"⚠️ Поиск прерван из-за ошибки: {e}")
            except Exception:
                pass
        finally:
            if self._session_id:
                await self.db.finish_search_session(self._session_id)
                self._session_id = None
            self._task = None


# ───────────────────────────── Роутер и хендлеры ─────────────────────────────

router = Router()
db: Database
search_mgr: SearchManager
bot_instance: Bot


def require_owner(func):
    """Декоратор-обёртка для проверки владельца (используется вручную)."""
    return func


async def ensure_auth(message_or_cb, state: FSMContext) -> bool:
    """Проверяет авторизацию. Возвращает True если можно продолжать."""
    user_id = message_or_cb.from_user.id
    if user_id != OWNER_ID:
        text = "🚫 Доступ запрещён. Бот предназначен только для владельца."
        if isinstance(message_or_cb, CallbackQuery):
            await message_or_cb.answer(text, show_alert=True)
        else:
            await message_or_cb.answer(text)
        return False

    if await is_authorized(db, user_id):
        return True

    # не авторизован
    locked, secs = await is_locked(db, user_id)
    if locked:
        mins = secs // 60 + 1
        text = f"🔒 Слишком много неудачных попыток. Попробуйте через {mins} мин."
        if isinstance(message_or_cb, CallbackQuery):
            await message_or_cb.answer(text, show_alert=True)
        else:
            await message_or_cb.answer(text)
        return False

    text = (
        "🔐 Требуется авторизация.\n"
        "Введите секретный код доступа:"
    )
    if isinstance(message_or_cb, CallbackQuery):
        await message_or_cb.message.answer(text)
        await message_or_cb.answer()
    else:
        await message_or_cb.answer(text)
    await state.set_state(AuthStates.waiting_code)
    return False


# ── /start ──

@router.message(CommandStart())
async def cmd_start(message: Message, state: FSMContext) -> None:
    user_id = message.from_user.id
    if user_id != OWNER_ID:
        await message.answer("🚫 Доступ запрещён. Бот предназначен только для владельца.")
        return

    locked, secs = await is_locked(db, user_id)
    if locked:
        mins = secs // 60 + 1
        await message.answer(f"🔒 Слишком много неудачных попыток. Попробуйте через {mins} мин.")
        return

    if await is_authorized(db, user_id):
        rem = await remaining_seconds(db, user_id)
        mins = rem // 60
        secs_left = rem % 60
        await message.answer(
            f"✅ Вы уже авторизованы.\n"
            f"Осталось доступа: {mins} мин {secs_left} сек.\n\n"
            f"Выберите действие:",
            reply_markup=main_menu_kb(),
        )
        await state.clear()
        return

    await message.answer(
        "👋 Добро пожаловать в <b>Telegram Username Finder</b>.\n\n"
        "Для доступа введите секретный код:",
        parse_mode=ParseMode.HTML,
    )
    await state.set_state(AuthStates.waiting_code)


@router.message(AuthStates.waiting_code)
async def process_code(message: Message, state: FSMContext) -> None:
    user_id = message.from_user.id
    if user_id != OWNER_ID:
        await message.answer("🚫 Доступ запрещён.")
        await state.clear()
        return

    # Удаляем сообщение с кодом из чата (по возможности)
    try:
        await message.delete()
    except Exception:
        pass

    code = (message.text or "").strip()
    # Не логируем код
    if code == ACCESS_CODE:
        expires = datetime.now(timezone.utc) + timedelta(minutes=SESSION_DURATION_MINUTES)
        await db.upsert_session(
            user_id,
            expires_at=expires.isoformat(),
            failed_attempts=0,
            locked_until=None,
        )
        await state.clear()
        await message.answer(
            f"✅ Авторизация успешна!\n"
            f"Доступ открыт на {SESSION_DURATION_MINUTES} минут.\n\n"
            f"Выберите действие:",
            reply_markup=main_menu_kb(),
        )
        return

    # Неверный код
    sess = await db.get_session(user_id) or {}
    fails = int(sess.get("failed_attempts") or 0) + 1
    locked_until = None
    if fails >= MAX_FAILED_ATTEMPTS:
        locked_until = (datetime.now(timezone.utc) + timedelta(minutes=LOCKOUT_MINUTES)).isoformat()
        fails = 0
        await db.upsert_session(user_id, failed_attempts=fails, locked_until=locked_until)
        await message.answer(
            f"🔒 Превышено количество попыток. Доступ заблокирован на {LOCKOUT_MINUTES} минут."
        )
        await state.clear()
        return

    await db.upsert_session(user_id, failed_attempts=fails)
    left = MAX_FAILED_ATTEMPTS - fails
    await message.answer(f"❌ Неверный код. Осталось попыток: {left}")


# ── Главное меню (callback) ──

@router.callback_query(F.data == "menu:main")
async def cb_main(callback: CallbackQuery, state: FSMContext) -> None:
    if not await ensure_auth(callback, state):
        return
    await state.clear()
    rem = await remaining_seconds(db, callback.from_user.id)
    text = (
        f"🏠 <b>Главное меню</b>\n"
        f"⏱ Доступ: {rem // 60} мин {rem % 60} сек\n\n"
        f"Выберите действие:"
    )
    try:
        await callback.message.edit_text(text, reply_markup=main_menu_kb(), parse_mode=ParseMode.HTML)
    except TelegramBadRequest:
        await callback.message.answer(text, reply_markup=main_menu_kb(), parse_mode=ParseMode.HTML)
    await callback.answer()


@router.callback_query(F.data == "menu:start_search")
async def cb_start_search(callback: CallbackQuery, state: FSMContext) -> None:
    if not await ensure_auth(callback, state):
        return
    length = int(await db.get_setting("length", "4"))
    text = (
        "🔎 <b>Выбор длины юзернейма</b>\n\n"
        "Выберите длину (по умолчанию 4):\n"
        "После выбора нажмите «Запустить поиск»."
    )
    try:
        await callback.message.edit_text(text, reply_markup=length_kb(length), parse_mode=ParseMode.HTML)
    except TelegramBadRequest:
        await callback.message.answer(text, reply_markup=length_kb(length), parse_mode=ParseMode.HTML)
    await callback.answer()


@router.callback_query(F.data.startswith("length:"))
async def cb_set_length(callback: CallbackQuery, state: FSMContext) -> None:
    if not await ensure_auth(callback, state):
        return
    length = int(callback.data.split(":")[1])
    await db.set_setting("length", str(length))
    await callback.answer(f"Длина установлена: {length}")
    text = (
        f"🔎 <b>Выбор длины юзернейма</b>\n\n"
        f"Текущая длина: <b>{length}</b>\n"
        f"Нажмите «Запустить поиск»."
    )
    try:
        await callback.message.edit_text(text, reply_markup=length_kb(length), parse_mode=ParseMode.HTML)
    except TelegramBadRequest:
        pass


@router.callback_query(F.data == "search:run")
async def cb_run_search(callback: CallbackQuery, state: FSMContext) -> None:
    if not await ensure_auth(callback, state):
        return
    msg = await search_mgr.start(callback.from_user.id)
    await callback.answer()
    await callback.message.answer(msg, reply_markup=back_main_kb())


@router.callback_query(F.data == "menu:stop_search")
async def cb_stop_search(callback: CallbackQuery, state: FSMContext) -> None:
    if not await ensure_auth(callback, state):
        return
    msg = await search_mgr.stop()
    await callback.answer()
    await callback.message.answer(msg, reply_markup=back_main_kb())


@router.callback_query(F.data == "menu:settings")
async def cb_settings(callback: CallbackQuery, state: FSMContext) -> None:
    if not await ensure_auth(callback, state):
        return
    settings = await db.get_all_settings()
    text = (
        "⚙️ <b>Настройки поиска</b>\n\n"
        f"Длина: {settings.get('length', '4')}\n"
        f"Режим: {settings.get('mode', 'letters')}\n"
        f"Исключения: {settings.get('exclude_chars') or '—'}\n"
        f"Буквы: {settings.get('prefer_letters') or '—'}\n"
        f"Цифры: {settings.get('prefer_digits') or '—'}"
    )
    try:
        await callback.message.edit_text(text, reply_markup=settings_kb(settings), parse_mode=ParseMode.HTML)
    except TelegramBadRequest:
        await callback.message.answer(text, reply_markup=settings_kb(settings), parse_mode=ParseMode.HTML)
    await callback.answer()


@router.callback_query(F.data == "set:mode")
async def cb_set_mode(callback: CallbackQuery, state: FSMContext) -> None:
    if not await ensure_auth(callback, state):
        return
    try:
        await callback.message.edit_text("Выберите режим генерации:", reply_markup=mode_kb())
    except TelegramBadRequest:
        await callback.message.answer("Выберите режим генерации:", reply_markup=mode_kb())
    await callback.answer()


@router.callback_query(F.data.startswith("mode:"))
async def cb_mode_chosen(callback: CallbackQuery, state: FSMContext) -> None:
    if not await ensure_auth(callback, state):
        return
    mode = callback.data.split(":")[1]
    await db.set_setting("mode", mode)
    await callback.answer(f"Режим: {mode}")
    settings = await db.get_all_settings()
    try:
        await callback.message.edit_text(
            "⚙️ Настройки обновлены.",
            reply_markup=settings_kb(settings),
        )
    except TelegramBadRequest:
        pass


@router.callback_query(F.data == "set:length")
async def cb_settings_length(callback: CallbackQuery, state: FSMContext) -> None:
    if not await ensure_auth(callback, state):
        return
    length = int(await db.get_setting("length", "4"))
    try:
        await callback.message.edit_text(
            "Выберите длину:",
            reply_markup=length_kb(length),
        )
    except TelegramBadRequest:
        await callback.message.answer("Выберите длину:", reply_markup=length_kb(length))
    await callback.answer()


@router.callback_query(F.data == "set:exclude")
async def cb_set_exclude(callback: CallbackQuery, state: FSMContext) -> None:
    if not await ensure_auth(callback, state):
        return
    await state.set_state(SettingsStates.waiting_exclude)
    await callback.message.answer(
        "Введите символы, которые нужно исключить (или «-» чтобы очистить):"
    )
    await callback.answer()


@router.message(SettingsStates.waiting_exclude)
async def process_exclude(message: Message, state: FSMContext) -> None:
    if not await ensure_auth(message, state):
        return
    text = (message.text or "").strip().lower()
    if text == "-":
        text = ""
    # оставляем только допустимые
    text = "".join(c for c in text if c in ALPHANUM)
    await db.set_setting("exclude_chars", text)
    await state.clear()
    await message.answer(f"✅ Исключения сохранены: {text or '—'}", reply_markup=back_main_kb())


@router.callback_query(F.data == "set:prefer_l")
async def cb_set_prefer_l(callback: CallbackQuery, state: FSMContext) -> None:
    if not await ensure_auth(callback, state):
        return
    await state.set_state(SettingsStates.waiting_prefer_letters)
    await callback.message.answer(
        "Введите предпочитаемые буквы (или «-» чтобы очистить):"
    )
    await callback.answer()


@router.message(SettingsStates.waiting_prefer_letters)
async def process_prefer_l(message: Message, state: FSMContext) -> None:
    if not await ensure_auth(message, state):
        return
    text = (message.text or "").strip().lower()
    if text == "-":
        text = ""
    text = "".join(c for c in text if c in LETTERS)
    await db.set_setting("prefer_letters", text)
    await state.clear()
    await message.answer(f"✅ Предпочитаемые буквы: {text or '—'}", reply_markup=back_main_kb())


@router.callback_query(F.data == "set:prefer_d")
async def cb_set_prefer_d(callback: CallbackQuery, state: FSMContext) -> None:
    if not await ensure_auth(callback, state):
        return
    await state.set_state(SettingsStates.waiting_prefer_digits)
    await callback.message.answer(
        "Введите предпочитаемые цифры (или «-» чтобы очистить):"
    )
    await callback.answer()


@router.message(SettingsStates.waiting_prefer_digits)
async def process_prefer_d(message: Message, state: FSMContext) -> None:
    if not await ensure_auth(message, state):
        return
    text = (message.text or "").strip()
    if text == "-":
        text = ""
    text = "".join(c for c in text if c in DIGITS)
    await db.set_setting("prefer_digits", text)
    await state.clear()
    await message.answer(f"✅ Предпочитаемые цифры: {text or '—'}", reply_markup=back_main_kb())


@router.callback_query(F.data == "set:toggle_repeats")
async def cb_toggle_repeats(callback: CallbackQuery, state: FSMContext) -> None:
    if not await ensure_auth(callback, state):
        return
    cur = await db.get_setting("allow_repeats", "1")
    new = "0" if cur == "1" else "1"
    await db.set_setting("allow_repeats", new)
    settings = await db.get_all_settings()
    try:
        await callback.message.edit_reply_markup(reply_markup=settings_kb(settings))
    except TelegramBadRequest:
        pass
    await callback.answer(f"Повторы: {'Вкл' if new == '1' else 'Выкл'}")


@router.callback_query(F.data == "set:toggle_sym")
async def cb_toggle_sym(callback: CallbackQuery, state: FSMContext) -> None:
    if not await ensure_auth(callback, state):
        return
    cur = await db.get_setting("prefer_symmetric", "0")
    new = "0" if cur == "1" else "1"
    await db.set_setting("prefer_symmetric", new)
    settings = await db.get_all_settings()
    try:
        await callback.message.edit_reply_markup(reply_markup=settings_kb(settings))
    except TelegramBadRequest:
        pass
    await callback.answer(f"Симметрия: {'Вкл' if new == '1' else 'Выкл'}")


@router.callback_query(F.data == "set:toggle_same")
async def cb_toggle_same(callback: CallbackQuery, state: FSMContext) -> None:
    if not await ensure_auth(callback, state):
        return
    cur = await db.get_setting("prefer_same_chars", "0")
    new = "0" if cur == "1" else "1"
    await db.set_setting("prefer_same_chars", new)
    settings = await db.get_all_settings()
    try:
        await callback.message.edit_reply_markup(reply_markup=settings_kb(settings))
    except TelegramBadRequest:
        pass
    await callback.answer(f"Одинаковые: {'Вкл' if new == '1' else 'Выкл'}")


# ── Результаты ──

@router.callback_query(F.data == "menu:results")
async def cb_results(callback: CallbackQuery, state: FSMContext) -> None:
    if not await ensure_auth(callback, state):
        return
    free_cnt = await db.count_candidates(status=Status.FREE.value)
    items = await db.get_candidates(status=Status.FREE.value, limit=15)
    if not items:
        text = "📋 Пока нет предварительно свободных юзернеймов."
    else:
        lines = [f"📋 <b>Найденные (свободные): {free_cnt}</b>\n"]
        for it in items:
            lines.append(
                f"{STATUS_EMOJI.get(Status(it['status']), '•')} "
                f"<code>@{it['username']}</code> ({it['length']}) — {it['checked_at'][:16]}"
            )
        text = "\n".join(lines)
    try:
        await callback.message.edit_text(text, reply_markup=back_main_kb(), parse_mode=ParseMode.HTML)
    except TelegramBadRequest:
        await callback.message.answer(text, reply_markup=back_main_kb(), parse_mode=ParseMode.HTML)
    await callback.answer()


@router.callback_query(F.data == "menu:favorites")
async def cb_favorites(callback: CallbackQuery, state: FSMContext) -> None:
    if not await ensure_auth(callback, state):
        return
    items = await db.get_candidates(only_favorites=True, limit=20)
    if not items:
        text = "⭐ Избранное пусто."
    else:
        lines = ["⭐ <b>Избранное</b>\n"]
        for it in items:
            st = Status(it["status"]) if it["status"] in Status._value2member_map_ else Status.UNKNOWN
            lines.append(
                f"{STATUS_EMOJI[st]} <code>@{it['username']}</code> — {STATUS_TEXT[st]}\n"
                f"   добавлен: {(it.get('favorite_at') or '')[:16]}"
            )
        text = "\n".join(lines)
    try:
        await callback.message.edit_text(text, reply_markup=back_main_kb(), parse_mode=ParseMode.HTML)
    except TelegramBadRequest:
        await callback.message.answer(text, reply_markup=back_main_kb(), parse_mode=ParseMode.HTML)
    await callback.answer()


@router.callback_query(F.data.startswith("fav:"))
async def cb_add_fav(callback: CallbackQuery, state: FSMContext) -> None:
    if not await ensure_auth(callback, state):
        return
    username = callback.data.split(":", 1)[1]
    ok = await db.set_favorite(username, True)
    await callback.answer("⭐ Добавлено в избранное" if ok else "Не найдено")


@router.callback_query(F.data.startswith("copy:"))
async def cb_copy(callback: CallbackQuery, state: FSMContext) -> None:
    if not await ensure_auth(callback, state):
        return
    username = callback.data.split(":", 1)[1]
    await callback.message.answer(f"<code>@{username}</code>", parse_mode=ParseMode.HTML)
    await callback.answer("Скопируйте из сообщения выше")


@router.callback_query(F.data.startswith("recheck:"))
async def cb_recheck(callback: CallbackQuery, state: FSMContext) -> None:
    if not await ensure_auth(callback, state):
        return
    username = callback.data.split(":", 1)[1]
    await callback.answer("Проверяю…")
    status = await check_username(bot_instance, username)
    await db.update_candidate_status(username, status.value)
    text = (
        f"🔄 Повторная проверка <code>@{username}</code>\n"
        f"Статус: {STATUS_EMOJI[status]} {STATUS_TEXT[status]}"
    )
    await callback.message.answer(text, parse_mode=ParseMode.HTML, reply_markup=result_kb(username))


# ── Статистика ──

@router.callback_query(F.data == "menu:stats")
async def cb_stats(callback: CallbackQuery, state: FSMContext) -> None:
    if not await ensure_auth(callback, state):
        return
    stats = await db.get_stats()
    active = await db.get_active_search()
    free_cnt = await db.count_candidates(status=Status.FREE.value)
    fav_cnt = await db.count_candidates(only_favorites=True)
    total_cand = await db.count_candidates()

    active_text = "нет"
    if active:
        active_text = (
            f"идёт (#{active['id']}, проверено {active['checked']}, "
            f"свободных {active['found_free']})"
        )

    text = (
        "📊 <b>Статистика</b>\n\n"
        f"Всего проверено: {stats.get('total_checked', 0)}\n"
        f"Предварительно свободных: {stats.get('total_free', 0)} (в базе: {free_cnt})\n"
        f"Занятых: {stats.get('total_taken', 0)}\n"
        f"Ошибок проверки: {stats.get('total_errors', 0)}\n"
        f"Поисковых сессий: {stats.get('total_sessions', 0)}\n"
        f"Записей в базе: {total_cand}\n"
        f"В избранном: {fav_cnt}\n"
        f"Активный поиск: {active_text}"
    )
    b = InlineKeyboardBuilder()
    b.row(InlineKeyboardButton(text="🗑 Очистить историю", callback_data="stats:clear"))
    b.row(InlineKeyboardButton(text="◀️ Назад", callback_data="menu:main"))
    try:
        await callback.message.edit_text(text, reply_markup=b.as_markup(), parse_mode=ParseMode.HTML)
    except TelegramBadRequest:
        await callback.message.answer(text, reply_markup=b.as_markup(), parse_mode=ParseMode.HTML)
    await callback.answer()


@router.callback_query(F.data == "stats:clear")
async def cb_clear_stats(callback: CallbackQuery, state: FSMContext) -> None:
    if not await ensure_auth(callback, state):
        return
    await db.clear_history()
    await callback.answer("История очищена (избранное сохранено)")
    await cb_stats(callback, state)


# ── Экспорт ──

@router.callback_query(F.data == "menu:export")
async def cb_export_menu(callback: CallbackQuery, state: FSMContext) -> None:
    if not await ensure_auth(callback, state):
        return
    text = "📁 <b>Экспорт результатов</b>\nВыберите, что экспортировать:"
    try:
        await callback.message.edit_text(text, reply_markup=export_kb(), parse_mode=ParseMode.HTML)
    except TelegramBadRequest:
        await callback.message.answer(text, reply_markup=export_kb(), parse_mode=ParseMode.HTML)
    await callback.answer()


@router.callback_query(F.data.startswith("export:"))
async def cb_do_export(callback: CallbackQuery, state: FSMContext) -> None:
    if not await ensure_auth(callback, state):
        return
    kind = callback.data.split(":")[1]
    if kind == "all":
        items = await db.get_candidates(limit=5000)
        title = "all"
    elif kind == "free":
        items = await db.get_candidates(status=Status.FREE.value, limit=5000)
        title = "free"
    else:
        items = await db.get_candidates(only_favorites=True, limit=5000)
        title = "favorites"

    if not items:
        await callback.answer("Нет данных для экспорта", show_alert=True)
        return

    lines = ["username\tlength\tstatus\tchecked_at"]
    for it in items:
        lines.append(f"{it['username']}\t{it['length']}\t{it['status']}\t{it['checked_at']}")
    content = "\n".join(lines).encode("utf-8")
    filename = f"usernames_{title}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.txt"
    file = BufferedInputFile(content, filename=filename)
    await callback.message.answer_document(file, caption=f"📁 Экспорт: {title} ({len(items)} шт.)")
    await callback.answer()


# ── Мой доступ ──

@router.callback_query(F.data == "menu:access")
async def cb_access(callback: CallbackQuery, state: FSMContext) -> None:
    if not await ensure_auth(callback, state):
        return
    rem = await remaining_seconds(db, callback.from_user.id)
    mins, secs = divmod(rem, 60)
    running = "да" if search_mgr.is_running else "нет"
    text = (
        "🔐 <b>Мой доступ</b>\n\n"
        f"Статус: активен\n"
        f"Осталось: {mins} мин {secs} сек\n"
        f"Поиск сейчас: {running}\n"
        f"Длительность сессии: {SESSION_DURATION_MINUTES} мин\n\n"
        f"После истечения нужно снова ввести код."
    )
    try:
        await callback.message.edit_text(text, reply_markup=back_main_kb(), parse_mode=ParseMode.HTML)
    except TelegramBadRequest:
        await callback.message.answer(text, reply_markup=back_main_kb(), parse_mode=ParseMode.HTML)
    await callback.answer()


# ── Фоллбэк ──

@router.message()
async def fallback(message: Message, state: FSMContext) -> None:
    user_id = message.from_user.id
    if user_id != OWNER_ID:
        await message.answer("🚫 Доступ запрещён.")
        return
    if await is_authorized(db, user_id):
        await message.answer("Используйте кнопки меню.", reply_markup=main_menu_kb())
    else:
        await message.answer("Введите /start для авторизации.")


# ───────────────────────────── Запуск ─────────────────────────────

async def on_startup(bot: Bot) -> None:
    global db, search_mgr, bot_instance
    bot_instance = bot
    db = Database(DB_PATH)
    await db.connect()
    search_mgr = SearchManager(bot, db)
    me = await bot.get_me()
    logger.info("Бот запущен: @%s (id=%s)", me.username, me.id)
    # Восстановление: если была активная сессия поиска — помечаем завершённой
    active = await db.get_active_search()
    if active:
        await db.finish_search_session(active["id"])
        logger.info("Предыдущая поисковая сессия #%s помечена завершённой", active["id"])


async def on_shutdown(bot: Bot) -> None:
    if search_mgr and search_mgr.is_running:
        await search_mgr.stop()
    if db:
        await db.close()
    logger.info("Бот остановлен")


async def main() -> None:
    if not BOT_TOKEN:
        logger.error("BOT_TOKEN не задан. Создайте .env на основе .env.example")
        sys.exit(1)
    if not OWNER_ID:
        logger.error("OWNER_ID не задан. Укажите свой Telegram ID в .env")
        sys.exit(1)

    bot = Bot(token=BOT_TOKEN)
    dp = Dispatcher(storage=MemoryStorage())
    dp.include_router(router)
    dp.startup.register(on_startup)
    dp.shutdown.register(on_shutdown)

    logger.info("Запуск polling…")
    await dp.start_polling(bot, allowed_updates=["message", "callback_query"])


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Остановка по Ctrl+C")

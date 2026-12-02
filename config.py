# config.py — USERNAME FINDER Premium
# Заполните BOT_TOKEN и ACCESS_CODE перед запуском.

import os
from dotenv import load_dotenv

load_dotenv()

# === ОБЯЗАТЕЛЬНО ===
BOT_TOKEN = os.getenv("BOT_TOKEN", "YOUR_BOT_TOKEN_HERE")  # токен от @BotFather
ACCESS_CODE = os.getenv("ACCESS_CODE", "premium2024")     # ваш персональный код доступа

# === ОПЦИОНАЛЬНО ===
DB_PATH = "username_finder.db"
MAX_ACCESS_ATTEMPTS = 5          # попыток ввода кода
ACCESS_LOCK_MINUTES = 30         # блокировка после превышения попыток
DEFAULT_LENGTH = 5
DEFAULT_COUNT = 50
DEFAULT_SPEED = "standard"       # slow / standard / fast

# Лимиты Telegram username
MIN_USERNAME_LEN = 5
MAX_USERNAME_LEN = 32

# Скорости (параллельные задачи + delay между батчами)
SPEED_SETTINGS = {
    "slow":     {"concurrency": 3,  "delay": 1.2},
    "standard": {"concurrency": 6,  "delay": 0.6},
    "fast":     {"concurrency": 10, "delay": 0.25},
}

# User-Agent для запросов
USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/120.0.0.0 Safari/537.36"
)

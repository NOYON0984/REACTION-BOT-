"""Configuration loaded from environment variables, plus deterministic
client fingerprint profiles and safe pacing defaults."""

from __future__ import annotations

import hashlib
import os
import re
from dotenv import load_dotenv

load_dotenv()


def _env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


def _env_int(name: str, default: int, *, minimum: int = 0) -> int:
    raw = os.getenv(name)
    if raw is None:
        return default
    try:
        return max(minimum, int(raw.strip()))
    except ValueError:
        return default


def _env_float(name: str, default: float, *, minimum: float = 0.0) -> float:
    raw = os.getenv(name)
    if raw is None:
        return default
    try:
        return max(minimum, float(raw.strip()))
    except ValueError:
        return default


BOT_TOKEN: str = os.getenv("BOT_TOKEN", "")
SUPABASE_URL: str = os.getenv("SUPABASE_URL", "")
SUPABASE_KEY: str = os.getenv("SUPABASE_KEY", "")
PERMANENT_OWNER_ID: int = int(os.getenv("PERMANENT_OWNER_ID", "6580282480"))
PORT: int = int(os.getenv("PORT", "8080"))
HEALTH_CHECK_INTERVAL: int = int(os.getenv("HEALTH_CHECK_INTERVAL", "300"))

# ------------------------------------------------------------------ #
#  Human-like pacing & adaptive backoff defaults (all optional)       #
# ------------------------------------------------------------------ #
NATURAL_PACING_ENABLED: bool = _env_bool("NATURAL_PACING_ENABLED", True)

# Delay (seconds) between view-increment workers during a sweep.
VIEW_DELAY_MIN: float = _env_float("VIEW_DELAY_MIN", 0.4, minimum=0.1)
VIEW_DELAY_MAX: float = max(VIEW_DELAY_MIN, _env_float("VIEW_DELAY_MAX", 1.1, minimum=0.2))

# Short human reading pause (seconds) between viewing a post and reacting.
READ_PAUSE_MIN: float = _env_float("READ_PAUSE_MIN", 0.35, minimum=0.0)
READ_PAUSE_MAX: float = max(READ_PAUSE_MIN, _env_float("READ_PAUSE_MAX", 1.1, minimum=0.0))

# Delay (seconds) between reacting workers (enforces >= 1.0s baseline safety).
REACT_DELAY_MIN: float = _env_float("REACT_DELAY_MIN", 1.0, minimum=0.8)
REACT_DELAY_MAX: float = max(REACT_DELAY_MIN, _env_float("REACT_DELAY_MAX", 2.5, minimum=1.0))

# Occasional longer natural breather every ~N accounts in larger sweeps (0 = off).
BATCH_PAUSE_EVERY: int = _env_int("BATCH_PAUSE_EVERY", 5, minimum=0)
BATCH_PAUSE_MIN: float = _env_float("BATCH_PAUSE_MIN", 2.0, minimum=0.0)
BATCH_PAUSE_MAX: float = max(BATCH_PAUSE_MIN, _env_float("BATCH_PAUSE_MAX", 4.5, minimum=0.0))

# Adaptive flood/transient stress multiplier cap and decay half-life (seconds).
ADAPTIVE_BACKOFF_MAX_MULT: float = _env_float("ADAPTIVE_BACKOFF_MAX_MULT", 2.5, minimum=1.0)
ADAPTIVE_STRESS_HALFLIFE: float = _env_float("ADAPTIVE_STRESS_HALFLIFE", 600.0, minimum=60.0)

# ------------------------------------------------------------------ #
#  Realistic per-account client fingerprint profiles                  #
# ------------------------------------------------------------------ #
CLIENT_PROFILES: tuple[dict[str, str], ...] = (
    {
        "device_model": "Desktop",
        "system_version": "Windows 10",
        "app_version": "5.2.3-x64",
        "lang_code": "en",
        "system_lang_code": "en-US",
    },
    {
        "device_model": "Desktop",
        "system_version": "Windows 11",
        "app_version": "5.4.1-x64",
        "lang_code": "en",
        "system_lang_code": "en-US",
    },
    {
        "device_model": "MacBook Air",
        "system_version": "macOS 14.5",
        "app_version": "10.14.2",
        "lang_code": "en",
        "system_lang_code": "en-GB",
    },
    {
        "device_model": "MacBook Pro",
        "system_version": "macOS 13.6",
        "app_version": "10.13.1",
        "lang_code": "en",
        "system_lang_code": "en-US",
    },
    {
        "device_model": "Samsung Galaxy S23",
        "system_version": "SDK 34",
        "app_version": "10.14.5",
        "lang_code": "en",
        "system_lang_code": "en-US",
    },
    {
        "device_model": "Samsung Galaxy A54",
        "system_version": "SDK 33",
        "app_version": "10.13.2",
        "lang_code": "en",
        "system_lang_code": "en-GB",
    },
    {
        "device_model": "Google Pixel 8",
        "system_version": "SDK 34",
        "app_version": "10.14.5",
        "lang_code": "en",
        "system_lang_code": "en-US",
    },
    {
        "device_model": "Xiaomi 13",
        "system_version": "SDK 33",
        "app_version": "10.12.0",
        "lang_code": "en",
        "system_lang_code": "en-US",
    },
    {
        "device_model": "iPhone 14 Pro",
        "system_version": "17.5.1",
        "app_version": "10.14.3",
        "lang_code": "en",
        "system_lang_code": "en-US",
    },
    {
        "device_model": "iPhone 15",
        "system_version": "17.6",
        "app_version": "10.15.0",
        "lang_code": "en",
        "system_lang_code": "en-GB",
    },
)


def build_client_profile_seed(
    phone: str | None = None,
    api_id: int | str | None = None,
    account_id: str | None = None,
) -> str:
    """Build a stable normalized seed so the same account always maps to
    the same device fingerprint across login, rebind, and reactor runtime."""
    if phone:
        clean_phone = re.sub(r"[\s\-\(\)]", "", str(phone).strip())
        if clean_phone:
            return f"phone:{clean_phone}"
    if account_id:
        return f"acc:{account_id}"
    if api_id is not None:
        return f"api:{str(api_id).strip()}"
    return "default"


def get_client_profile(
    seed: str | None = None,
    *,
    phone: str | None = None,
    api_id: int | str | None = None,
    account_id: str | None = None,
) -> dict[str, str]:
    """Deterministically select a realistic Telegram client profile for an account."""
    key = seed or build_client_profile_seed(phone=phone, api_id=api_id, account_id=account_id)
    digest = hashlib.sha256(key.encode("utf-8")).digest()
    idx = int.from_bytes(digest[:4], "big") % len(CLIENT_PROFILES)
    return dict(CLIENT_PROFILES[idx])

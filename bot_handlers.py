"""100 % Inline-Keyboard-driven Telegram bot UI  (v8).

v8 changes
──────────
• **Smart Account Add with Dual Session Options**: after entering name,
  API ID, and API Hash the wizard presents a choice:
  – 📋 *Manual Session Paste* (legacy string-session input).
  – ⚡ *Auto Session Generator* (built-in: phone → OTP → optional 2FA
    → extracts StringSession automatically).
• **Interactive Account Rebind** (``🔄 Rebind`` button): shows stored
  details (never the session string), tests the existing session, and
  if it's dead re-authenticates in-place with OTP / 2FA flow.
• Temporary Telethon clients used during auto-gen and rebind are cleaned
  up on cancel, error, or success via ``_cleanup_temp_client()``.

Preserved from v7
──────────────────
• 👑 Master Account UI, ⚡ Instant Reaction, channel link / @username
  resolution, admin @username resolution, emoji management, admin
  panel, role management, /addadmin command.
"""

from __future__ import annotations

import asyncio
import logging
import re
import time
from typing import Any

from telethon import TelegramClient
from telethon.errors import (
    ApiIdInvalidError,
    AuthKeyUnregisteredError,
    AuthRestartError,
    FloodWaitError,
    PasswordHashInvalidError,
    PhoneCodeExpiredError,
    PhoneCodeInvalidError,
    PhoneNumberBannedError,
    PhoneNumberInvalidError,
    SessionPasswordNeededError,
    UserDeactivatedBanError,
)
try:
    from telethon.errors import SendCodeUnavailableError
except ImportError:
    class SendCodeUnavailableError(Exception):  # type: ignore[no-redef]
        """Fallback placeholder if Telethon version lacks SendCodeUnavailableError."""
try:
    from telethon.errors import ApiIdPublishedFloodError
except ImportError:
    class ApiIdPublishedFloodError(Exception):  # type: ignore[no-redef]
        """Fallback placeholder if Telethon version lacks ApiIdPublishedFloodError."""
from telethon.sessions import StringSession

from telegram import (
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Update,
)
from telegram.error import BadRequest
from telegram.ext import (
    Application,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)

from config import PERMANENT_OWNER_ID, get_client_profile
from database import Database
from reactor import Reactor

log = logging.getLogger(__name__)

# Timeout for Telethon RPC inside the bot flows.
_TEL_TIMEOUT = 20.0

# Minimum seconds between OTP send and Resend OTP clicks (prevents spam/FloodWait).
_OTP_RESEND_COOLDOWN = 30.0

# ------------------------------------------------------------------ #
#  In-memory user states  (keyed by ``user_id``)                     #
# ------------------------------------------------------------------ #
# States: reg_name, reg_api_id, reg_api_hash, reg_session_choice,
#         reg_session, reg_auto_phone, reg_auto_otp, reg_auto_2fa,
#         rebind_otp, rebind_2fa,
#         check, add_channel, add_emoji, add_role_user, add_role_select,
#         instant_react

user_states: dict[int, dict[str, Any]] = {}

# Guard against concurrent OTP send/resend/sign-in calls for the same user.
_otp_in_flight: set[int] = set()

# Module-level references – set once by ``setup_handlers``.
db: Database = None  # type: ignore[assignment]
reactor: Reactor = None  # type: ignore[assignment]


# ================================================================== #
#  Temp-client cleanup & OTP flow helpers                             #
# ================================================================== #

async def _disconnect_quietly(client: TelegramClient | None) -> None:
    """Safely disconnect a temporary Telethon client without raising."""
    if client is not None:
        try:
            await asyncio.wait_for(client.disconnect(), timeout=5.0)
        except Exception:
            pass


async def _cleanup_temp_client(user_id: int) -> None:
    """Disconnect and discard any temporary Telethon client stored in
    the user's state (used during auto-gen and rebind flows)."""
    state = user_states.get(user_id)
    if state is None:
        return
    client: TelegramClient | None = state["data"].pop("_client", None)
    await _disconnect_quietly(client)


async def _clear_otp_temp_state(user_id: int) -> None:
    """Clean slate before starting a fresh OTP send: disconnect any existing
    temp client and wipe leftover phone/phone_code_hash/timestamp keys while
    preserving registration credentials (name, api_id, api_hash)."""
    await _cleanup_temp_client(user_id)
    state = user_states.get(user_id)
    if state is None:
        return
    data = state.get("data")
    if isinstance(data, dict):
        data.pop("phone_code_hash", None)
        data.pop("phone", None)
        data.pop("_last_otp_ts", None)


async def _reset_user_state(user_id: int) -> None:
    """Clean up temp Telethon client, restore any rename exclusion, and pop state."""
    await _clear_otp_temp_state(user_id)
    state = user_states.pop(user_id, None)
    if state and state.get("step") == "rename_account":
        acc_id = state.get("data", {}).get("account_id")
        if acc_id:
            reactor.include_account(acc_id)


def _validate_api_credentials(api_id_raw: Any, api_hash_raw: Any) -> tuple[int, str] | None:
    """Validate that api_id is a strictly positive ASCII integer and api_hash
    is a non-empty string with no whitespace."""
    id_str = str(api_id_raw or "").strip()
    hash_str = str(api_hash_raw or "").strip()
    if not id_str.isascii() or not id_str.isdigit():
        return None
    api_id = int(id_str)
    if api_id <= 0:
        return None
    if not hash_str or any(c.isspace() for c in hash_str):
        return None
    return api_id, hash_str


def _sanitize_phone(raw: str | None) -> str | None:
    """Strip spaces, dashes, and parentheses; validate international +<digits> format."""
    if not raw:
        return None
    cleaned = re.sub(r"[\s\-\(\)]", "", raw.strip())
    if not re.fullmatch(r"\+\d{6,15}", cleaned):
        return None
    return cleaned


def _create_temp_client(
    api_id: int | str,
    api_hash: str,
    session_str: str = "",
    *,
    phone: str | None = None,
    account_id: str | None = None,
) -> TelegramClient:
    """Build a temporary Telethon client with a deterministic, realistic
    per-account fingerprint matching reactor.py so Telegram does not drop OTP
    delivery or see a sudden device jump right after login."""
    profile = get_client_profile(phone=phone, api_id=api_id, account_id=account_id)
    return TelegramClient(
        StringSession(session_str) if session_str else StringSession(),
        int(api_id),
        api_hash,
        receive_updates=False,
        **profile,
    )


def _describe_code_delivery(sent: Any) -> str:
    """Return a user-friendly description of where Telegram delivered the OTP."""
    sent_type = getattr(sent, "type", None)
    type_name = sent_type.__class__.__name__ if sent_type is not None else "Unknown"
    mapping = {
        "SentCodeTypeApp": "📱 Telegram App (check your Telegram messages on another logged-in device)",
        "SentCodeTypeSms": "💬 SMS (check your phone's text messages)",
        "SentCodeTypeFirebaseSms": "💬 SMS (check your phone's text messages)",
        "SentCodeTypeFragmentSms": "💬 Fragment SMS",
        "SentCodeTypeCall": "📞 Phone Call",
        "SentCodeTypeFlashCall": "📞 Flash Phone Call",
        "SentCodeTypeMissedCall": "📞 Missed Phone Call",
        "SentCodeTypeEmailCode": "📧 Email",
    }
    return mapping.get(type_name, f"Telegram (`{type_name}`)")


def _otp_prompt_text(phone: str, sent: Any, *, resent: bool = False) -> str:
    """Build the OTP entry prompt with delivery method, anti-expiry, and anti-spam instructions."""
    delivery = _describe_code_delivery(sent)
    header = "🔄 *OTP Resent!*" if resent else "🔐 *OTP Sent!*"
    return (
        f"{header}\n\n"
        f"• *Phone:* `{phone}`\n"
        f"• *Delivery:* {delivery}\n\n"
        "⚠️ *IMPORTANT — Read Before Replying:*\n"
        "1. Do *NOT* send the plain code (like `12345`) directly in chat — "
        "Telegram automatically invalidates login codes shared as plain digits!\n"
        "2. Enter the digits separated by spaces or dashes — e.g. `1 2 3 4 5` or `12-34-5`.\n"
        "3. Do *NOT* spam *Resend OTP* — wait 30–60 seconds so you don't invalidate "
        "your active code or trigger a Telegram FloodWait.\n\n"
        "💡 _Type /cancel to abort._"
    )


def _otp_kb(resend_cb: str, cancel_cb: str) -> InlineKeyboardMarkup:
    """Inline keyboard shown during OTP verification (Resend + Cancel)."""
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("🔄 Resend OTP", callback_data=resend_cb)],
        [InlineKeyboardButton("❌ Cancel", callback_data=cancel_cb)],
    ])


def _format_wait_duration(seconds: int) -> tuple[str, str]:
    """Return human-readable (English, Bangla) duration strings for FloodWait."""
    sec = max(1, int(seconds))
    if sec >= 60:
        mins, rem = divmod(sec, 60)
        if rem:
            en = f"{sec}s (~{mins}m {rem}s)"
            bn = f"{sec} সেকেন্ড (প্রায় {mins} মিনিট {rem} সেকেন্ড)"
        else:
            en = f"{sec}s ({mins}m)"
            bn = f"{sec} সেকেন্ড ({mins} মিনিট)"
        return en, bn
    return f"{sec}s", f"{sec} সেকেন্ড"


def _is_otp_options_exhausted(exc: Exception) -> bool:
    """Return True if *exc* indicates Telegram exhausted all OTP delivery options."""
    if isinstance(exc, SendCodeUnavailableError):
        return True
    msg = str(exc).lower()
    return (
        "all available options for this type of number were already used" in msg
        or "all available options" in msg
        or "send_code_unavailable" in msg
    )


def _format_otp_error(exc: Exception, *, is_resend: bool = False) -> str:
    """Return a clear, actionable bilingual (Technical + Bangla meaning + next steps)
    error message without exposing raw Telethon RPC/InvokeWithoutUpdatesRequest dumps."""
    if _is_otp_options_exhausted(exc):
        return (
            "⚠️ *OTP Delivery Options Exhausted*\n"
            "Telegram reported that all OTP delivery methods for this number were temporarily used up.\n\n"
            "*বাংলা অর্থ:* টেলিগ্রাম থেকে এই নাম্বারে কোড পাঠানোর সব অপশন (App / SMS / Call) সাময়িকভাবে শেষ হয়ে গেছে।\n\n"
            "*করণীয়:*\n"
            "• ⏳ কিছু সময় অপেক্ষা করে আবার এই নাম্বারে চেষ্টা করুন।\n"
            "• 📱 আপনার অফিসিয়াল Telegram অ্যাপে কোনো কোড এসেছে কিনা চেক করুন।\n"
            "• 🔑 পরে ভিন্ন *API ID / API Hash* বা ভিন্ন নেটওয়ার্ক দিয়ে চেষ্টা করুন।\n"
            "• 📋 অথবা আগে তৈরি করা `StringSession` দিয়ে *Manual Session Paste* অপশন ব্যবহার করুন।\n\n"
            "💡 _আগে কোনো কোড পেয়ে থাকলে স্পেস বা ড্যাশ দিয়ে (যেমন: `12-34-5`) পাঠাতে পারেন, অথবা Cancel / Back চাপুন।_"
        )
    if isinstance(exc, FloodWaitError):
        wait_en, wait_bn = _format_wait_duration(exc.seconds)
        return (
            f"⏳ *Telegram Rate Limit (FloodWait: {wait_en})*\n"
            "Telegram temporarily rate-limited authentication requests.\n\n"
            f"*বাংলা অর্থ:* অল্প সময়ে বেশি রিকোয়েস্ট পাঠানোর কারণে টেলিগ্রাম সাময়িকভাবে লিমিট (FloodWait) দিয়েছে। আপনাকে অন্তত *{wait_bn}* অপেক্ষা করতে হবে।\n\n"
            "*করণীয়:*\n"
            f"• ⏳ অন্তত *{wait_bn}* অপেক্ষা করে আবার চেষ্টা করুন (বারবার Resend চাপবেন না)।\n"
            "• 📋 অথবা *Manual Session Paste* দিয়ে আগে তৈরি করা `StringSession` ব্যবহার করুন।"
        )
    if isinstance(exc, PhoneCodeInvalidError):
        return (
            "❌ *Invalid OTP Code*\n"
            "The verification code you entered does not match.\n\n"
            "*বাংলা অর্থ:* আপনি যে OTP কোডটি দিয়েছেন সেটি ভুল।\n\n"
            "*করণীয়:*\n"
            "• 🔍 Telegram অ্যাপ বা SMS-এ আসা সর্বশেষ কোডটি ভালোভাবে মিলিয়ে নিন।\n"
            "• ✍️ কোডটি স্পেস বা ড্যাশ দিয়ে আলাদা করে আবার পাঠান (যেমন: `1 2 3 4 5` বা `12-34-5`)।"
        )
    if isinstance(exc, PhoneCodeExpiredError):
        return (
            "⚠️ *OTP Code Expired*\n"
            "The verification code has expired or was invalidated by Telegram.\n\n"
            "*বাংলা অর্থ:* এই OTP কোডটির মেয়াদ শেষ হয়ে গেছে (অথবা সরাসরি চ্যাটে সাধারণ সংখ্যার মতো পাঠানোয় টেলিগ্রাম নিরাপত্তার কারণে কোডটি বাতিল করে দিয়েছে)।\n\n"
            "*করণীয়:*\n"
            "• 🔄 নতুন কোড পেতে *Resend OTP* চাপুন অথবা নতুন করে লগইন শুরু করুন।\n"
            "• ✍️ নতুন কোড পেলে অবশ্যই স্পেস বা ড্যাশ দিয়ে পাঠান (যেমন: `12-34-5`), সরাসরি `12345` লিখবেন না।"
        )
    if isinstance(exc, PasswordHashInvalidError):
        return (
            "❌ *Incorrect 2FA Password*\n"
            "Telegram rejected the Two-Step Verification cloud password.\n\n"
            "*বাংলা অর্থ:* আপনার দেওয়া Two-Step Verification (2FA) ক্লাউড পাসওয়ার্ডটি সঠিক নয়।\n\n"
            "*করণীয়:*\n"
            "• 🔑 বড়/ছোট হাতের অক্ষর ও স্পেস মিলিয়ে সঠিক 2FA পাসওয়ার্ডটি আবার লিখুন।\n"
            "• ⚙️ পাসওয়ার্ড ভুলে গিয়ে থাকলে Telegram অ্যাপের Settings → Privacy & Security থেকে রিসেট করে নিন।"
        )
    if isinstance(exc, PhoneNumberInvalidError):
        return (
            "❌ *Invalid Phone Number*\n"
            "Telegram rejected this phone number format.\n\n"
            "*বাংলা অর্থ:* দেওয়া ফোন নাম্বারটির ফরম্যাট সঠিক নয় বা টেলিগ্রাম নাম্বারটি গ্রহণ করেনি।\n\n"
            "*করণীয়:*\n"
            "• 📞 অবশ্যই কান্ট্রি কোডসহ `+` দিয়ে পুরো নাম্বার লিখুন (যেমন: `+8801712345678`)।\n"
            "• 🔍 কোনো ভুল ডিজিট আছে কিনা যাচাই করে আবার পাঠান।"
        )
    if isinstance(exc, PhoneNumberBannedError):
        return (
            "❌ *Phone Number Banned*\n"
            "This phone number is banned or restricted on Telegram.\n\n"
            "*বাংলা অর্থ:* এই ফোন নাম্বারটি টেলিগ্রামে ব্যান বা সীমাবদ্ধ (Banned/Restricted) করা আছে।\n\n"
            "*করণীয়:*\n"
            "• 📱 এই নাম্বার দিয়ে লগইন করা যাবে না — অন্য একটি সক্রিয় টেলিগ্রাম নাম্বার ব্যবহার করুন।\n"
            "• 🛟 ব্যান তুলতে চাইলে অফিসিয়াল Telegram সাপোর্টে যোগাযোগ করুন।"
        )
    if isinstance(exc, (ApiIdInvalidError, ApiIdPublishedFloodError)):
        return (
            "❌ *Invalid or Restricted API ID / API Hash*\n"
            "Telegram rejected or restricted these API credentials.\n\n"
            "*বাংলা অর্থ:* আপনার দেওয়া `API ID` বা `API Hash` ভুল, অথবা টেলিগ্রাম এই API ক্রেডেনশিয়ালটি সীমাবদ্ধ (Restricted) করেছে।\n\n"
            "*করণীয়:*\n"
            "• 🔑 https://my.telegram.org এ গিয়ে আপনার `API ID` এবং `API Hash` হুবহু মিলিয়ে নিন।\n"
            "• 🆕 পাবলিক/শেয়ার্ড API ID হলে নিজের অ্যাকাউন্ট থেকে তৈরি নতুন `API ID / API Hash` ব্যবহার করুন।"
        )
    if isinstance(exc, AuthRestartError):
        return (
            "⚠️ *Authorization Restart Required*\n"
            "Telegram requested a fresh authorization session.\n\n"
            "*বাংলা অর্থ:* টেলিগ্রাম সার্ভার এই লগইন প্রক্রিয়াটি নতুন করে শুরু করতে বলেছে।\n\n"
            "*করণীয়:*\n"
            "• 🔄 কিছু সেকেন্ড অপেক্ষা করে আবার নতুন করে অ্যাকাউন্ট যোগ বা রিবাইন্ড শুরু করুন।"
        )
    if isinstance(exc, (asyncio.TimeoutError, ConnectionError, OSError)):
        return (
            "🌐 *Connection Timed Out / Network Error*\n"
            "Could not reach Telegram servers in time or the connection dropped.\n\n"
            "*বাংলা অর্থ:* নেটওয়ার্ক বা সার্ভারের ধীরগতির কারণে টেলিগ্রাম সার্ভারের সাথে সংযোগ বিচ্ছিন্ন হয়েছে বা সময় শেষ (Timeout) হয়ে গেছে।\n\n"
            "*করণীয়:*\n"
            "• 📶 ইন্টারনেট সংযোগ ও সার্ভারের অবস্থা চেক করুন।\n"
            "• 🔄 কিছুক্ষণ পর আবার চেষ্টা করুন।"
        )
    if is_resend:
        return (
            "⚠️ *Unable to Resend OTP*\n"
            "Telegram could not deliver another OTP for this number right now.\n\n"
            "*বাংলা অর্থ:* এই মুহূর্তে টেলিগ্রাম এই নাম্বারে পুনরায় OTP পাঠাতে পারেনি (কোড পাঠানোর অপশন সাময়িকভাবে শেষ বা সীমাবদ্ধ হতে পারে)।\n\n"
            "*করণীয়:*\n"
            "• ⏳ কিছু সময় অপেক্ষা করে আবার চেষ্টা করুন এবং অফিসিয়াল Telegram অ্যাপ চেক করুন।\n"
            "• ✍️ আগে কোনো কোড পেয়ে থাকলে স্পেস বা ড্যাশ দিয়ে (যেমন: `12-34-5`) পাঠাতে পারেন।\n"
            "• 📋 অথবা ভিন্ন *API ID / API Hash* ব্যবহার করুন কিংবা *Manual Session Paste* বেছে নিন।"
        )
    # Strip verbose Telethon RPC "(caused by InvokeWithoutUpdatesRequest(...))" tails.
    cleaned = re.sub(r"\s*\(caused by .*\)$", "", str(exc)).strip()
    safe_err = (cleaned or type(exc).__name__).replace("`", "'")
    return (
        f"❌ *Authentication Error:* `{safe_err}`\n\n"
        "*বাংলা অর্থ:* একটি অপ্রত্যাশিত ত্রুটির কারণে লগইন বা OTP প্রক্রিয়া সম্পন্ন করা যায়নি।\n\n"
        "*করণীয়:*\n"
        "• 🔍 আপনার ইন্টারনেট সংযোগ, `API ID / API Hash` এবং ফোন নাম্বার ঠিক আছে কিনা যাচাই করুন।\n"
        "• 🔄 কিছুক্ষণ পর আবার চেষ্টা করুন, অথবা *Manual Session Paste* অপশন ব্যবহার করুন।"
    )


async def _resend_otp_code(client: TelegramClient, phone: str) -> Any:
    """Resend an OTP code on an existing client, trying force_sms=True first
    and falling back to a fresh send_code_request only when SMS resend is
    unsupported (never retrying when options are already exhausted)."""
    if not client.is_connected():
        await asyncio.wait_for(client.connect(), timeout=_TEL_TIMEOUT)
    try:
        return await asyncio.wait_for(
            client.send_code_request(phone, force_sms=True),
            timeout=_TEL_TIMEOUT,
        )
    except (
        SendCodeUnavailableError,
        PhoneCodeExpiredError,
        PhoneNumberInvalidError,
        PhoneNumberBannedError,
        ApiIdInvalidError,
        ApiIdPublishedFloodError,
        AuthRestartError,
        FloodWaitError,
        asyncio.TimeoutError,
        ConnectionError,
        OSError,
    ):
        raise
    except Exception as e:
        if _is_otp_options_exhausted(e):
            raise
        log.warning("Resend with force_sms=True failed (%s); falling back to standard send_code_request", e)
        return await asyncio.wait_for(
            client.send_code_request(phone),
            timeout=_TEL_TIMEOUT,
        )


# ================================================================== #
#  Role helpers                                                       #
# ================================================================== #

_ROLE_ICON = {"owner": "👑", "admin": "🛡️", "moderator": "👁️"}


def _is_permanent_owner(user_id: int) -> bool:
    return user_id == PERMANENT_OWNER_ID


def _get_role(user_id: int) -> str | None:
    """Return ``'owner'``, ``'admin'``, ``'moderator'``, or ``None``."""
    if _is_permanent_owner(user_id):
        return "owner"
    return db.get_role_for_user(user_id)


def _is_authorized(user_id: int) -> bool:
    return _get_role(user_id) is not None


def _can_manage_roles(user_id: int) -> bool:
    return _get_role(user_id) == "owner"


def _can_manage_accounts(user_id: int) -> bool:
    """Owner and Admin can add / delete / check accounts."""
    return _get_role(user_id) in ("owner", "admin")


# Moderator+ can manage channels and emojis.
def _can_manage_channels(user_id: int) -> bool:
    return _get_role(user_id) in ("owner", "admin", "moderator")


# ================================================================== #
#  Keyboard builders                                                  #
# ================================================================== #

def _back_button(target: str = "main") -> InlineKeyboardButton:
    return InlineKeyboardButton("⬅️ Back", callback_data=target)


def _main_menu_kb(user_id: int) -> InlineKeyboardMarkup:
    role = _get_role(user_id)
    rows: list[list[InlineKeyboardButton]] = [
        [InlineKeyboardButton("📱 Accounts", callback_data="accounts")],
        [InlineKeyboardButton("📡 Channels", callback_data="channels")],
        [InlineKeyboardButton("😀 Emojis", callback_data="emojis")],
        [InlineKeyboardButton("⚡ Instant Reaction", callback_data="instant_react")],
        [InlineKeyboardButton("📊 Analytics", callback_data="stats")],
    ]
    if role == "owner":
        rows.append([InlineKeyboardButton("👑 Admins", callback_data="admins")])
    rows.append([InlineKeyboardButton("📖 Help Guide", callback_data="help")])
    return InlineKeyboardMarkup(rows)


# ── Accounts ────────────────────────────────────────────────────── #

def _accounts_kb(accounts: list[dict], can_add: bool, is_owner: bool = False) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []
    for acc in accounts:
        if acc.get("is_master"):
            icon = "👑"
        elif acc["status"] == "active":
            icon = "🟢"
        else:
            icon = "🔴"
        rows.append(
            [InlineKeyboardButton(f"{icon} {acc['name']}", callback_data=f"acc:{acc['id']}")]
        )
    if can_add:
        rows.append([InlineKeyboardButton("➕ Add Account", callback_data="acc_add")])
        rows.append([InlineKeyboardButton("⚡ Rebind All Accounts", callback_data="acc_rebind_all")])
    if is_owner:
        rows.append([InlineKeyboardButton("🔄 Change All Account Names (Random Unique)", callback_data="acc_rename_all")])
    rows.append([_back_button()])
    return InlineKeyboardMarkup(rows)


def _account_detail_kb(
    acc_id: str, can_manage: bool, is_master: bool = False, is_owner: bool = False
) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []
    if can_manage:
        rows.append(
            [
                InlineKeyboardButton("Check 🔍", callback_data=f"acc_chk:{acc_id}"),
                InlineKeyboardButton("Delete 🗑️", callback_data=f"acc_del:{acc_id}"),
            ]
        )
        rows.append(
            [InlineKeyboardButton("🔄 Rebind", callback_data=f"acc_rebind:{acc_id}")]
        )
        if is_owner:
            rows.append(
                [InlineKeyboardButton("✏️ Edit This Account Name", callback_data=f"acc_rename:{acc_id}")]
            )
        if not is_master:
            rows.append(
                [InlineKeyboardButton("👑 Set as Master", callback_data=f"acc_master:{acc_id}")]
            )
    rows.append([_back_button("accounts")])
    return InlineKeyboardMarkup(rows)


# ── Channels ────────────────────────────────────────────────────── #

def _channels_kb(channels: list[dict]) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []
    for ch in channels:
        rows.append(
            [InlineKeyboardButton(f"📡 {ch['channel_name']}", callback_data=f"ch:{ch['id']}")]
        )
    rows.append([InlineKeyboardButton("➕ Add Channel", callback_data="ch_add")])
    rows.append([InlineKeyboardButton("🔗 Join All Accounts", callback_data="ch_join_all")])
    rows.append([_back_button()])
    return InlineKeyboardMarkup(rows)


def _channel_detail_kb(ch_id: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        [
            [InlineKeyboardButton("🎛️ Control View & Reaction", callback_data=f"ch_ctrl:{ch_id}")],
            [InlineKeyboardButton("🗑️ Remove Channel", callback_data=f"ch_del:{ch_id}")],
            [_back_button("channels")],
        ]
    )


def _channel_ctrl_kb(ch_id: str, random_view: bool, random_react: bool) -> InlineKeyboardMarkup:
    v_btn = f"👁️ Random View: {'ON' if random_view else 'OFF'}"
    r_btn = f"⚡ Random Reaction: {'ON' if random_react else 'OFF'}"
    return InlineKeyboardMarkup(
        [
            [InlineKeyboardButton(v_btn, callback_data=f"ch_tog_v:{ch_id}")],
            [InlineKeyboardButton(r_btn, callback_data=f"ch_tog_r:{ch_id}")],
            [_back_button(f"ch:{ch_id}")],
        ]
    )


# ── Emojis ──────────────────────────────────────────────────────── #

def _emojis_kb(emojis: list[dict]) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []
    row: list[InlineKeyboardButton] = []
    for em in emojis:
        row.append(InlineKeyboardButton(em["emoji"], callback_data=f"em:{em['id']}"))
        if len(row) == 5:
            rows.append(row)
            row = []
    if row:
        rows.append(row)
    rows.append([InlineKeyboardButton("➕ Add Emoji", callback_data="em_add")])
    rows.append([_back_button()])
    return InlineKeyboardMarkup(rows)


# ── Confirm ─────────────────────────────────────────────────────── #

def _confirm_delete_kb(prefix: str, item_id: str, back_target: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton("✅ Yes, delete", callback_data=f"{prefix}_y:{item_id}"),
                InlineKeyboardButton("❌ Cancel", callback_data=back_target),
            ]
        ]
    )


# ── Admin panel ─────────────────────────────────────────────────── #

def _admins_kb(roles: list[dict]) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = []
    for r in roles:
        icon = _ROLE_ICON.get(r["role"], "👤")
        rows.append(
            [InlineKeyboardButton(f"{icon} {r['user_id']}  ({r['role']})", callback_data=f"adm:{r['id']}")]
        )
    rows.append([InlineKeyboardButton("➕ Add User", callback_data="adm_add")])
    rows.append([_back_button()])
    return InlineKeyboardMarkup(rows)


def _admin_detail_kb(role_id: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        [
            [InlineKeyboardButton("🗑️ Revoke", callback_data=f"adm_del:{role_id}")],
            [_back_button("admins")],
        ]
    )


def _role_select_kb() -> InlineKeyboardMarkup:
    """Shown after the owner enters a user ID – pick admin or moderator."""
    return InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton("🛡️ Admin", callback_data="set_role:admin"),
                InlineKeyboardButton("👁️ Moderator", callback_data="set_role:moderator"),
            ],
            [InlineKeyboardButton("❌ Cancel", callback_data="admins")],
        ]
    )


# ── Analytics / Stats ──────────────────────────────────────────── #

def _stats_main_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton("📊 Summary", callback_data="stats_summary"),
                InlineKeyboardButton("🛠️ Error Logs", callback_data="stats_errors"),
            ],
            [
                InlineKeyboardButton("🔄 Refresh", callback_data="stats"),
                InlineKeyboardButton("🗑️ Clear Old Logs", callback_data="stats_clear"),
            ],
            [_back_button()],
        ]
    )


def _stats_nav_kb(current: str) -> InlineKeyboardMarkup:
    """Navigation bar shown inside summary / error views."""
    rows: list[list[InlineKeyboardButton]] = []
    if current == "summary":
        rows.append([InlineKeyboardButton("🛠️ Switch to Error Logs", callback_data="stats_errors")])
        rows.append([InlineKeyboardButton("🔄 Refresh", callback_data="stats_summary")])
    else:
        rows.append([InlineKeyboardButton("📊 Switch to Summary", callback_data="stats_summary")])
        rows.append([InlineKeyboardButton("🔄 Refresh", callback_data="stats_errors")])
    rows.append([_back_button("stats")])
    return InlineKeyboardMarkup(rows)


# ── Session choice (during registration) ───────────────────────── #

def _session_choice_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        [
            [InlineKeyboardButton("📋 Manual Session Paste", callback_data="acc_add_manual")],
            [InlineKeyboardButton("⚡ Auto Session Generator", callback_data="acc_add_auto")],
            [InlineKeyboardButton("❌ Cancel", callback_data="accounts")],
        ]
    )


# ================================================================== #
#  Help text                                                          #
# ================================================================== #

_HELP_TEXT = (
    "📖 *Auto-Reaction Bot — User Guide*\n"
    "━━━━━━━━━━━━━━━━━━━━\n\n"

    "*👑 Role Permissions*\n"
    "• *Owner* — full control, manage admins & moderators.\n"
    "• *Admin* 🛡️ — manage accounts, channels, emojis.\n"
    "• *Moderator* 👁️ — add channels & emojis, view accounts (read-only).\n\n"

    "*👑 Master / Worker Accounts*\n"
    "• Set one account as *Master* via the account detail page.\n"
    "• The Master account monitors target channels for new posts.\n"
    "• When a new post is detected, ALL accounts (Master + Workers) react.\n"
    "• Only one Master can be active at a time.\n"
    "• The Master auto-joins new channels when they are added.\n\n"

    "*📱 Adding Accounts*\n"
    "1. Go to https://my.telegram.org → log in → create an app.\n"
    "2. Note your *API ID* and *API Hash*.\n"
    "3. Tap *📱 Accounts → ➕ Add Account* and enter Name, API ID, API Hash.\n"
    "4. Choose a session method:\n"
    "   • *📋 Manual Paste* — paste an existing StringSession.\n"
    "   • *⚡ Auto Generator* — enter your phone number, receive OTP "
    "in Telegram, and the bot generates the session for you.\n\n"

    "*🔄 Account Rebind*\n"
    "• If an account's session expires, tap its name → *🔄 Rebind*.\n"
    "• The bot tests the existing session and, if expired, walks you "
    "through a fresh OTP / 2FA login without deleting the account.\n\n"

    "*📡 Adding Target Channels*\n"
    "1. Tap *📡 Channels → ➕ Add Channel*.\n"
    "2. Send a channel link, @username, or numeric ID:\n"
    "   • `https://t.me/mychannel`\n"
    "   • `@mychannel`\n"
    "   • `-1001234567890 My Channel`\n"
    "3. The bot resolves the entity automatically.\n"
    "4. The Master account auto-joins the channel.\n\n"

    "*⚡ Instant Reaction*\n"
    "• Tap *⚡ Instant Reaction* in the main menu.\n"
    "• Send any post link (e.g. `https://t.me/channel/123`).\n"
    "• ALL active accounts will instantly react — no pre-registration needed.\n\n"

    "*😀 Managing Reaction Emojis*\n"
    "• Tap *😀 Emojis → ➕ Add Emoji* and send a single emoji.\n"
    "• Tap any listed emoji to remove it.\n"
    "• Only emojis that Telegram allows as reactions will work "
    "(👍 ❤️ 🔥 🎉 😢 etc.).\n\n"

    "*🔒 Security & Rate-Limit Tips*\n"
    "• Never share your Session String.\n"
    "• Keep fewer than 5 accounts to stay under Telegram's radar.\n"
    "• 1-second gap between accounts is enforced — do *not* lower it.\n"
    "• FloodWait → account auto-cools down, no action needed.\n"
    "• 🔴 Health alerts are sent to the Owner if a session expires.\n\n"

    "*⌨️ Quick Commands*\n"
    "• /start — open the main menu.\n"
    "• /addadmin `<user_id or @username>` `[admin|moderator]` — (Owner only) assign a role."
)


# ================================================================== #
#  /start and /cancel commands                                        #
# ================================================================== #

async def cmd_start(update: Update, _ctx: ContextTypes.DEFAULT_TYPE) -> None:
    user_id = update.effective_user.id  # type: ignore[union-attr]
    if not _is_authorized(user_id):
        await update.message.reply_text("⛔ You are not authorised to use this bot.")  # type: ignore[union-attr]
        return
    await _reset_user_state(user_id)
    await update.message.reply_text(  # type: ignore[union-attr]
        "🤖 *Auto-Reaction Bot*\n\nSelect an option:",
        reply_markup=_main_menu_kb(user_id),
        parse_mode="Markdown",
    )


async def cmd_cancel(update: Update, _ctx: ContextTypes.DEFAULT_TYPE) -> None:
    """Cancel any active flow and return to main menu."""
    user_id = update.effective_user.id  # type: ignore[union-attr]
    await _reset_user_state(user_id)
    await update.message.reply_text(  # type: ignore[union-attr]
        "❌ Cancelled. Tap /start to return to the main menu.",
    )


async def cmd_stats(update: Update, _ctx: ContextTypes.DEFAULT_TYPE) -> None:
    """/stats — open the analytics dashboard."""
    user_id = update.effective_user.id  # type: ignore[union-attr]
    if not _is_authorized(user_id):
        await update.message.reply_text("⛔ You are not authorised to use this bot.")  # type: ignore[union-attr]
        return
    summary = db.get_reaction_summary(today_only=True)
    active_count = len(reactor.clients)
    total = summary["total_success"] + summary["total_failed"]
    rate = (
        f"{summary['total_success'] * 100 / total:.1f}%"
        if total > 0
        else "N/A"
    )
    text = (
        "📊 *Analytics Dashboard*\n\n"
        f"📌 Posts handled today: *{summary['total_posts']}*\n"
        f"✅ Success: *{summary['total_success']}*  |  "
        f"❌ Failed: *{summary['total_failed']}*\n"
        f"📈 Success rate: *{rate}*\n"
        f"👥 Active accounts: *{active_count}*\n\n"
        "Choose a view:"
    )
    await update.message.reply_text(  # type: ignore[union-attr]
        text,
        reply_markup=_stats_main_kb(),
        parse_mode="Markdown",
    )


# ================================================================== #
#  /addadmin command  (owner only – accepts @username)                #
# ================================================================== #

async def cmd_addadmin(update: Update, _ctx: ContextTypes.DEFAULT_TYPE) -> None:
    """Usage: ``/addadmin <user_id or @username> [admin|moderator]``"""
    msg = update.message
    assert msg is not None
    user_id = msg.from_user.id  # type: ignore[union-attr]

    if not _can_manage_roles(user_id):
        await msg.reply_text("⛔ Owner only.")
        return

    parts = (msg.text or "").split()
    if len(parts) < 2:
        await msg.reply_text(
            "Usage: `/addadmin <user_id or @username> [admin|moderator]`\n"
            "Default role is *admin*.",
            parse_mode="Markdown",
        )
        return

    raw_target = parts[1]

    role = "admin"
    if len(parts) >= 3 and parts[2].lower() in ("admin", "moderator"):
        role = parts[2].lower()

    if raw_target.startswith("@"):
        await msg.reply_text(f"🔄 Resolving `{raw_target}`…", parse_mode="Markdown")
        resolved = await reactor.resolve_user_id(raw_target)
        if isinstance(resolved, str):
            await msg.reply_text(resolved, parse_mode="Markdown")
            return
        target_uid = resolved
    else:
        try:
            target_uid = int(raw_target)
        except ValueError:
            await msg.reply_text(
                "❗ Provide a numeric User ID or @username.",
                parse_mode="Markdown",
            )
            return

    if _is_permanent_owner(target_uid):
        await msg.reply_text("ℹ️ The permanent owner is always authorised.")
        return

    if target_uid in db.get_authorized_ids():
        await msg.reply_text(
            "ℹ️ This user already has a role. Revoke first via the Admins panel."
        )
        return

    try:
        db.add_user_role(target_uid, role, user_id)
        icon = _ROLE_ICON.get(role, "👤")
        await msg.reply_text(
            f"✅ User `{target_uid}` is now {icon} *{role}*!",
            parse_mode="Markdown",
        )
    except Exception as e:
        log.exception("Failed to add role via /addadmin")
        await msg.reply_text(f"❌ Failed: `{e}`", parse_mode="Markdown")


# ================================================================== #
#  Callback-query dispatcher                                          #
# ================================================================== #

async def callback_handler(update: Update, _ctx: ContextTypes.DEFAULT_TYPE) -> None:  # noqa: C901
    query = update.callback_query
    assert query is not None

    user_id = query.from_user.id
    if not _is_authorized(user_id):
        try:
            await query.answer("⛔ Unauthorised", show_alert=True)
        except Exception:
            pass
        return

    data: str = query.data or ""
    role = _get_role(user_id)

    try:
        await _route_callback(query, user_id, role, data)
    except BadRequest as e:
        if "Message is not modified" in str(e):
            log.debug("Ignored: Message is not modified (user_id=%d)", user_id)
        else:
            log.exception("BadRequest in callback_handler for user %d", user_id)
            try:
                await query.edit_message_text(
                    "❌ Something went wrong. Tap /start to return.",
                    reply_markup=InlineKeyboardMarkup([[_back_button()]]),
                )
            except Exception:
                pass
    except Exception:
        log.exception("Unhandled error in callback_handler for user %d", user_id)
        try:
            await query.edit_message_text(
                "❌ Something went wrong. Tap /start to return.",
                reply_markup=InlineKeyboardMarkup([[_back_button()]]),
            )
        except Exception:
            pass
    finally:
        # Acknowledge callback query if it wasn't already answered to dismiss button spinner
        try:
            if hasattr(query, "answered") and not query.answered:
                await query.answer()
            elif not hasattr(query, "answered"):
                await query.answer()
        except Exception:
            pass


async def _route_callback(query: Any, user_id: int, role: str | None, data: str) -> None:  # noqa: C901
    """Inner dispatch – separated so the caller can catch exceptions."""

    # Keep state during active input flows.
    keep = (
        "acc_add",
        "acc_master",
        "acc_rebind",
        "acc_rename",
        "acc_cancel_rename",
        "skip_phone",
        "ch_add",
        "em_add",
        "adm_add",
        "set_role",
        "cancel",
        "instant_react",
        "stats",
    )
    if not data.startswith(keep):
        await _reset_user_state(user_id)

    # ─── Main menu ─────────────────────────────────────────────── #
    if data == "main":
        await _reset_user_state(user_id)
        await query.edit_message_text(
            "🤖 *Auto-Reaction Bot*\n\nSelect an option:",
            reply_markup=_main_menu_kb(user_id),
            parse_mode="Markdown",
        )

    # ─── Help ──────────────────────────────────────────────────── #
    elif data == "help":
        await query.edit_message_text(
            _HELP_TEXT,
            reply_markup=InlineKeyboardMarkup([[_back_button()]]),
            parse_mode="Markdown",
            disable_web_page_preview=True,
        )

    # ─── Instant Reaction ─────────────────────────────────────── #
    elif data == "instant_react":
        await _reset_user_state(user_id)
        user_states[user_id] = {"step": "instant_react", "data": {}}
        await query.edit_message_text(
            "⚡ *Instant Reaction*\n\n"
            "Send a Telegram *post link* and ALL active accounts "
            "will react to it immediately.\n\n"
            "✅ No need to pre-add the channel!\n\n"
            "Example: `https://t.me/channelname/123`",
            reply_markup=InlineKeyboardMarkup(
                [[InlineKeyboardButton("❌ Cancel", callback_data="main")]]
            ),
            parse_mode="Markdown",
        )

    # ─── Analytics Dashboard ──────────────────────────────────── #
    elif data == "stats":
        summary = db.get_reaction_summary(today_only=True)
        active_count = len(reactor.clients)
        total = summary["total_success"] + summary["total_failed"]
        rate = (
            f"{summary['total_success'] * 100 / total:.1f}%"
            if total > 0
            else "N/A"
        )
        text = (
            "📊 *Analytics Dashboard*\n\n"
            f"📌 Posts handled today: *{summary['total_posts']}*\n"
            f"✅ Success: *{summary['total_success']}*  |  "
            f"❌ Failed: *{summary['total_failed']}*\n"
            f"📈 Success rate: *{rate}*\n"
            f"👥 Active accounts: *{active_count}*\n\n"
            "Choose a view:"
        )
        await query.edit_message_text(
            text,
            reply_markup=_stats_main_kb(),
            parse_mode="Markdown",
        )

    elif data == "stats_summary":
        summary = db.get_reaction_summary(today_only=True)
        active_count = len(reactor.clients)
        total = summary["total_success"] + summary["total_failed"]
        rate = (
            f"{summary['total_success'] * 100 / total:.1f}%"
            if total > 0
            else "N/A"
        )
        lines = [
            "📊 *Summary — Today*\n",
            f"📌 Unique posts: *{summary['total_posts']}*",
            f"✅ Success: *{summary['total_success']}*  |  "
            f"❌ Failed: *{summary['total_failed']}*",
            f"📈 Success rate: *{rate}*",
            f"👥 Active accounts: *{active_count}*",
        ]
        if summary["channels"]:
            lines.append("\n*Channel Breakdown:*")
            for ch in summary["channels"]:
                lines.append(
                    f"• {ch['channel_name']}  —  "
                    f"✅ {ch['success_count']}  ❌ {ch['failed_count']}"
                )
        else:
            lines.append("\n_No reaction data for today yet._")

        await query.edit_message_text(
            "\n".join(lines),
            reply_markup=_stats_nav_kb("summary"),
            parse_mode="Markdown",
        )

    elif data == "stats_errors":
        errors = db.get_error_logs(limit=15)
        if errors:
            lines = ["🛠️ *Recent Error Logs*\n"]
            for i, err in enumerate(errors, 1):
                ts = err.get("created_at", "?")
                if isinstance(ts, str) and len(ts) > 16:
                    ts = ts[:16].replace("T", " ")
                lines.append(
                    f"*{i}.* `{ts}`\n"
                    f"   📡 {err.get('channel_name', '?')}  •  "
                    f"Post `{err.get('post_id', '?')}`\n"
                    f"   👤 {err.get('account_name', '?')}\n"
                    f"   ⚠️ `{err.get('error_message', 'Unknown')}`\n"
                )
        else:
            lines = ["🛠️ *Error Logs*\n\n_No errors recorded._ 🎉"]

        await query.edit_message_text(
            "\n".join(lines),
            reply_markup=_stats_nav_kb("errors"),
            parse_mode="Markdown",
        )

    elif data == "stats_clear":
        count = db.clear_old_logs(days=7)
        await query.edit_message_text(
            f"🗑️ *Cleared {count} log(s)* older than 7 days.",
            reply_markup=_stats_main_kb(),
            parse_mode="Markdown",
        )

    # ─── Accounts ──────────────────────────────────────────────── #
    elif data == "accounts":
        can_manage = _can_manage_accounts(user_id)
        is_owner = (role == "owner") or _is_permanent_owner(user_id)
        if role == "owner":
            accs = db.get_all_accounts()
            title = "📱 *All Accounts*"
        elif role == "admin":
            accs = db.get_accounts(owner_id=user_id)
            title = "📱 *Your Accounts*"
        else:
            accs = db.get_all_accounts()
            title = "📱 *Accounts* _(read-only)_"

        if accs:
            body = f"Select an account{' or add a new one' if can_manage else ''}:"
        else:
            body = "_No accounts registered yet._"

        await query.edit_message_text(
            f"{title}\n\n{body}",
            reply_markup=_accounts_kb(accs, can_add=can_manage, is_owner=is_owner),
            parse_mode="Markdown",
        )

    # ─── Add Account: Step 1 (name) ────────────────────────────── #
    elif data == "acc_add":
        if not _can_manage_accounts(user_id):
            await query.answer("⛔ Admins and Owner only", show_alert=True)
            return
        await _reset_user_state(user_id)
        user_states[user_id] = {"step": "reg_name", "data": {}}
        await query.edit_message_text(
            "📝 *Register Account — Step 1/4*\n\nSend the *Account Name/Label*:",
            reply_markup=InlineKeyboardMarkup(
                [[InlineKeyboardButton("❌ Cancel", callback_data="accounts")]]
            ),
            parse_mode="Markdown",
        )

    # ─── Add Account: Session choice callbacks ─────────────────── #
    elif data == "acc_add_manual":
        if not _can_manage_accounts(user_id):
            await _reset_user_state(user_id)
            await query.answer("⛔ Admins and Owner only", show_alert=True)
            return
        state = user_states.get(user_id)
        if not state or state["step"] != "reg_session_choice":
            await query.answer("Session expired. Start again.", show_alert=True)
            return
        await _clear_otp_temp_state(user_id)
        state["step"] = "reg_session"
        await query.edit_message_text(
            "📋 *Manual Session Paste*\n\n"
            "Send the *Telethon StringSession* string:",
            reply_markup=InlineKeyboardMarkup(
                [[InlineKeyboardButton("❌ Cancel", callback_data="accounts")]]
            ),
            parse_mode="Markdown",
        )

    elif data == "acc_add_auto":
        if not _can_manage_accounts(user_id):
            await _reset_user_state(user_id)
            await query.answer("⛔ Admins and Owner only", show_alert=True)
            return
        state = user_states.get(user_id)
        if not state or state["step"] != "reg_session_choice":
            await query.answer("Session expired. Start again.", show_alert=True)
            return
        await _clear_otp_temp_state(user_id)
        state["step"] = "reg_auto_phone"
        await query.edit_message_text(
            "⚡ *Auto Session Generator — Phone*\n\n"
            "Send the *phone number* with country code starting with `+`.\n"
            "Example: `+8801712345678`\n\n"
            "💡 _Spaces, dashes, and parentheses are cleaned automatically._",
            reply_markup=InlineKeyboardMarkup(
                [[InlineKeyboardButton("❌ Cancel", callback_data="accounts")]]
            ),
            parse_mode="Markdown",
        )

    elif data == "acc_add_resend_otp":
        if not _can_manage_accounts(user_id):
            await _reset_user_state(user_id)
            await query.answer("⛔ Admins and Owner only", show_alert=True)
            return
        if user_id in _otp_in_flight:
            await query.answer("⏳ OTP request already in progress. Please wait.", show_alert=True)
            return
        state = user_states.get(user_id)
        if not state or state.get("step") != "reg_auto_otp":
            await query.answer("OTP session expired. Start again.", show_alert=True)
            return
        d = state["data"]
        last_ts = float(d.get("_last_otp_ts") or 0.0)
        elapsed = time.monotonic() - last_ts
        if last_ts > 0 and elapsed < _OTP_RESEND_COOLDOWN:
            wait_left = int(_OTP_RESEND_COOLDOWN - elapsed) + 1
            await query.answer(
                f"⏳ Please wait {wait_left}s before resending OTP (don't spam resend).",
                show_alert=True,
            )
            return
        client: TelegramClient | None = d.get("_client")
        phone = d.get("phone")
        if client is None or not phone:
            await _reset_user_state(user_id)
            await query.edit_message_text(
                "❌ *OTP session expired.* Please start again.",
                reply_markup=InlineKeyboardMarkup([[_back_button("accounts")]]),
                parse_mode="Markdown",
            )
            return
        _otp_in_flight.add(user_id)
        try:
            await query.edit_message_text(
                f"🔄 *Resending OTP to* `{phone}`…\nPlease wait ⏳",
                parse_mode="Markdown",
            )
            sent = await _resend_otp_code(client, phone)
            d["phone_code_hash"] = sent.phone_code_hash
            d["_last_otp_ts"] = time.monotonic()
            await query.edit_message_text(
                _otp_prompt_text(phone, sent, resent=True),
                reply_markup=_otp_kb("acc_add_resend_otp", "accounts"),
                parse_mode="Markdown",
            )
        except (FloodWaitError, asyncio.TimeoutError, ConnectionError, OSError) as e:
            log.warning("Auto-gen resend OTP throttled/network error (%s): %s", type(e).__name__, e)
            await query.edit_message_text(
                _format_otp_error(e, is_resend=True),
                reply_markup=_otp_kb("acc_add_resend_otp", "accounts"),
                parse_mode="Markdown",
            )
        except SendCodeUnavailableError as e:
            log.warning("Auto-gen resend OTP unavailable/exhausted: %s", e)
            await query.edit_message_text(
                _format_otp_error(e, is_resend=True),
                reply_markup=InlineKeyboardMarkup([
                    [
                        InlineKeyboardButton("❌ Cancel", callback_data="cancel"),
                        _back_button("accounts"),
                    ]
                ]),
                parse_mode="Markdown",
            )
        except (
            PhoneCodeExpiredError,
            PhoneNumberInvalidError,
            PhoneNumberBannedError,
            ApiIdInvalidError,
            ApiIdPublishedFloodError,
            AuthRestartError,
        ) as e:
            log.warning("Auto-gen resend OTP fatal error (%s): %s", type(e).__name__, e)
            await _reset_user_state(user_id)
            await query.edit_message_text(
                _format_otp_error(e, is_resend=True),
                reply_markup=InlineKeyboardMarkup([
                    [
                        InlineKeyboardButton("❌ Cancel", callback_data="cancel"),
                        _back_button("accounts"),
                    ]
                ]),
                parse_mode="Markdown",
            )
        except Exception as e:
            if _is_otp_options_exhausted(e):
                log.warning("Auto-gen resend OTP exhausted (matched message): %s", e)
                await query.edit_message_text(
                    _format_otp_error(e, is_resend=True),
                    reply_markup=InlineKeyboardMarkup([
                        [
                            InlineKeyboardButton("❌ Cancel", callback_data="cancel"),
                            _back_button("accounts"),
                        ]
                    ]),
                    parse_mode="Markdown",
                )
            else:
                log.exception("Auto-gen: resend OTP failed")
                await query.edit_message_text(
                    _format_otp_error(e, is_resend=True),
                    reply_markup=InlineKeyboardMarkup([
                        [
                            InlineKeyboardButton("❌ Cancel", callback_data="cancel"),
                            _back_button("accounts"),
                        ]
                    ]),
                    parse_mode="Markdown",
                )
        finally:
            _otp_in_flight.discard(user_id)

    # ─── Account detail ───────────────────────────────────────── #
    elif data.startswith("acc:"):
        acc_id = data.split(":", 1)[1]
        acc = db.get_account(acc_id)
        if acc is None:
            await query.edit_message_text(
                "Account not found.",
                reply_markup=InlineKeyboardMarkup([[_back_button("accounts")]]),
            )
            return

        can_manage = _can_manage_accounts(user_id)
        if role == "admin" and acc["owner_id"] != user_id:
            await query.answer("⛔ Not your account", show_alert=True)
            return

        is_owner = (role == "owner") or _is_permanent_owner(user_id)
        icon = "🟢 Active" if acc["status"] == "active" else "🔴 Failed"
        is_master = acc.get("is_master", False)
        badge = "👑 Master Account" if is_master else "⚙️ Worker Account"
        text = (
            f"📱 *Account Detail*\n\n"
            f"• *Name:* {acc['name']}\n"
            f"• *Phone:* {acc.get('phone') or 'N/A'}\n"
            f"• *API ID:* `{acc['api_id']}`\n"
            f"• *API Hash:* `{acc['api_hash'][:8]}…`\n"
            f"• *Status:* {icon}\n"
            f"• *Role:* {badge}"
        )
        await query.edit_message_text(
            text,
            reply_markup=_account_detail_kb(acc_id, can_manage=can_manage, is_master=is_master, is_owner=is_owner),
            parse_mode="Markdown",
        )

    elif data.startswith("acc_chk:"):
        if not _can_manage_accounts(user_id):
            await query.answer("⛔ Admins and Owner only", show_alert=True)
            return
        acc_id = data.split(":", 1)[1]
        user_states[user_id] = {"step": "check", "data": {"account_id": acc_id}}
        await query.edit_message_text(
            "🔍 *Check Account*\n\nSend a *post link* to test a reaction:\n"
            "Example: `https://t.me/channel/123`",
            reply_markup=InlineKeyboardMarkup(
                [[InlineKeyboardButton("❌ Cancel", callback_data=f"acc:{acc_id}")]]
            ),
            parse_mode="Markdown",
        )

    elif data.startswith("acc_del:"):
        if not _can_manage_accounts(user_id):
            await query.answer("⛔ Admins and Owner only", show_alert=True)
            return
        acc_id = data.split(":", 1)[1]
        acc = db.get_account(acc_id)
        if acc and role == "admin" and acc["owner_id"] != user_id:
            await query.answer("⛔ Not your account", show_alert=True)
            return
        name = acc["name"] if acc else "?"
        await query.edit_message_text(
            f"⚠️ *Delete account* `{name}`?",
            reply_markup=_confirm_delete_kb("acc_del", acc_id, f"acc:{acc_id}"),
            parse_mode="Markdown",
        )

    elif data.startswith("acc_del_y:"):
        if not _can_manage_accounts(user_id):
            await query.answer("⛔ Admins and Owner only", show_alert=True)
            return
        acc_id = data.split(":", 1)[1]
        acc = db.get_account(acc_id)
        if acc and role == "admin" and acc["owner_id"] != user_id:
            await query.answer("⛔ Not your account", show_alert=True)
            return
        await reactor.remove_client(acc_id)
        db.delete_account(acc_id)
        await query.edit_message_text(
            "✅ Account deleted.",
            reply_markup=InlineKeyboardMarkup([[_back_button("accounts")]]),
        )

    # ─── Set Master ────────────────────────────────────────────── #
    elif data.startswith("acc_master:"):
        if not _can_manage_accounts(user_id):
            await query.answer("⛔ Admins and Owner only", show_alert=True)
            return
        acc_id = data.split(":", 1)[1]
        acc = db.get_account(acc_id)
        if acc is None:
            await query.edit_message_text(
                "Account not found.",
                reply_markup=InlineKeyboardMarkup([[_back_button("accounts")]]),
            )
            return
        name = acc["name"]
        try:
            db.set_master_account(acc_id)
            await reactor.reload_master()
            await query.edit_message_text(
                f"👑 *{name}* is now the Master Account!\n\n"
                "It will monitor all target channels and dispatch "
                "reactions to all accounts when new posts are detected.",
                reply_markup=InlineKeyboardMarkup([[_back_button("accounts")]]),
                parse_mode="Markdown",
            )
        except Exception as e:
            log.exception("Failed to set master account")
            await query.edit_message_text(
                f"❌ Failed to set master: `{e}`",
                reply_markup=InlineKeyboardMarkup([[_back_button("accounts")]]),
                parse_mode="Markdown",
            )

    # ─── Rebind: preview + start ───────────────────────────────── #
    elif data.startswith("acc_rebind:"):
        if not _can_manage_accounts(user_id):
            await query.answer("⛔ Admins and Owner only", show_alert=True)
            return
        await _reset_user_state(user_id)
        acc_id = data.split(":", 1)[1]
        acc = db.get_account(acc_id)
        if acc is None:
            await query.edit_message_text(
                "Account not found.",
                reply_markup=InlineKeyboardMarkup([[_back_button("accounts")]]),
            )
            return
        if role == "admin" and acc["owner_id"] != user_id:
            await query.answer("⛔ Not your account", show_alert=True)
            return
        text = (
            "🔄 *Account Rebind*\n\n"
            f"• *Name:* {acc['name']}\n"
            f"• *Phone:* {acc.get('phone') or 'N/A'}\n"
            f"• *API ID:* `{acc['api_id']}`\n"
            f"• *API Hash:* `{acc['api_hash'][:8]}…`\n"
            f"• *Status:* {'🟢 Active' if acc['status'] == 'active' else '🔴 Failed'}\n\n"
            "🔒 _Session string is never displayed._\n\n"
            "Tap *🚀 Start Re-authentication* to test the current session "
            "and refresh it if expired."
        )
        await query.edit_message_text(
            text,
            reply_markup=InlineKeyboardMarkup([
                [InlineKeyboardButton("🚀 Start Re-authentication", callback_data=f"acc_rebind_go:{acc_id}")],
                [_back_button(f"acc:{acc_id}")],
            ]),
            parse_mode="Markdown",
        )

    # ─── Rebind: test & re-auth ────────────────────────────────── #
    elif data.startswith("acc_rebind_go:"):
        if not _can_manage_accounts(user_id):
            await query.answer("⛔ Admins and Owner only", show_alert=True)
            return
        if user_id in _otp_in_flight:
            await query.answer("⏳ Re-authentication already in progress. Please wait.", show_alert=True)
            return
        # Clean slate: disconnect any old temp client and wipe stale OTP/state data.
        await _reset_user_state(user_id)
        acc_id = data.split(":", 1)[1]
        acc = db.get_account(acc_id)
        if acc is None:
            await query.edit_message_text(
                "Account not found.",
                reply_markup=InlineKeyboardMarkup([[_back_button("accounts")]]),
            )
            return
        if role == "admin" and acc["owner_id"] != user_id:
            await query.answer("⛔ Not your account", show_alert=True)
            return

        # Validate stored API ID & API Hash early before opening any TelegramClient.
        creds = _validate_api_credentials(acc.get("api_id"), acc.get("api_hash"))
        if creds is None:
            await query.edit_message_text(
                "❌ *Invalid Stored API ID / API Hash*\n"
                "The saved API credentials for this account are invalid.\n\n"
                "*বাংলা অর্থ:* এই অ্যাকাউন্টের সংরক্ষিত `API ID` বা `API Hash` সঠিক নয়।\n\n"
                "*করণীয়:*\n"
                "• অ্যাকাউন্টটি ডিলিট করে https://my.telegram.org থেকে সঠিক `API ID / API Hash` দিয়ে আবার রেজিস্টার করুন।",
                reply_markup=InlineKeyboardMarkup([[_back_button(f"acc:{acc_id}")]]),
                parse_mode="Markdown",
            )
            return
        api_id_int, api_hash_clean = creds

        _otp_in_flight.add(user_id)
        try:
            await query.edit_message_text(
                "🔄 *Testing existing session…*\nPlease wait ⏳",
                parse_mode="Markdown",
            )

            # Test the existing session (if present).
            existing_session = (acc.get("session_str") or "").strip()
            if existing_session:
                test_client: TelegramClient | None = None
                try:
                    test_client = _create_temp_client(
                        api_id_int,
                        api_hash_clean,
                        existing_session,
                        phone=acc.get("phone"),
                        account_id=acc_id,
                    )
                    await asyncio.wait_for(test_client.connect(), timeout=_TEL_TIMEOUT)
                    authorized = await asyncio.wait_for(
                        test_client.is_user_authorized(), timeout=_TEL_TIMEOUT
                    )
                    if authorized:
                        # Session is still valid!
                        await _disconnect_quietly(test_client)
                        test_client = None
                        db.update_account_status(acc_id, "active")
                        # Reconnect in reactor if missing or disconnected.
                        existing_client = reactor.clients.get(acc_id)
                        if existing_client is None or not existing_client.is_connected():
                            refreshed = db.get_account(acc_id)
                            if refreshed:
                                try:
                                    await reactor.add_client(refreshed)
                                except Exception:
                                    log.exception("Rebind: failed to reconnect valid session %s", acc_id)
                        await query.edit_message_text(
                            "✅ *Session is valid!*\n\n"
                            f"Account *{acc['name']}* is active — no re-authentication needed.",
                            reply_markup=InlineKeyboardMarkup([[_back_button(f"acc:{acc_id}")]]),
                            parse_mode="Markdown",
                        )
                        return
                except Exception as e:
                    log.debug("Rebind: existing session test failed: %s", e)
                finally:
                    await _disconnect_quietly(test_client)

            # Session is dead. Sanitize and validate stored phone number BEFORE opening fresh_client.
            raw_phone = acc.get("phone")
            phone = _sanitize_phone(raw_phone)
            if not phone:
                msg_detail = (
                    f"stored phone number (`{raw_phone}`) has an invalid format (expected `+<country_code><number>`)"
                    if raw_phone
                    else "no phone number is stored for this account"
                )
                await query.edit_message_text(
                    f"❌ *Session Expired & Invalid/Missing Phone*\n"
                    f"Reason: {msg_detail}.\n\n"
                    "*বাংলা অর্থ:* এই অ্যাকাউন্টের সেশনটি মেয়াদোত্তীর্ণ হয়েছে এবং সঠিক ফোন নাম্বার সংরক্ষিত নেই।\n\n"
                    "*করণীয়:*\n"
                    "• অ্যাকাউন্টটি ডিলিট করে কান্ট্রি কোডসহ সঠিক নাম্বার (যেমন: `+8801712345678`) দিয়ে আবার যোগ করুন, অথবা *Manual Session Paste* ব্যবহার করুন।",
                    reply_markup=InlineKeyboardMarkup([[_back_button(f"acc:{acc_id}")]]),
                    parse_mode="Markdown",
                )
                return

            # Start fresh login flow with a single clean TelegramClient & phone_code_hash.
            fresh_client: TelegramClient | None = None
            try:
                fresh_client = _create_temp_client(
                    api_id_int,
                    api_hash_clean,
                    phone=phone,
                    account_id=acc_id,
                )
                await asyncio.wait_for(fresh_client.connect(), timeout=_TEL_TIMEOUT)
                sent = await asyncio.wait_for(
                    fresh_client.send_code_request(phone), timeout=_TEL_TIMEOUT
                )

                user_states[user_id] = {
                    "step": "rebind_otp",
                    "data": {
                        "account_id": acc_id,
                        "phone": phone,
                        "phone_code_hash": sent.phone_code_hash,
                        "_client": fresh_client,
                        "_last_otp_ts": time.monotonic(),
                    },
                }
                fresh_client = None  # ownership transferred to user_states
                await query.edit_message_text(
                    _otp_prompt_text(phone, sent),
                    reply_markup=_otp_kb("acc_rebind_resend_otp", f"acc:{acc_id}"),
                    parse_mode="Markdown",
                )
            except (
                SendCodeUnavailableError,
                PhoneNumberInvalidError,
                PhoneNumberBannedError,
                ApiIdInvalidError,
                ApiIdPublishedFloodError,
                AuthRestartError,
                FloodWaitError,
                asyncio.TimeoutError,
                ConnectionError,
                OSError,
            ) as e:
                log.warning("Rebind: send_code_request error (%s): %s", type(e).__name__, e)
                await _disconnect_quietly(fresh_client)
                await query.edit_message_text(
                    _format_otp_error(e),
                    reply_markup=InlineKeyboardMarkup([[_back_button(f"acc:{acc_id}")]]),
                    parse_mode="Markdown",
                )
            except Exception as e:
                log.exception("Rebind: send_code_request failed")
                await _disconnect_quietly(fresh_client)
                await query.edit_message_text(
                    _format_otp_error(e),
                    reply_markup=InlineKeyboardMarkup([[_back_button(f"acc:{acc_id}")]]),
                    parse_mode="Markdown",
                )
        finally:
            _otp_in_flight.discard(user_id)

    # ─── Rebind: Resend OTP ────────────────────────────────────── #
    elif data == "acc_rebind_resend_otp":
        if not _can_manage_accounts(user_id):
            await _reset_user_state(user_id)
            await query.answer("⛔ Admins and Owner only", show_alert=True)
            return
        if user_id in _otp_in_flight:
            await query.answer("⏳ OTP request already in progress. Please wait.", show_alert=True)
            return
        state = user_states.get(user_id)
        if not state or state.get("step") != "rebind_otp":
            await query.answer("OTP session expired. Start again.", show_alert=True)
            return
        d = state["data"]
        last_ts = float(d.get("_last_otp_ts") or 0.0)
        elapsed = time.monotonic() - last_ts
        if last_ts > 0 and elapsed < _OTP_RESEND_COOLDOWN:
            wait_left = int(_OTP_RESEND_COOLDOWN - elapsed) + 1
            await query.answer(
                f"⏳ Please wait {wait_left}s before resending OTP (don't spam resend).",
                show_alert=True,
            )
            return
        client: TelegramClient | None = d.get("_client")
        phone = d.get("phone")
        acc_id = d.get("account_id")
        back_target = f"acc:{acc_id}" if acc_id else "accounts"
        if client is None or not phone:
            await _reset_user_state(user_id)
            await query.edit_message_text(
                "❌ *OTP session expired.* Please start rebind again.",
                reply_markup=InlineKeyboardMarkup([[_back_button(back_target)]]),
                parse_mode="Markdown",
            )
            return
        _otp_in_flight.add(user_id)
        try:
            await query.edit_message_text(
                f"🔄 *Resending OTP to* `{phone}`…\nPlease wait ⏳",
                parse_mode="Markdown",
            )
            sent = await _resend_otp_code(client, phone)
            d["phone_code_hash"] = sent.phone_code_hash
            d["_last_otp_ts"] = time.monotonic()
            await query.edit_message_text(
                _otp_prompt_text(phone, sent, resent=True),
                reply_markup=_otp_kb("acc_rebind_resend_otp", back_target),
                parse_mode="Markdown",
            )
        except (FloodWaitError, asyncio.TimeoutError, ConnectionError, OSError) as e:
            log.warning("Rebind resend OTP throttled/network error (%s): %s", type(e).__name__, e)
            await query.edit_message_text(
                _format_otp_error(e, is_resend=True),
                reply_markup=_otp_kb("acc_rebind_resend_otp", back_target),
                parse_mode="Markdown",
            )
        except SendCodeUnavailableError as e:
            log.warning("Rebind resend OTP unavailable/exhausted: %s", e)
            await query.edit_message_text(
                _format_otp_error(e, is_resend=True),
                reply_markup=InlineKeyboardMarkup([
                    [
                        InlineKeyboardButton("❌ Cancel", callback_data="cancel"),
                        _back_button(back_target),
                    ]
                ]),
                parse_mode="Markdown",
            )
        except (
            PhoneCodeExpiredError,
            PhoneNumberInvalidError,
            PhoneNumberBannedError,
            ApiIdInvalidError,
            ApiIdPublishedFloodError,
            AuthRestartError,
        ) as e:
            log.warning("Rebind resend OTP fatal error (%s): %s", type(e).__name__, e)
            await _reset_user_state(user_id)
            await query.edit_message_text(
                _format_otp_error(e, is_resend=True),
                reply_markup=InlineKeyboardMarkup([
                    [
                        InlineKeyboardButton("❌ Cancel", callback_data="cancel"),
                        _back_button(back_target),
                    ]
                ]),
                parse_mode="Markdown",
            )
        except Exception as e:
            if _is_otp_options_exhausted(e):
                log.warning("Rebind resend OTP exhausted (matched message): %s", e)
                await query.edit_message_text(
                    _format_otp_error(e, is_resend=True),
                    reply_markup=InlineKeyboardMarkup([
                        [
                            InlineKeyboardButton("❌ Cancel", callback_data="cancel"),
                            _back_button(back_target),
                        ]
                    ]),
                    parse_mode="Markdown",
                )
            else:
                log.exception("Rebind: resend OTP failed")
                await query.edit_message_text(
                    _format_otp_error(e, is_resend=True),
                    reply_markup=InlineKeyboardMarkup([
                        [
                            InlineKeyboardButton("❌ Cancel", callback_data="cancel"),
                            _back_button(back_target),
                        ]
                    ]),
                    parse_mode="Markdown",
                )
        finally:
            _otp_in_flight.discard(user_id)

    # ─── Rebind All Accounts ──────────────────────────────────── #
    elif data == "acc_rebind_all":
        if not _can_manage_accounts(user_id):
            await query.answer("⛔ Admins and Owner only", show_alert=True)
            return
        await _reset_user_state(user_id)

        await query.edit_message_text(
            "⚡ *Bulk Rebind — Starting…*\n\n"
            "Testing and reconnecting all accounts.\n"
            "Please wait ⏳",
            parse_mode="Markdown",
        )

        progress_msg = query.message

        async def _progress(done: int, total: int, name: str, ok: bool) -> None:
            icon = "✅" if ok else "❌"
            try:
                await progress_msg.edit_text(
                    f"⚡ *Bulk Rebind — Processing…*\n\n"
                    f"{icon} `{name}`\n"
                    f"Progress: *{done}/{total}* completed\n\n"
                    f"⏳ Please wait…",
                    parse_mode="Markdown",
                )
            except BadRequest:
                pass  # "Message is not modified"
            except Exception:
                pass

        result = await reactor.rebind_all_accounts(
            failed_only=False,
            progress_callback=_progress,
        )

        # Build final summary.
        s_count = len(result["success"])
        f_count = len(result["failed"])
        lines = [
            "⚡ *Bulk Rebind Complete!*\n",
            f"✅ Success: *{s_count}*",
            f"❌ Failed: *{f_count}*",
            f"📊 Total: *{result['total']}*",
        ]
        if result["failed"]:
            lines.append("\n*Needs Manual Attention:*")
            for f in result["failed"]:
                lines.append(f"• 🔴 `{f['name']}` — {f['reason']}")

        await progress_msg.edit_text(
            "\n".join(lines),
            reply_markup=InlineKeyboardMarkup([[_back_button("accounts")]]),
            parse_mode="Markdown",
        )

    # ─── Change All Account Names (Random Unique) ──────────────── #
    elif data == "acc_rename_all":
        is_owner = (role == "owner") or _is_permanent_owner(user_id)
        if not is_owner:
            await query.answer("⛔ Access Denied: Owner-only feature.", show_alert=True)
            return
        await _reset_user_state(user_id)

        if reactor.is_renaming_all:
            await query.answer("⏳ Bulk renaming is already in progress. Please wait.", show_alert=True)
            return

        await query.edit_message_text(
            "🔄 *Bulk Account Renaming — Starting…*\n\n"
            "Generating unique realistic names and updating Telegram profiles.\n"
            "Channel posts detected during this operation will be buffered safely.\n\n"
            "⏳ Please wait…",
            parse_mode="Markdown",
        )

        progress_msg = query.message

        async def _rename_progress(done: int, total: int, old_name: str, new_name: str, ok: bool) -> None:
            icon = "✅" if ok else "❌"
            try:
                await progress_msg.edit_text(
                    f"🔄 *Bulk Account Renaming — In Progress…*\n\n"
                    f"{icon} `{old_name}` ➔ *{new_name}*\n"
                    f"Progress: *{done}/{total}* completed\n\n"
                    f"⏳ Updating Telegram profiles safely…",
                    parse_mode="Markdown",
                )
            except BadRequest:
                pass
            except Exception:
                pass

        result = await reactor.rename_all_worker_accounts(progress_callback=_rename_progress)

        s_count = len(result["success"])
        f_count = len(result["failed"])
        lines = [
            "🔄 *Bulk Account Renaming Complete!*\n",
            f"✅ Successfully Renamed: *{s_count}*",
            f"❌ Failed: *{f_count}*",
            f"📊 Total Worker Accounts: *{result['total']}*",
        ]
        if result["success"]:
            lines.append("\n*Renamed Accounts:*")
            for s in result["success"][:10]:
                lines.append(f"• `{s['old_name']}` ➔ *{s['new_name']}*")
            if len(result["success"]) > 10:
                lines.append(f"_...and {len(result['success']) - 10} more_")
        if result["failed"]:
            lines.append("\n*Failed Updates:*")
            for f in result["failed"]:
                lines.append(f"• 🔴 `{f['name']}` — {f['reason']}")

        await progress_msg.edit_text(
            "\n".join(lines),
            reply_markup=InlineKeyboardMarkup([[_back_button("accounts")]]),
            parse_mode="Markdown",
        )

    # ─── Edit Single Account Name (Owner Only) ─────────────────── #
    elif data.startswith("acc_rename:"):
        is_owner = (role == "owner") or _is_permanent_owner(user_id)
        if not is_owner:
            await query.answer("⛔ Access Denied: Owner-only feature.", show_alert=True)
            return
        await _reset_user_state(user_id)

        acc_id = data.split(":", 1)[1]
        acc = db.get_account(acc_id)
        if acc is None:
            await query.edit_message_text(
                "Account not found.",
                reply_markup=InlineKeyboardMarkup([[_back_button("accounts")]]),
            )
            return

        if reactor.is_renaming_all:
            await query.answer("⏳ Bulk renaming is in progress. Please wait.", show_alert=True)
            return

        # Temporarily exclude account from sweeps while renaming
        reactor.exclude_account(acc_id)

        user_states[user_id] = {
            "step": "rename_account",
            "data": {
                "account_id": acc_id,
                "old_name": acc["name"],
            },
        }

        await query.edit_message_text(
            f"✏️ *Edit Account Name*\n\n"
            f"• *Current Name:* {acc['name']}\n"
            f"• *Phone:* `{acc.get('phone') or 'N/A'}`\n\n"
            f"Please send the *new profile name* in chat:\n"
            f"_(Example: John Smith)_\n\n"
            f"💡 *Note:* This updates the first & last name directly on Telegram and in the database. "
            f"This worker is temporarily excluded from post sweeps until renamed or cancelled.",
            reply_markup=InlineKeyboardMarkup([
                [InlineKeyboardButton("❌ Cancel", callback_data=f"acc_cancel_rename:{acc_id}")]
            ]),
            parse_mode="Markdown",
        )

    # ─── Cancel Single Account Rename ──────────────────────────── #
    elif data.startswith("acc_cancel_rename:"):
        acc_id = data.split(":", 1)[1]
        await _reset_user_state(user_id)
        reactor.include_account(acc_id)

        acc = db.get_account(acc_id)
        if acc is None:
            await query.edit_message_text(
                "Account not found.",
                reply_markup=InlineKeyboardMarkup([[_back_button("accounts")]]),
            )
            return

        can_manage = _can_manage_accounts(user_id)
        is_owner = (role == "owner") or _is_permanent_owner(user_id)
        icon = "🟢 Active" if acc["status"] == "active" else "🔴 Failed"
        is_master = acc.get("is_master", False)
        badge = "👑 Master Account" if is_master else "⚙️ Worker Account"
        text = (
            f"📱 *Account Detail*\n\n"
            f"• *Name:* {acc['name']}\n"
            f"• *Phone:* {acc.get('phone') or 'N/A'}\n"
            f"• *API ID:* `{acc['api_id']}`\n"
            f"• *API Hash:* `{acc['api_hash'][:8]}…`\n"
            f"• *Status:* {icon}\n"
            f"• *Role:* {badge}"
        )
        await query.edit_message_text(
            text,
            reply_markup=_account_detail_kb(acc_id, can_manage=can_manage, is_master=is_master, is_owner=is_owner),
            parse_mode="Markdown",
        )

    # ─── Skip phone (removed — no longer needed) ──────────────── #
    elif data == "skip_phone":
        # Legacy compatibility — ignore.
        pass

    # ─── Channels ──────────────────────────────────────────────── #
    elif data == "channels":
        channels = db.get_channels()
        if channels:
            body = "Select a channel or add a new one:"
        else:
            body = "_No target channels yet._ Tap ➕ to add one."
        await query.edit_message_text(
            f"📡 *Target Channels*\n\n{body}",
            reply_markup=_channels_kb(channels),
            parse_mode="Markdown",
        )

    elif data == "ch_add":
        await _reset_user_state(user_id)
        user_states[user_id] = {"step": "add_channel", "data": {}}
        await query.edit_message_text(
            "📡 *Add Channel*\n\n"
            "Send the channel in any of these formats:\n\n"
            "• *Link:* `https://t.me/channelname`\n"
            "• *Username:* `@channelname`\n"
            "• *Numeric ID:* `-1001234567890 My Channel`",
            reply_markup=InlineKeyboardMarkup(
                [[InlineKeyboardButton("❌ Cancel", callback_data="channels")]]
            ),
            parse_mode="Markdown",
        )

    elif data.startswith("ch:"):
        ch_id = data.split(":", 1)[1]
        ch = db.get_channel(ch_id)
        if ch is None:
            await query.edit_message_text(
                "Channel not found.",
                reply_markup=InlineKeyboardMarkup([[_back_button("channels")]]),
            )
            return

        rand_v = bool(ch.get("random_view_enabled", False))
        rand_r = bool(ch.get("random_react_enabled", False))

        v_desc = "🟢 ON (70% – 100% dynamic)" if rand_v else "⚪ OFF (100% full pool)"
        r_desc = "🟢 ON (30% – 70% dynamic)" if rand_r else "⚪ OFF (100% full pool)"

        uname_line = f"\n• *Username:* @{ch['username']}" if ch.get("username") else ""
        link_line = f"\n• *Invite Link:* `{ch['invite_link'][:30]}…`" if ch.get("invite_link") else ""

        text = (
            f"📡 *Channel Detail*\n\n"
            f"• *Name:* {ch['channel_name']}\n"
            f"• *ID:* `{ch['channel_id']}`"
            f"{uname_line}"
            f"{link_line}\n\n"
            f"👁️ *Random Views:* `{v_desc}`\n"
            f"⚡ *Random Reactions:* `{r_desc}`"
        )
        await query.edit_message_text(
            text, reply_markup=_channel_detail_kb(ch_id), parse_mode="Markdown"
        )

    # ─── Control View & Reaction Main Menu ─────────────────────── #
    elif data.startswith("ch_ctrl:"):
        ch_id = data.split(":", 1)[1]
        if not _can_manage_channels(user_id):
            await query.answer("⛔ Not authorized", show_alert=True)
            return
        ch = db.get_channel(ch_id)
        if not ch:
            await query.edit_message_text(
                "Channel not found.",
                reply_markup=InlineKeyboardMarkup([[_back_button("channels")]]),
            )
            return

        rand_v = bool(ch.get("random_view_enabled", False))
        rand_r = bool(ch.get("random_react_enabled", False))

        v_desc = "🟢 ON (70% – 100% dynamic)" if rand_v else "⚪ OFF (100% full pool)"
        r_desc = "🟢 ON (30% – 70% dynamic)" if rand_r else "⚪ OFF (100% full pool)"

        text = (
            f"🎛️ *Per-Channel Dynamic Range Controls*\n\n"
            f"Channel: *{ch['channel_name']}*\n"
            f"Channel ID: `{ch['channel_id']}`\n\n"
            f"👁️ *Random Views:* `{v_desc}`\n"
            f"⚡ *Random Reactions:* `{r_desc}`\n\n"
            f"Tap a button below to toggle dynamic range mode ON or OFF:"
        )
        await query.edit_message_text(
            text, reply_markup=_channel_ctrl_kb(ch_id, rand_v, rand_r), parse_mode="Markdown"
        )

    # ─── Toggle Random View ────────────────────────────────────── #
    elif data.startswith("ch_tog_v:"):
        ch_id = data.split(":", 1)[1]
        if not _can_manage_channels(user_id):
            await query.answer("⛔ Not authorized", show_alert=True)
            return
        ch = db.get_channel(ch_id)
        if not ch:
            await query.answer("Channel not found.", show_alert=True)
            return

        new_val = db.toggle_channel_random_view(ch["channel_id"])
        if new_val is None:
            new_val = not bool(ch.get("random_view_enabled", False))
        await reactor.reload_channels()

        rand_v = new_val
        rand_r = bool(ch.get("random_react_enabled", False))

        status_text = "ON (70-100%)" if rand_v else "OFF (100%)"
        try:
            await query.answer(f"👁️ Random View set to {status_text}!", show_alert=False)
        except Exception:
            pass

        v_desc = "🟢 ON (70% – 100% dynamic)" if rand_v else "⚪ OFF (100% full pool)"
        r_desc = "🟢 ON (30% – 70% dynamic)" if rand_r else "⚪ OFF (100% full pool)"

        text = (
            f"🎛️ *Per-Channel Dynamic Range Controls*\n\n"
            f"Channel: *{ch['channel_name']}*\n"
            f"Channel ID: `{ch['channel_id']}`\n\n"
            f"👁️ *Random Views:* `{v_desc}`\n"
            f"⚡ *Random Reactions:* `{r_desc}`\n\n"
            f"Tap a button below to toggle dynamic range mode ON or OFF:"
        )
        await query.edit_message_text(
            text, reply_markup=_channel_ctrl_kb(ch_id, rand_v, rand_r), parse_mode="Markdown"
        )

    # ─── Toggle Random Reaction ────────────────────────────────── #
    elif data.startswith("ch_tog_r:"):
        ch_id = data.split(":", 1)[1]
        if not _can_manage_channels(user_id):
            await query.answer("⛔ Not authorized", show_alert=True)
            return
        ch = db.get_channel(ch_id)
        if not ch:
            await query.answer("Channel not found.", show_alert=True)
            return

        new_val = db.toggle_channel_random_react(ch["channel_id"])
        if new_val is None:
            new_val = not bool(ch.get("random_react_enabled", False))
        await reactor.reload_channels()

        rand_v = bool(ch.get("random_view_enabled", False))
        rand_r = new_val

        status_text = "ON (30-70%)" if rand_r else "OFF (100%)"
        try:
            await query.answer(f"⚡ Random Reaction set to {status_text}!", show_alert=False)
        except Exception:
            pass

        v_desc = "🟢 ON (70% – 100% dynamic)" if rand_v else "⚪ OFF (100% full pool)"
        r_desc = "🟢 ON (30% – 70% dynamic)" if rand_r else "⚪ OFF (100% full pool)"

        text = (
            f"🎛️ *Per-Channel Dynamic Range Controls*\n\n"
            f"Channel: *{ch['channel_name']}*\n"
            f"Channel ID: `{ch['channel_id']}`\n\n"
            f"👁️ *Random Views:* `{v_desc}`\n"
            f"⚡ *Random Reactions:* `{r_desc}`\n\n"
            f"Tap a button below to toggle dynamic range mode ON or OFF:"
        )
        await query.edit_message_text(
            text, reply_markup=_channel_ctrl_kb(ch_id, rand_v, rand_r), parse_mode="Markdown"
        )

    elif data.startswith("ch_del:"):
        ch_id = data.split(":", 1)[1]
        ch = db.get_channel(ch_id)
        name = ch["channel_name"] if ch else "?"
        await query.edit_message_text(
            f"⚠️ *Remove channel* `{name}`?",
            reply_markup=_confirm_delete_kb("ch_del", ch_id, f"ch:{ch_id}"),
            parse_mode="Markdown",
        )

    elif data.startswith("ch_del_y:"):
        ch_id = data.split(":", 1)[1]
        ch = db.get_channel(ch_id)
        ch_tg_id = int(ch["channel_id"]) if ch else None
        db.delete_channel(ch_id)
        await reactor.reload_channels()
        if ch_tg_id is not None:
            await reactor.auto_leave_channel(ch_tg_id)
        await query.edit_message_text(
            "✅ Channel removed. All accounts auto-left.",
            reply_markup=InlineKeyboardMarkup([[_back_button("channels")]]),
        )

    # ─── Join All Accounts to All Channels ─────────────────────── #
    elif data == "ch_join_all":
        if not _can_manage_channels(user_id):
            await query.answer("⛔ Not authorized", show_alert=True)
            return

        channels = db.get_channels()
        if not channels:
            await query.answer("No channels saved.", show_alert=True)
            return

        await query.edit_message_text(
            "🔗 *Join All Accounts — Starting…*\n\n"
            "Joining all active accounts to all saved channels.\n"
            "Please wait ⏳",
            parse_mode="Markdown",
        )

        progress_msg = query.message

        async def _join_progress(done: int, total: int, info: str) -> None:
            try:
                await progress_msg.edit_text(
                    f"🔗 *Join All Accounts — Processing…*\n\n"
                    f"{info}\n"
                    f"Progress: *{done}/{total}*\n\n"
                    f"⏳ Please wait…",
                    parse_mode="Markdown",
                )
            except BadRequest:
                pass
            except Exception:
                pass

        result = await reactor.join_all_accounts_all_channels(
            progress_callback=_join_progress,
        )

        lines = [
            "🔗 *Join All Accounts — Complete!*\n",
            f"✅ Newly Joined: *{result['joined']}*",
            f"ℹ️ Already Joined: *{result['already']}*",
            f"❌ Failed: *{result['failed_count']}*",
            f"📊 Total Pairs: *{result['total']}*",
        ]
        if result["failed_details"]:
            lines.append("\n*Failed (after 3 retries):*")
            for f in result["failed_details"]:
                lines.append(f"• 🔴 `{f['account']}` → `{f['channel']}`")

        await progress_msg.edit_text(
            "\n".join(lines),
            reply_markup=InlineKeyboardMarkup([[_back_button("channels")]]),
            parse_mode="Markdown",
        )

    # ─── Emojis ────────────────────────────────────────────────── #
    elif data == "emojis":
        emojis = db.get_emojis()
        if emojis:
            body = "Tap an emoji to remove it, or add a new one:"
        else:
            body = "_No emojis configured yet._ Tap ➕ to add one."
        await query.edit_message_text(
            f"😀 *Allowed Emojis*\n\n{body}",
            reply_markup=_emojis_kb(emojis),
            parse_mode="Markdown",
        )

    elif data == "em_add":
        await _reset_user_state(user_id)
        user_states[user_id] = {"step": "add_emoji", "data": {}}
        await query.edit_message_text(
            "😀 *Add Emoji*\n\nSend the reaction emoji (e.g. 👍 🔥 ❤️):",
            reply_markup=InlineKeyboardMarkup(
                [[InlineKeyboardButton("❌ Cancel", callback_data="emojis")]]
            ),
            parse_mode="Markdown",
        )

    elif data.startswith("em:"):
        em_id = data.split(":", 1)[1]
        em = db.get_emoji(em_id)
        emoji_char = em["emoji"] if em else "?"
        await query.edit_message_text(
            f"⚠️ *Remove emoji* {emoji_char}?",
            reply_markup=_confirm_delete_kb("em_del", em_id, "emojis"),
            parse_mode="Markdown",
        )

    elif data.startswith("em_del_y:"):
        em_id = data.split(":", 1)[1]
        db.delete_emoji(em_id)
        await reactor.reload_emojis()
        await query.edit_message_text(
            "✅ Emoji removed.",
            reply_markup=InlineKeyboardMarkup([[_back_button("emojis")]]),
        )

    # ─── Admins panel  (owner only) ────────────────────────────── #
    elif data == "admins":
        if not _can_manage_roles(user_id):
            await query.answer("⛔ Owner only", show_alert=True)
            return
        roles = db.get_user_roles()
        if roles:
            body = (
                "🛡️ Admin — accounts, channels, emojis\n"
                "👁️ Moderator — channels, emojis, view accounts\n"
            )
        else:
            body = "_No users added yet._ Tap ➕ to add one."
        await query.edit_message_text(
            f"👑 *User Role Management*\n\n{body}",
            reply_markup=_admins_kb(roles),
            parse_mode="Markdown",
        )

    elif data == "adm_add":
        if not _can_manage_roles(user_id):
            await query.answer("⛔ Owner only", show_alert=True)
            return
        await _reset_user_state(user_id)
        user_states[user_id] = {"step": "add_role_user", "data": {}}
        await query.edit_message_text(
            "👑 *Add User*\n\nSend the Telegram *User ID* or *@username*:",
            reply_markup=InlineKeyboardMarkup(
                [[InlineKeyboardButton("❌ Cancel", callback_data="admins")]]
            ),
            parse_mode="Markdown",
        )

    elif data.startswith("adm:"):
        if not _can_manage_roles(user_id):
            await query.answer("⛔ Owner only", show_alert=True)
            return
        role_id = data.split(":", 1)[1]
        r = db.get_user_role(role_id)
        if r is None:
            await query.edit_message_text(
                "User not found.",
                reply_markup=InlineKeyboardMarkup([[_back_button("admins")]]),
            )
            return
        icon = _ROLE_ICON.get(r["role"], "👤")
        text = (
            f"{icon} *User Detail*\n\n"
            f"• *User ID:* `{r['user_id']}`\n"
            f"• *Role:* {r['role']}\n"
            f"• *Added by:* `{r['added_by']}`"
        )
        await query.edit_message_text(
            text, reply_markup=_admin_detail_kb(role_id), parse_mode="Markdown"
        )

    elif data.startswith("adm_del:"):
        if not _can_manage_roles(user_id):
            await query.answer("⛔ Owner only", show_alert=True)
            return
        role_id = data.split(":", 1)[1]
        r = db.get_user_role(role_id)
        uid = r["user_id"] if r else "?"
        role_name = r["role"] if r else "?"
        await query.edit_message_text(
            f"⚠️ *Revoke {role_name}* `{uid}`?",
            reply_markup=_confirm_delete_kb("adm_del", role_id, f"adm:{role_id}"),
            parse_mode="Markdown",
        )

    elif data.startswith("adm_del_y:"):
        if not _can_manage_roles(user_id):
            await query.answer("⛔ Owner only", show_alert=True)
            return
        role_id = data.split(":", 1)[1]
        db.delete_user_role(role_id)
        await query.edit_message_text(
            "✅ User role revoked.",
            reply_markup=InlineKeyboardMarkup([[_back_button("admins")]]),
        )

    # ─── Role selector (two-step from add_role_user) ───────────── #
    elif data.startswith("set_role:"):
        if not _can_manage_roles(user_id):
            await query.answer("⛔ Owner only", show_alert=True)
            return
        state = user_states.get(user_id)
        if not state or state["step"] != "add_role_select":
            await query.answer("No pending user. Start again.", show_alert=True)
            return
        chosen_role = data.split(":", 1)[1]
        target_uid = state["data"]["target_user_id"]
        user_states.pop(user_id, None)
        try:
            db.add_user_role(target_uid, chosen_role, user_id)
            icon = _ROLE_ICON.get(chosen_role, "👤")
            await query.edit_message_text(
                f"✅ User `{target_uid}` is now {icon} *{chosen_role}*!",
                reply_markup=InlineKeyboardMarkup([[_back_button("admins")]]),
                parse_mode="Markdown",
            )
        except Exception as e:
            log.exception("Failed to add user role")
            await query.edit_message_text(
                f"❌ Failed: `{e}`",
                reply_markup=InlineKeyboardMarkup([[_back_button("admins")]]),
                parse_mode="Markdown",
            )

    # ─── Cancel ────────────────────────────────────────────────── #
    elif data == "cancel":
        await _reset_user_state(user_id)
        await query.edit_message_text(
            "🤖 *Auto-Reaction Bot*\n\nSelect an option:",
            reply_markup=_main_menu_kb(user_id),
            parse_mode="Markdown",
        )


# ================================================================== #
#  Text-message handler  (state-driven input)                         #
# ================================================================== #

async def text_handler(update: Update, _ctx: ContextTypes.DEFAULT_TYPE) -> None:  # noqa: C901
    msg = update.message
    assert msg is not None
    user_id = msg.from_user.id  # type: ignore[union-attr]

    if not _is_authorized(user_id):
        return

    state = user_states.get(user_id)
    if state is None:
        await msg.reply_text(
            "Use the buttons to navigate. Tap /start if you don't see them.",
        )
        return

    try:
        await _route_text(msg, user_id, state)
    except Exception:
        log.exception("Unhandled error in text_handler for user %d", user_id)
        await _reset_user_state(user_id)
        try:
            await msg.reply_text(
                "❌ Something went wrong. Tap /start to return.",
                reply_markup=InlineKeyboardMarkup([[_back_button()]]),
            )
        except Exception:
            pass


async def _route_text(msg: Any, user_id: int, state: dict) -> None:  # noqa: C901
    """Inner dispatch – separated so the caller can catch exceptions."""
    step = state["step"]
    text = msg.text or ""

    # ── Registration: Account Name ─────────────────────────────── #
    if step == "reg_name":
        if not _can_manage_accounts(user_id):
            user_states.pop(user_id, None)
            return
        if not text.strip():
            await msg.reply_text("❗ Account name cannot be empty. Please try again.")
            return
        state["data"]["name"] = text.strip()
        state["step"] = "reg_api_id"
        await msg.reply_text(
            "📝 *Register Account — Step 2/4*\n\nSend the *API ID*:",
            reply_markup=InlineKeyboardMarkup(
                [[InlineKeyboardButton("❌ Cancel", callback_data="accounts")]]
            ),
            parse_mode="Markdown",
        )

    # ── Registration: API ID ───────────────────────────────────── #
    elif step == "reg_api_id":
        if not _can_manage_accounts(user_id):
            await _reset_user_state(user_id)
            return
        raw_id = text.strip()
        if not raw_id.isascii() or not raw_id.isdigit() or int(raw_id) <= 0:
            await msg.reply_text("❗ API ID must be a positive integer (e.g. `12345678`). Please try again:", parse_mode="Markdown")
            return
        state["data"]["api_id"] = str(int(raw_id))
        state["step"] = "reg_api_hash"
        await msg.reply_text(
            "📝 *Register Account — Step 3/4*\n\nSend the *API Hash*:",
            reply_markup=InlineKeyboardMarkup(
                [[InlineKeyboardButton("❌ Cancel", callback_data="accounts")]]
            ),
            parse_mode="Markdown",
        )

    # ── Registration: API Hash → Session Choice ────────────────── #
    elif step == "reg_api_hash":
        if not _can_manage_accounts(user_id):
            await _reset_user_state(user_id)
            return
        raw_hash = text.strip()
        if not raw_hash or any(c.isspace() for c in raw_hash):
            await msg.reply_text("❗ API Hash must be a non-empty string with no spaces. Please try again:")
            return
        state["data"]["api_hash"] = raw_hash
        state["step"] = "reg_session_choice"
        await msg.reply_text(
            "📝 *Register Account — Step 4/4*\n\n"
            "How would you like to provide the session?\n\n"
            "📋 *Manual Paste* — paste a pre-generated StringSession.\n"
            "⚡ *Auto Generator* — log in via phone OTP right here.",
            reply_markup=_session_choice_kb(),
            parse_mode="Markdown",
        )

    # ── Registration: Manual Session Paste ─────────────────────── #
    elif step == "reg_session":
        if not _can_manage_accounts(user_id):
            await _reset_user_state(user_id)
            return
        if not text.strip():
            await msg.reply_text("❗ Session string cannot be empty. Please try again.")
            return
        d = state["data"]
        creds = _validate_api_credentials(d.get("api_id"), d.get("api_hash"))
        if creds is None:
            await _reset_user_state(user_id)
            await msg.reply_text(
                "❌ *Invalid API ID / API Hash.* Please restart registration.",
                reply_markup=InlineKeyboardMarkup([[_back_button("accounts")]]),
                parse_mode="Markdown",
            )
            return
        api_id_int, api_hash_clean = creds
        session_str = text.strip()
        user_states.pop(user_id, None)
        try:
            acc = db.add_account(
                owner_id=user_id,
                name=d["name"],
                phone=d.get("phone"),
                api_id=str(api_id_int),
                api_hash=api_hash_clean,
                session_str=session_str,
            )
            try:
                await reactor.add_client(acc)
                status_msg = "🟢 Connected successfully!"
            except Exception as e:
                log.exception("Failed to connect new account %s", acc["id"])
                db.update_account_status(acc["id"], "failed")
                status_msg = f"🔴 Saved but connection failed: `{e}`"
            await msg.reply_text(
                f"✅ *Account registered!*\n\n{status_msg}",
                reply_markup=InlineKeyboardMarkup([[_back_button("accounts")]]),
                parse_mode="Markdown",
            )
        except Exception as e:
            log.exception("Failed to save account")
            await msg.reply_text(
                f"❌ Failed to save: `{e}`",
                reply_markup=InlineKeyboardMarkup([[_back_button("accounts")]]),
                parse_mode="Markdown",
            )

    # ── Registration: Auto Generator — Phone ───────────────────── #
    elif step == "reg_auto_phone":
        if not _can_manage_accounts(user_id):
            await _reset_user_state(user_id)
            return
        if user_id in _otp_in_flight:
            await msg.reply_text("⏳ OTP request is already in progress. Please wait…")
            return

        # Validate inputs early (API ID, API Hash, and phone) BEFORE opening any TelegramClient.
        d = state["data"]
        creds = _validate_api_credentials(d.get("api_id"), d.get("api_hash"))
        if creds is None:
            await _reset_user_state(user_id)
            await msg.reply_text(
                "❌ *Invalid API ID or API Hash*\n"
                "API ID must be a positive integer and API Hash must be a non-empty string.\n\n"
                "*বাংলা অর্থ:* আপনার দেওয়া `API ID` বা `API Hash` সঠিক ফরম্যাটে নেই।\n\n"
                "*করণীয়:*\n"
                "• https://my.telegram.org থেকে সঠিক `API ID` ও `API Hash` নিয়ে আবার রেজিস্ট্রেশন শুরু করুন।",
                reply_markup=InlineKeyboardMarkup([[_back_button("accounts")]]),
                parse_mode="Markdown",
            )
            return
        api_id_int, api_hash_clean = creds

        phone = _sanitize_phone(text)
        if not phone:
            await msg.reply_text(
                "❗ *Invalid Phone Number Format*\n"
                "Include the country code starting with `+`.\n\n"
                "*বাংলা অর্থ:* ফোন নাম্বারটির ফরম্যাট সঠিক নয়।\n\n"
                "*করণীয়:*\n"
                "• অবশ্যই `+` ও কান্ট্রি কোডসহ পুরো নাম্বার পাঠান (যেমন: `+8801712345678` বা `+1 555-123-4567`)।",
                reply_markup=InlineKeyboardMarkup(
                    [[InlineKeyboardButton("❌ Cancel", callback_data="accounts")]]
                ),
                parse_mode="Markdown",
            )
            return

        # Clean slate + atomic in-flight lock before opening any TelegramClient.
        _otp_in_flight.add(user_id)
        client: TelegramClient | None = None
        progress = None
        try:
            await _clear_otp_temp_state(user_id)
            progress = await msg.reply_text(
                f"📲 *Sending OTP to* `{phone}`…\nPlease wait ⏳",
                parse_mode="Markdown",
            )
            client = _create_temp_client(api_id_int, api_hash_clean, phone=phone)
            await asyncio.wait_for(client.connect(), timeout=_TEL_TIMEOUT)
            sent = await asyncio.wait_for(
                client.send_code_request(phone), timeout=_TEL_TIMEOUT
            )
            state["data"]["api_id"] = str(api_id_int)
            state["data"]["api_hash"] = api_hash_clean
            state["data"]["phone"] = phone
            state["data"]["phone_code_hash"] = sent.phone_code_hash
            state["data"]["_client"] = client
            state["data"]["_last_otp_ts"] = time.monotonic()
            client = None  # ownership transferred to user_states
            state["step"] = "reg_auto_otp"
            prompt_text = _otp_prompt_text(phone, sent)
            kb = _otp_kb("acc_add_resend_otp", "accounts")
            try:
                await progress.edit_text(
                    prompt_text,
                    reply_markup=kb,
                    parse_mode="Markdown",
                )
            except Exception:
                await msg.reply_text(
                    prompt_text,
                    reply_markup=kb,
                    parse_mode="Markdown",
                )
        except PhoneNumberInvalidError as e:
            await _disconnect_quietly(client)
            await _clear_otp_temp_state(user_id)
            err_text = _format_otp_error(e) + "\n\nPlease send the corrected phone number:"
            kb = InlineKeyboardMarkup(
                [[InlineKeyboardButton("❌ Cancel", callback_data="accounts")]]
            )
            try:
                if progress is not None:
                    await progress.edit_text(err_text, reply_markup=kb, parse_mode="Markdown")
                else:
                    await msg.reply_text(err_text, reply_markup=kb, parse_mode="Markdown")
            except Exception:
                await msg.reply_text(err_text, reply_markup=kb, parse_mode="Markdown")
            # Stay on reg_auto_phone so the user can re-enter the phone number.
        except (
            SendCodeUnavailableError,
            PhoneNumberBannedError,
            ApiIdInvalidError,
            ApiIdPublishedFloodError,
            AuthRestartError,
            FloodWaitError,
            asyncio.TimeoutError,
            ConnectionError,
            OSError,
        ) as e:
            log.warning("Auto-gen: send_code_request error (%s): %s", type(e).__name__, e)
            await _disconnect_quietly(client)
            await _reset_user_state(user_id)
            err_text = _format_otp_error(e)
            kb = InlineKeyboardMarkup([[_back_button("accounts")]])
            try:
                if progress is not None:
                    await progress.edit_text(err_text, reply_markup=kb, parse_mode="Markdown")
                else:
                    await msg.reply_text(err_text, reply_markup=kb, parse_mode="Markdown")
            except Exception:
                await msg.reply_text(err_text, reply_markup=kb, parse_mode="Markdown")
        except Exception as e:
            log.exception("Auto-gen: send_code_request failed")
            await _disconnect_quietly(client)
            await _reset_user_state(user_id)
            err_text = _format_otp_error(e)
            kb = InlineKeyboardMarkup([[_back_button("accounts")]])
            try:
                if progress is not None:
                    await progress.edit_text(err_text, reply_markup=kb, parse_mode="Markdown")
                else:
                    await msg.reply_text(err_text, reply_markup=kb, parse_mode="Markdown")
            except Exception:
                await msg.reply_text(err_text, reply_markup=kb, parse_mode="Markdown")
        finally:
            _otp_in_flight.discard(user_id)

    # ── Registration: Auto Generator — OTP ─────────────────────── #
    elif step == "reg_auto_otp":
        if not _can_manage_accounts(user_id):
            await _reset_user_state(user_id)
            return
        if user_id in _otp_in_flight:
            await msg.reply_text("⏳ Verification already in progress. Please wait…")
            return
        clean_code = re.sub(r"\D", "", text)
        if not clean_code:
            await msg.reply_text(
                "❗ Please enter the numeric OTP code separated by spaces or dashes "
                "(e.g. `1 2 3 4 5` or `12-34-5`).",
                reply_markup=_otp_kb("acc_add_resend_otp", "accounts"),
                parse_mode="Markdown",
            )
            return
        d = state["data"]
        client: TelegramClient | None = d.get("_client")
        phone = d.get("phone")
        phone_code_hash = d.get("phone_code_hash")
        if client is None or not phone or not phone_code_hash:
            await _reset_user_state(user_id)
            await msg.reply_text(
                "❌ *OTP session expired.* Please start again.",
                reply_markup=InlineKeyboardMarkup([[_back_button("accounts")]]),
                parse_mode="Markdown",
            )
            return
        _otp_in_flight.add(user_id)
        try:
            if not client.is_connected():
                await asyncio.wait_for(client.connect(), timeout=_TEL_TIMEOUT)
            await asyncio.wait_for(
                client.sign_in(
                    phone=phone,
                    code=clean_code,
                    phone_code_hash=phone_code_hash,
                ),
                timeout=_TEL_TIMEOUT,
            )
            # Success — extract session string before disconnecting.
            session_str = (client.session.save() or "").strip()
            await _disconnect_quietly(client)
            state["data"].pop("_client", None)
            user_states.pop(user_id, None)
            if not session_str:
                await msg.reply_text(
                    "❌ *Telegram login succeeded but session string was empty.* Please try again.",
                    reply_markup=InlineKeyboardMarkup([[_back_button("accounts")]]),
                    parse_mode="Markdown",
                )
                return
            try:
                acc = db.add_account(
                    owner_id=user_id,
                    name=d["name"],
                    phone=phone,
                    api_id=d["api_id"],
                    api_hash=d["api_hash"],
                    session_str=session_str,
                )
            except Exception as e:
                log.exception("Failed to save auto-gen account to DB")
                await msg.reply_text(
                    f"❌ Telegram login succeeded, but saving to database failed: `{e}`",
                    reply_markup=InlineKeyboardMarkup([[_back_button("accounts")]]),
                    parse_mode="Markdown",
                )
                return
            try:
                await reactor.add_client(acc)
                status_msg = "🟢 Connected successfully!"
            except Exception as e:
                log.exception("Failed to connect auto-gen account %s", acc["id"])
                db.update_account_status(acc["id"], "failed")
                status_msg = f"🔴 Saved but connection failed: `{e}`"
            await msg.reply_text(
                f"✅ *Account registered via Auto Generator!*\n\n{status_msg}",
                reply_markup=InlineKeyboardMarkup([[_back_button("accounts")]]),
                parse_mode="Markdown",
            )
        except SessionPasswordNeededError:
            # 2FA required.
            state["step"] = "reg_auto_2fa"
            await msg.reply_text(
                "🔒 *Two-Step Verification Required*\n\n"
                "This account has a cloud password enabled.\n"
                "Please enter your *2FA password*:\n\n"
                "💡 _Type /cancel to abort._",
                reply_markup=InlineKeyboardMarkup(
                    [[InlineKeyboardButton("❌ Cancel", callback_data="accounts")]]
                ),
                parse_mode="Markdown",
            )
        except PhoneCodeInvalidError as e:
            await msg.reply_text(
                _format_otp_error(e),
                reply_markup=_otp_kb("acc_add_resend_otp", "accounts"),
                parse_mode="Markdown",
            )
            # Stay on reg_auto_otp step so user can re-enter.
        except PhoneCodeExpiredError as e:
            await msg.reply_text(
                _format_otp_error(e),
                reply_markup=_otp_kb("acc_add_resend_otp", "accounts"),
                parse_mode="Markdown",
            )
        except (FloodWaitError, asyncio.TimeoutError, ConnectionError, OSError) as e:
            log.warning("Auto-gen OTP sign_in transient/rate error (%s): %s", type(e).__name__, e)
            await msg.reply_text(
                _format_otp_error(e),
                reply_markup=_otp_kb("acc_add_resend_otp", "accounts"),
                parse_mode="Markdown",
            )
        except Exception as e:
            log.exception("Auto-gen: sign_in failed")
            await _reset_user_state(user_id)
            await msg.reply_text(
                _format_otp_error(e),
                reply_markup=InlineKeyboardMarkup([[_back_button("accounts")]]),
                parse_mode="Markdown",
            )
        finally:
            _otp_in_flight.discard(user_id)

    # ── Registration: Auto Generator — 2FA ─────────────────────── #
    elif step == "reg_auto_2fa":
        if not _can_manage_accounts(user_id):
            await _reset_user_state(user_id)
            return
        if user_id in _otp_in_flight:
            await msg.reply_text("⏳ Verification already in progress. Please wait…")
            return
        password = text.strip()
        if not password:
            await msg.reply_text("❗ Password cannot be empty.")
            return
        d = state["data"]
        client = d.get("_client")
        if client is None:
            await _reset_user_state(user_id)
            await msg.reply_text(
                "❌ *Login session expired.* Please start again.",
                reply_markup=InlineKeyboardMarkup([[_back_button("accounts")]]),
                parse_mode="Markdown",
            )
            return
        _otp_in_flight.add(user_id)
        try:
            if not client.is_connected():
                await asyncio.wait_for(client.connect(), timeout=_TEL_TIMEOUT)
            await asyncio.wait_for(
                client.sign_in(password=password),
                timeout=_TEL_TIMEOUT,
            )
            session_str = (client.session.save() or "").strip()
            await _disconnect_quietly(client)
            state["data"].pop("_client", None)
            user_states.pop(user_id, None)
            if not session_str:
                await msg.reply_text(
                    "❌ *2FA login succeeded but session string was empty.* Please try again.",
                    reply_markup=InlineKeyboardMarkup([[_back_button("accounts")]]),
                    parse_mode="Markdown",
                )
                return
            try:
                acc = db.add_account(
                    owner_id=user_id,
                    name=d["name"],
                    phone=d["phone"],
                    api_id=d["api_id"],
                    api_hash=d["api_hash"],
                    session_str=session_str,
                )
            except Exception as e:
                log.exception("Failed to save auto-gen 2FA account to DB")
                await msg.reply_text(
                    f"❌ Telegram 2FA login succeeded, but saving to database failed: `{e}`",
                    reply_markup=InlineKeyboardMarkup([[_back_button("accounts")]]),
                    parse_mode="Markdown",
                )
                return
            try:
                await reactor.add_client(acc)
                status_msg = "🟢 Connected successfully!"
            except Exception as e:
                log.exception("Failed to connect auto-gen account %s", acc["id"])
                db.update_account_status(acc["id"], "failed")
                status_msg = f"🔴 Saved but connection failed: `{e}`"
            await msg.reply_text(
                f"✅ *Account registered via Auto Generator!*\n\n{status_msg}",
                reply_markup=InlineKeyboardMarkup([[_back_button("accounts")]]),
                parse_mode="Markdown",
            )
        except PasswordHashInvalidError as e:
            await msg.reply_text(
                _format_otp_error(e),
                reply_markup=InlineKeyboardMarkup(
                    [[InlineKeyboardButton("❌ Cancel", callback_data="accounts")]]
                ),
                parse_mode="Markdown",
            )
            # Stay on reg_auto_2fa step.
        except (FloodWaitError, asyncio.TimeoutError, ConnectionError, OSError) as e:
            log.warning("Auto-gen 2FA transient/rate error (%s): %s", type(e).__name__, e)
            await msg.reply_text(
                _format_otp_error(e),
                reply_markup=InlineKeyboardMarkup(
                    [[InlineKeyboardButton("❌ Cancel", callback_data="accounts")]]
                ),
                parse_mode="Markdown",
            )
        except Exception as e:
            log.exception("Auto-gen: 2FA sign_in failed")
            await _reset_user_state(user_id)
            await msg.reply_text(
                _format_otp_error(e),
                reply_markup=InlineKeyboardMarkup([[_back_button("accounts")]]),
                parse_mode="Markdown",
            )
        finally:
            _otp_in_flight.discard(user_id)

    # ── Rebind: OTP ────────────────────────────────────────────── #
    elif step == "rebind_otp":
        if not _can_manage_accounts(user_id):
            await _reset_user_state(user_id)
            return
        if user_id in _otp_in_flight:
            await msg.reply_text("⏳ Verification already in progress. Please wait…")
            return
        d = state["data"]
        acc_id = d.get("account_id")
        back_target = f"acc:{acc_id}" if acc_id else "accounts"
        clean_code = re.sub(r"\D", "", text)
        if not clean_code:
            await msg.reply_text(
                "❗ Please enter the numeric OTP code separated by spaces or dashes "
                "(e.g. `1 2 3 4 5` or `12-34-5`).",
                reply_markup=_otp_kb("acc_rebind_resend_otp", back_target),
                parse_mode="Markdown",
            )
            return
        client = d.get("_client")
        phone = d.get("phone")
        phone_code_hash = d.get("phone_code_hash")
        if client is None or not phone or not phone_code_hash or not acc_id:
            await _reset_user_state(user_id)
            await msg.reply_text(
                "❌ *OTP session expired.* Please start rebind again.",
                reply_markup=InlineKeyboardMarkup([[_back_button(back_target)]]),
                parse_mode="Markdown",
            )
            return
        _otp_in_flight.add(user_id)
        try:
            if not client.is_connected():
                await asyncio.wait_for(client.connect(), timeout=_TEL_TIMEOUT)
            await asyncio.wait_for(
                client.sign_in(
                    phone=phone,
                    code=clean_code,
                    phone_code_hash=phone_code_hash,
                ),
                timeout=_TEL_TIMEOUT,
            )
            # Success — extract session.
            session_str = (client.session.save() or "").strip()
            await _disconnect_quietly(client)
            state["data"].pop("_client", None)
            user_states.pop(user_id, None)
            if not session_str:
                await msg.reply_text(
                    "❌ *Login succeeded but session string was empty.* Please try rebind again.",
                    reply_markup=InlineKeyboardMarkup([[_back_button(f"acc:{acc_id}")]]),
                    parse_mode="Markdown",
                )
                return
            if not db.update_account_session(acc_id, session_str):
                await msg.reply_text(
                    "❌ *Telegram login succeeded, but saving the new session to the database failed.*\n"
                    "Please try rebinding again.",
                    reply_markup=InlineKeyboardMarkup([[_back_button(f"acc:{acc_id}")]]),
                    parse_mode="Markdown",
                )
                return
            # Reconnect in reactor.
            await reactor.remove_client(acc_id)
            refreshed = db.get_account(acc_id)
            connect_status = "🟢 Fresh session saved and reactor reloaded."
            if refreshed:
                try:
                    await reactor.add_client(refreshed)
                except Exception as e:
                    log.exception("Rebind: failed to reconnect account %s", acc_id)
                    db.update_account_status(acc_id, "failed")
                    connect_status = f"🟡 Fresh session saved, but reactor connect failed: `{e}`"
            await msg.reply_text(
                f"✅ *Account rebound successfully!*\n\n{connect_status}",
                reply_markup=InlineKeyboardMarkup([[_back_button(f"acc:{acc_id}")]]),
                parse_mode="Markdown",
            )
        except SessionPasswordNeededError:
            state["step"] = "rebind_2fa"
            await msg.reply_text(
                "🔒 *Two-Step Verification Required*\n\n"
                "Please enter your *2FA password*:\n\n"
                "💡 _Type /cancel to abort._",
                reply_markup=InlineKeyboardMarkup(
                    [[InlineKeyboardButton("❌ Cancel", callback_data=f"acc:{acc_id}")]]
                ),
                parse_mode="Markdown",
            )
        except PhoneCodeInvalidError as e:
            await msg.reply_text(
                _format_otp_error(e),
                reply_markup=_otp_kb("acc_rebind_resend_otp", f"acc:{acc_id}"),
                parse_mode="Markdown",
            )
        except PhoneCodeExpiredError as e:
            await msg.reply_text(
                _format_otp_error(e),
                reply_markup=_otp_kb("acc_rebind_resend_otp", f"acc:{acc_id}"),
                parse_mode="Markdown",
            )
        except (FloodWaitError, asyncio.TimeoutError, ConnectionError, OSError) as e:
            log.warning("Rebind OTP sign_in transient/rate error (%s): %s", type(e).__name__, e)
            await msg.reply_text(
                _format_otp_error(e),
                reply_markup=_otp_kb("acc_rebind_resend_otp", f"acc:{acc_id}"),
                parse_mode="Markdown",
            )
        except Exception as e:
            log.exception("Rebind: sign_in failed")
            await _reset_user_state(user_id)
            await msg.reply_text(
                _format_otp_error(e),
                reply_markup=InlineKeyboardMarkup([[_back_button(f"acc:{acc_id}")]]),
                parse_mode="Markdown",
            )
        finally:
            _otp_in_flight.discard(user_id)

    # ── Rebind: 2FA ────────────────────────────────────────────── #
    elif step == "rebind_2fa":
        if not _can_manage_accounts(user_id):
            await _reset_user_state(user_id)
            return
        if user_id in _otp_in_flight:
            await msg.reply_text("⏳ Verification already in progress. Please wait…")
            return
        password = text.strip()
        if not password:
            await msg.reply_text("❗ Password cannot be empty.")
            return
        d = state["data"]
        client = d.get("_client")
        acc_id = d.get("account_id")
        back_target = f"acc:{acc_id}" if acc_id else "accounts"
        if client is None or not acc_id:
            await _reset_user_state(user_id)
            await msg.reply_text(
                "❌ *Login session expired.* Please start rebind again.",
                reply_markup=InlineKeyboardMarkup([[_back_button(back_target)]]),
                parse_mode="Markdown",
            )
            return
        _otp_in_flight.add(user_id)
        try:
            if not client.is_connected():
                await asyncio.wait_for(client.connect(), timeout=_TEL_TIMEOUT)
            await asyncio.wait_for(
                client.sign_in(password=password),
                timeout=_TEL_TIMEOUT,
            )
            session_str = (client.session.save() or "").strip()
            await _disconnect_quietly(client)
            state["data"].pop("_client", None)
            user_states.pop(user_id, None)
            if not session_str:
                await msg.reply_text(
                    "❌ *2FA login succeeded but session string was empty.* Please try rebind again.",
                    reply_markup=InlineKeyboardMarkup([[_back_button(f"acc:{acc_id}")]]),
                    parse_mode="Markdown",
                )
                return
            if not db.update_account_session(acc_id, session_str):
                await msg.reply_text(
                    "❌ *2FA login succeeded, but saving the new session to the database failed.*\n"
                    "Please try rebinding again.",
                    reply_markup=InlineKeyboardMarkup([[_back_button(f"acc:{acc_id}")]]),
                    parse_mode="Markdown",
                )
                return
            await reactor.remove_client(acc_id)
            refreshed = db.get_account(acc_id)
            connect_status = "🟢 Fresh session saved and reactor reloaded."
            if refreshed:
                try:
                    await reactor.add_client(refreshed)
                except Exception as e:
                    log.exception("Rebind 2FA: failed to reconnect account %s", acc_id)
                    db.update_account_status(acc_id, "failed")
                    connect_status = f"🟡 Fresh session saved, but reactor connect failed: `{e}`"
            await msg.reply_text(
                f"✅ *Account rebound successfully!*\n\n{connect_status}",
                reply_markup=InlineKeyboardMarkup([[_back_button(f"acc:{acc_id}")]]),
                parse_mode="Markdown",
            )
        except PasswordHashInvalidError as e:
            await msg.reply_text(
                _format_otp_error(e),
                reply_markup=InlineKeyboardMarkup(
                    [[InlineKeyboardButton("❌ Cancel", callback_data=f"acc:{acc_id}")]]
                ),
                parse_mode="Markdown",
            )
        except (FloodWaitError, asyncio.TimeoutError, ConnectionError, OSError) as e:
            log.warning("Rebind 2FA transient/rate error (%s): %s", type(e).__name__, e)
            await msg.reply_text(
                _format_otp_error(e),
                reply_markup=InlineKeyboardMarkup(
                    [[InlineKeyboardButton("❌ Cancel", callback_data=f"acc:{acc_id}")]]
                ),
                parse_mode="Markdown",
            )
        except Exception as e:
            log.exception("Rebind: 2FA sign_in failed")
            await _reset_user_state(user_id)
            await msg.reply_text(
                _format_otp_error(e),
                reply_markup=InlineKeyboardMarkup([[_back_button(f"acc:{acc_id}")]]),
                parse_mode="Markdown",
            )
        finally:
            _otp_in_flight.discard(user_id)

    # ── Rename Account (Owner Only) ────────────────────────────── #
    elif step == "rename_account":
        role = _get_role(user_id)
        is_owner = (role == "owner") or _is_permanent_owner(user_id)

        if not is_owner:
            await _reset_user_state(user_id)
            await msg.reply_text("⛔ Owner only.")
            return

        d = state["data"]
        acc_id = d["account_id"]
        old_name = d.get("old_name", "Account")
        new_name = text.strip()

        if not new_name or len(new_name) > 64:
            await msg.reply_text(
                "❗ Invalid name. Name must be between 1 and 64 characters.\n"
                "Please enter a valid name or type /cancel to abort:",
                reply_markup=InlineKeyboardMarkup([
                    [InlineKeyboardButton("❌ Cancel", callback_data=f"acc_cancel_rename:{acc_id}")]
                ]),
            )
            return

        user_states.pop(user_id, None)
        progress = await msg.reply_text(
            f"🔄 *Renaming Account…*\n"
            f"`{old_name}` ➔ *{new_name}*\n"
            f"Updating Telegram profile and database… ⏳",
            parse_mode="Markdown",
        )

        try:
            ok, reason = await reactor.rename_single_account(acc_id, new_name)
        finally:
            reactor.include_account(acc_id)

        if ok:
            try:
                await progress.edit_text(
                    f"✅ *Account Renamed Successfully!*\n\n"
                    f"• *Old Name:* `{old_name}`\n"
                    f"• *New Name:* *{new_name}*\n"
                    f"• *Telegram Profile:* Updated\n"
                    f"• *Database:* Updated\n\n"
                    f"🟢 Account restored to active sweeps.",
                    reply_markup=InlineKeyboardMarkup([[_back_button(f"acc:{acc_id}")]]),
                    parse_mode="Markdown",
                )
            except Exception:
                await msg.reply_text(
                    f"✅ *Account Renamed Successfully!*\n\n"
                    f"• *Old Name:* `{old_name}`\n"
                    f"• *New Name:* *{new_name}*",
                    reply_markup=InlineKeyboardMarkup([[_back_button(f"acc:{acc_id}")]]),
                    parse_mode="Markdown",
                )
        else:
            try:
                await progress.edit_text(
                    f"❌ *Failed to Rename Account*\n\n"
                    f"• *Account:* `{old_name}`\n"
                    f"• *Reason:* `{reason}`\n\n"
                    f"Account restored to active sweeps.",
                    reply_markup=InlineKeyboardMarkup([[_back_button(f"acc:{acc_id}")]]),
                    parse_mode="Markdown",
                )
            except Exception:
                await msg.reply_text(
                    f"❌ *Failed to Rename Account*\n\nReason: `{reason}`",
                    reply_markup=InlineKeyboardMarkup([[_back_button(f"acc:{acc_id}")]]),
                    parse_mode="Markdown",
                )

    # ── Check mode ─────────────────────────────────────────────── #
    elif step == "check":
        acc_id = state["data"]["account_id"]
        user_states.pop(user_id, None)
        result = await reactor.check_react(acc_id, text.strip())
        await msg.reply_text(
            result,
            reply_markup=InlineKeyboardMarkup([[_back_button(f"acc:{acc_id}")]]),
            parse_mode="Markdown",
        )

        
    # ── Instant Reaction ───────────────────────────────────────── #
    elif step == "instant_react":
        user_states.pop(user_id, None)
        post_link = text.strip()
        progress = await msg.reply_text(
            "⚡ *Triggering reactions across all accounts…*\n"
            "Please wait ⏳",
            parse_mode="Markdown",
        )
        result = await reactor.instant_react(post_link)
        try:
            await progress.edit_text(
                result,
                reply_markup=InlineKeyboardMarkup([[_back_button()]]),
                parse_mode="Markdown",
            )
        except Exception:
            await msg.reply_text(
                result,
                reply_markup=InlineKeyboardMarkup([[_back_button()]]),
                parse_mode="Markdown",
            )

    # ── Add channel (link / @username / numeric ID) ────────────── #
    elif step == "add_channel":
        user_states.pop(user_id, None)
        raw = text.strip()

        if raw.startswith("https://t.me/") or raw.startswith("http://t.me/") or raw.startswith("@") or raw.startswith("t.me/"):
            progress = await msg.reply_text(
                "🔄 Resolving channel…",
                reply_markup=InlineKeyboardMarkup(
                    [[InlineKeyboardButton("❌ Cancel", callback_data="channels")]]
                ),
            )
            result = await reactor.resolve_channel_entity(raw)
            if isinstance(result, str):
                try:
                    await progress.edit_text(
                        result,
                        reply_markup=InlineKeyboardMarkup([[_back_button("channels")]]),
                        parse_mode="Markdown",
                    )
                except Exception:
                    await msg.reply_text(
                        result,
                        reply_markup=InlineKeyboardMarkup([[_back_button("channels")]]),
                        parse_mode="Markdown",
                    )
                return

            if len(result) == 4:
                channel_id, channel_name, username, invite_link = result
            else:
                channel_id, channel_name = result[:2]
                username, invite_link = None, None

            try:
                db.add_channel(
                    channel_id, channel_name, user_id,
                    username=username, invite_link=invite_link,
                )
                await reactor.reload_channels()
                ch_dict = {
                    "channel_id": channel_id,
                    "channel_name": channel_name,
                    "username": username,
                    "invite_link": invite_link,
                }
                await reactor.auto_join_all_accounts(ch_dict)
                route_desc = f"@{username}" if username else ("Private Invite Link" if invite_link else f"`{channel_id}`")
                try:
                    await progress.edit_text(
                        f"✅ Channel *{channel_name}* (`{channel_id}`) added!\n"
                        f"Routing: `{route_desc}`\n"
                        f"All accounts auto-joined.",
                        reply_markup=InlineKeyboardMarkup([[_back_button("channels")]]),
                        parse_mode="Markdown",
                    )
                except Exception:
                    await msg.reply_text(
                        f"✅ Channel *{channel_name}* (`{channel_id}`) added!\n"
                        f"Routing: `{route_desc}`\n"
                        f"All accounts auto-joined.",
                        reply_markup=InlineKeyboardMarkup([[_back_button("channels")]]),
                        parse_mode="Markdown",
                    )
            except Exception as e:
                log.exception("Failed to add channel")
                try:
                    await progress.edit_text(
                        f"❌ Failed: `{e}`",
                        reply_markup=InlineKeyboardMarkup([[_back_button("channels")]]),
                        parse_mode="Markdown",
                    )
                except Exception:
                    await msg.reply_text(
                        f"❌ Failed: `{e}`",
                        reply_markup=InlineKeyboardMarkup([[_back_button("channels")]]),
                        parse_mode="Markdown",
                    )

        else:
            parts = raw.split(maxsplit=1)
            if len(parts) < 2:
                await msg.reply_text(
                    "❗ Send a channel link, @username, or numeric ID + name.\n"
                    "Examples:\n"
                    "• `https://t.me/channelname`\n"
                    "• `@channelname`\n"
                    "• `https://t.me/+invitehash`\n"
                    "• `-1001234567890 My Channel`",
                    reply_markup=InlineKeyboardMarkup([[_back_button("channels")]]),
                    parse_mode="Markdown",
                )
                return
            try:
                channel_id = int(parts[0])
            except ValueError:
                await msg.reply_text(
                    "❗ Channel ID must be numeric, or use a link / @username.",
                    reply_markup=InlineKeyboardMarkup([[_back_button("channels")]]),
                )
                return
            channel_name = parts[1]
            try:
                db.add_channel(channel_id, channel_name, user_id)
                await reactor.reload_channels()
                # Master account fallback backfill
                metadata = await reactor.ensure_channel_metadata(channel_id)
                ch_dict = {
                    "channel_id": channel_id,
                    "channel_name": channel_name,
                    "username": metadata.get("username") if metadata else None,
                    "invite_link": metadata.get("invite_link") if metadata else None,
                }
                await reactor.auto_join_all_accounts(ch_dict)
                await msg.reply_text(
                    f"✅ Channel *{channel_name}* added!\n"
                    f"All accounts auto-joined.",
                    reply_markup=InlineKeyboardMarkup([[_back_button("channels")]]),
                    parse_mode="Markdown",
                )
            except Exception as e:
                log.exception("Failed to add channel")
                await msg.reply_text(
                    f"❌ Failed: `{e}`",
                    reply_markup=InlineKeyboardMarkup([[_back_button("channels")]]),
                    parse_mode="Markdown",
                )

    # ── Add emoji ──────────────────────────────────────────────── #
    elif step == "add_emoji":
        user_states.pop(user_id, None)
        emoji = text.strip()
        if not emoji:
            await msg.reply_text(
                "❗ Send a valid emoji.",
                reply_markup=InlineKeyboardMarkup([[_back_button("emojis")]]),
            )
            return
        try:
            db.add_emoji(emoji, user_id)
            await reactor.reload_emojis()
            await msg.reply_text(
                f"✅ Emoji {emoji} added!",
                reply_markup=InlineKeyboardMarkup([[_back_button("emojis")]]),
            )
        except Exception as e:
            log.exception("Failed to add emoji")
            await msg.reply_text(
                f"❌ Failed: `{e}`",
                reply_markup=InlineKeyboardMarkup([[_back_button("emojis")]]),
                parse_mode="Markdown",
            )


    # ── Add role – step 1: receive user ID or @username ────────── #
    elif step == "add_role_user":
        if not _can_manage_roles(user_id):
            user_states.pop(user_id, None)
            return
        raw = text.strip()

        if raw.startswith("@"):
            progress = await msg.reply_text(
                f"🔄 Resolving `{raw}`…", parse_mode="Markdown"
            )
            resolved = await reactor.resolve_user_id(raw)
            if isinstance(resolved, str):
                user_states.pop(user_id, None)
                try:
                    await progress.edit_text(
                        resolved,
                        reply_markup=InlineKeyboardMarkup([[_back_button("admins")]]),
                        parse_mode="Markdown",
                    )
                except Exception:
                    await msg.reply_text(
                        resolved,
                        reply_markup=InlineKeyboardMarkup([[_back_button("admins")]]),
                        parse_mode="Markdown",
                    )
                return
            target_uid = resolved
        elif raw.isdigit() or (raw.startswith("-") and raw[1:].isdigit()):
            target_uid = int(raw)
        else:
            await msg.reply_text(
                "❗ Send a numeric User ID or @username.",
                reply_markup=InlineKeyboardMarkup([[_back_button("admins")]]),
            )
            return

        if _is_permanent_owner(target_uid):
            await msg.reply_text(
                "ℹ️ The permanent owner is always authorised — no need to add.",
                reply_markup=InlineKeyboardMarkup([[_back_button("admins")]]),
            )
            user_states.pop(user_id, None)
            return
        if target_uid in db.get_authorized_ids():
            await msg.reply_text(
                "ℹ️ This user already has a role. Revoke first to change it.",
                reply_markup=InlineKeyboardMarkup([[_back_button("admins")]]),
            )
            user_states.pop(user_id, None)
            return
        state["step"] = "add_role_select"
        state["data"]["target_user_id"] = target_uid
        await msg.reply_text(
            f"Choose a role for `{target_uid}`:",
            reply_markup=_role_select_kb(),
            parse_mode="Markdown",
        )


# ================================================================== #
#  Application wiring                                                 #
# ================================================================== #

def setup_handlers(app: Application, database: Database, react: Reactor) -> None:
    """Register all handlers and inject shared dependencies."""
    global db, reactor  # noqa: PLW0603
    db = database
    reactor = react

    app.add_handler(CommandHandler("start", cmd_start))
    app.add_handler(CommandHandler("cancel", cmd_cancel))
    app.add_handler(CommandHandler("stats", cmd_stats))
    app.add_handler(CommandHandler("addadmin", cmd_addadmin))
    app.add_handler(CallbackQueryHandler(callback_handler))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, text_handler))

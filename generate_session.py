"""Standalone Telethon StringSession Generator for Windows / CLI.

Generates a Telethon StringSession interactively on your local PC using the
exact same Desktop client metadata used by the bot (`bot_handlers.py` and
`reactor.py`), so you can paste it directly into the bot's
"Manual Session Paste" option.

Usage (Windows PowerShell / CMD):
    python generate_session.py
"""

from __future__ import annotations

import asyncio
import getpass
import hashlib
import os
import re
import sys
import time
from datetime import datetime
from pathlib import Path

try:
    from telethon import TelegramClient
    from telethon.errors import (
        ApiIdInvalidError,
        AuthRestartError,
        FloodWaitError,
        PasswordHashInvalidError,
        PhoneCodeExpiredError,
        PhoneCodeInvalidError,
        PhoneNumberBannedError,
        PhoneNumberInvalidError,
        SessionPasswordNeededError,
    )
    from telethon.sessions import StringSession
except ImportError:
    print(
        "\n[ERROR] The 'telethon' package is not installed.\n"
        "বাংলা অর্থ: আপনার পিসিতে 'telethon' লাইব্রেরিটি ইনস্টল করা নেই।\n"
        "করণীয়: নিচের কমান্ডটি রান করে ইনস্টল করুন:\n"
        "    pip install telethon\n"
    )
    sys.exit(1)

try:
    from telethon.errors import SendCodeUnavailableError
except ImportError:
    class SendCodeUnavailableError(Exception):  # type: ignore[no-redef]
        """Fallback placeholder for older Telethon versions."""

try:
    from telethon.errors import ApiIdPublishedFloodError
except ImportError:
    class ApiIdPublishedFloodError(Exception):  # type: ignore[no-redef]
        """Fallback placeholder for older Telethon versions."""


# Per-account client fingerprint pool matching config.py / reactor.py / bot_handlers.py.
try:
    from config import get_client_profile as _get_client_profile
except Exception:
    _FALLBACK_PROFILES: tuple[dict[str, str], ...] = (
        {"device_model": "Desktop", "system_version": "Windows 10", "app_version": "5.2.3-x64", "lang_code": "en", "system_lang_code": "en-US"},
        {"device_model": "Desktop", "system_version": "Windows 11", "app_version": "5.4.1-x64", "lang_code": "en", "system_lang_code": "en-US"},
        {"device_model": "MacBook Air", "system_version": "macOS 14.5", "app_version": "10.14.2", "lang_code": "en", "system_lang_code": "en-GB"},
        {"device_model": "MacBook Pro", "system_version": "macOS 13.6", "app_version": "10.13.1", "lang_code": "en", "system_lang_code": "en-US"},
        {"device_model": "Samsung Galaxy S23", "system_version": "SDK 34", "app_version": "10.14.5", "lang_code": "en", "system_lang_code": "en-US"},
        {"device_model": "Samsung Galaxy A54", "system_version": "SDK 33", "app_version": "10.13.2", "lang_code": "en", "system_lang_code": "en-GB"},
        {"device_model": "Google Pixel 8", "system_version": "SDK 34", "app_version": "10.14.5", "lang_code": "en", "system_lang_code": "en-US"},
        {"device_model": "Xiaomi 13", "system_version": "SDK 33", "app_version": "10.12.0", "lang_code": "en", "system_lang_code": "en-US"},
        {"device_model": "iPhone 14 Pro", "system_version": "17.5.1", "app_version": "10.14.3", "lang_code": "en", "system_lang_code": "en-US"},
        {"device_model": "iPhone 15", "system_version": "17.6", "app_version": "10.15.0", "lang_code": "en", "system_lang_code": "en-GB"},
    )

    def _get_client_profile(
        seed: str | None = None,
        *,
        phone: str | None = None,
        api_id: int | str | None = None,
        account_id: str | None = None,
    ) -> dict[str, str]:
        if seed:
            key = seed
        elif phone:
            clean_p = re.sub(r"[\s\-\(\)]", "", str(phone).strip())
            key = f"phone:{clean_p}" if clean_p else "default"
        elif account_id:
            key = f"acc:{account_id}"
        elif api_id is not None:
            key = f"api:{str(api_id).strip()}"
        else:
            key = "default"
        digest = hashlib.sha256(key.encode("utf-8")).digest()
        return dict(_FALLBACK_PROFILES[int.from_bytes(digest[:4], "big") % len(_FALLBACK_PROFILES)])

_RPC_TIMEOUT = 25.0
_RESEND_COOLDOWN = 30.0
_OUTPUT_FILE = Path(__file__).resolve().parent / "generated_sessions.txt"


def _configure_console_encoding() -> None:
    """Ensure UTF-8 output does not crash on legacy Windows CMD code pages."""
    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if callable(reconfigure):
            try:
                reconfigure(encoding="utf-8", errors="replace")
            except Exception:
                pass


def _load_dotenv_values() -> dict[str, str]:
    """Read key=value pairs from a local .env file if present (optional)."""
    env_path = Path(__file__).resolve().parent / ".env"
    values: dict[str, str] = {}

    try:
        from dotenv import load_dotenv  # type: ignore[import-not-found]
        load_dotenv(env_path)
    except Exception:
        pass

    if env_path.is_file():
        try:
            for raw_line in env_path.read_text(encoding="utf-8", errors="ignore").splitlines():
                line = raw_line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                key, val = line.split("=", 1)
                key = key.strip()
                val = val.strip().strip('"').strip("'")
                if key:
                    values[key] = val
        except Exception:
            pass

    for key in ("API_ID", "TELEGRAM_API_ID", "API_HASH", "TELEGRAM_API_HASH"):
        env_val = os.getenv(key)
        if env_val:
            values[key] = env_val.strip()

    return values


def _sanitize_phone(raw: str) -> str | None:
    """Strip spaces, dashes, and parentheses; validate +<6-15 digits>."""
    cleaned = re.sub(r"[\s\-\(\)]", "", raw.strip())
    if not re.fullmatch(r"\+\d{6,15}", cleaned):
        return None
    return cleaned


def _validate_api_id(raw: str) -> int | None:
    cleaned = raw.strip()
    if not cleaned.isascii() or not cleaned.isdigit():
        return None
    val = int(cleaned)
    return val if val > 0 else None


def _validate_api_hash(raw: str) -> str | None:
    cleaned = raw.strip()
    if not cleaned or any(c.isspace() for c in cleaned):
        return None
    return cleaned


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


def _is_options_exhausted(exc: Exception) -> bool:
    if isinstance(exc, SendCodeUnavailableError):
        return True
    msg = str(exc).lower()
    return (
        "all available options for this type of number were already used" in msg
        or "all available options" in msg
        or "send_code_unavailable" in msg
    )


def _format_auth_error(exc: Exception, *, is_resend: bool = False) -> str:
    """Return a clean technical summary + Bangla meaning + actionable steps
    without exposing raw Telethon RPC stack strings."""
    if _is_options_exhausted(exc):
        return (
            "\n[ERROR] OTP Delivery Options Exhausted\n"
            "  বাংলা অর্থ : টেলিগ্রাম থেকে এই নাম্বারে কোড পাঠানোর সব অপশন (App / SMS / Call) সাময়িকভাবে শেষ হয়ে গেছে।\n"
            "  করণীয়     :\n"
            "    1. কিছু সময় অপেক্ষা করে আবার এই নাম্বারে চেষ্টা করুন।\n"
            "    2. আপনার অফিসিয়াল Telegram অ্যাপে কোনো কোড এসেছে কিনা চেক করুন।\n"
            "    3. পরে ভিন্ন API ID / API Hash বা ভিন্ন নেটওয়ার্ক দিয়ে চেষ্টা করুন।\n"
            "    4. আগে তৈরি করা StringSession থাকলে বটের 'Manual Session Paste' অপশন ব্যবহার করুন।\n"
        )
    if isinstance(exc, FloodWaitError):
        wait_en, wait_bn = _format_wait_duration(exc.seconds)
        return (
            f"\n[ERROR] Telegram Rate Limit (FloodWait: {wait_en})\n"
            f"  বাংলা অর্থ : অল্প সময়ে বেশি রিকোয়েস্ট পাঠানোর কারণে টেলিগ্রাম সাময়িকভাবে লিমিট (FloodWait) দিয়েছে। অন্তত {wait_bn} অপেক্ষা করতে হবে।\n"
            "  করণীয়     :\n"
            f"    1. অন্তত {wait_bn} অপেক্ষা করে আবার চেষ্টা করুন (বারবার resend করবেন না)।\n"
            "    2. আগে তৈরি করা StringSession থাকলে বটের 'Manual Session Paste' ব্যবহার করুন।\n"
        )
    if isinstance(exc, PhoneCodeInvalidError):
        return (
            "\n[!] Invalid OTP Code\n"
            "  বাংলা অর্থ : আপনি যে OTP কোডটি দিয়েছেন সেটি ভুল।\n"
            "  করণীয়     : Telegram অ্যাপ বা SMS-এ আসা সর্বশেষ কোডটি মিলিয়ে আবার লিখুন (যেমন: 12345 বা 12-34-5)।\n"
        )
    if isinstance(exc, PhoneCodeExpiredError):
        return (
            "\n[!] OTP Code Expired\n"
            "  বাংলা অর্থ : এই OTP কোডটির মেয়াদ শেষ হয়ে গেছে (অথবা টেলিগ্রাম কোডটি বাতিল করেছে)।\n"
            "  করণীয়     : নতুন কোডের জন্য 'resend' লিখুন অথবা স্ক্রিপ্টটি নতুন করে রান করুন।\n"
        )
    if isinstance(exc, PasswordHashInvalidError):
        return (
            "\n[!] Incorrect 2FA Password\n"
            "  বাংলা অর্থ : আপনার দেওয়া Two-Step Verification (2FA) ক্লাউড পাসওয়ার্ডটি সঠিক নয়।\n"
            "  করণীয়     : বড়/ছোট হাতের অক্ষর ঠিক রেখে সঠিক 2FA পাসওয়ার্ডটি আবার লিখুন।\n"
        )
    if isinstance(exc, PhoneNumberInvalidError):
        return (
            "\n[ERROR] Invalid Phone Number\n"
            "  বাংলা অর্থ : দেওয়া ফোন নাম্বারটির ফরম্যাট সঠিক নয় বা টেলিগ্রাম নাম্বারটি গ্রহণ করেনি।\n"
            "  করণীয়     : অবশ্যই '+' এবং কান্ট্রি কোডসহ সঠিক নাম্বার দিন (যেমন: +8801712345678)।\n"
        )
    if isinstance(exc, PhoneNumberBannedError):
        return (
            "\n[ERROR] Phone Number Banned\n"
            "  বাংলা অর্থ : এই ফোন নাম্বারটি টেলিগ্রামে ব্যান বা সীমাবদ্ধ (Banned/Restricted) করা আছে।\n"
            "  করণীয়     : অন্য একটি সক্রিয় (Active) টেলিগ্রাম নাম্বার ব্যবহার করুন।\n"
        )
    if isinstance(exc, (ApiIdInvalidError, ApiIdPublishedFloodError)):
        return (
            "\n[ERROR] Invalid or Restricted API ID / API Hash\n"
            "  বাংলা অর্থ : আপনার দেওয়া API ID বা API Hash ভুল, অথবা টেলিগ্রাম এই API ক্রেডেনশিয়ালটি সীমাবদ্ধ করেছে।\n"
            "  করণীয়     : https://my.telegram.org থেকে সঠিক ও নিজস্ব API ID এবং API Hash নিয়ে আবার চেষ্টা করুন।\n"
        )
    if isinstance(exc, AuthRestartError):
        return (
            "\n[ERROR] Authorization Restart Required\n"
            "  বাংলা অর্থ : টেলিগ্রাম সার্ভার লগইন প্রক্রিয়াটি নতুন করে শুরু করতে বলেছে।\n"
            "  করণীয়     : কয়েক সেকেন্ড অপেক্ষা করে স্ক্রিপ্টটি আবার রান করুন।\n"
        )
    if isinstance(exc, (asyncio.TimeoutError, ConnectionError, OSError)):
        return (
            "\n[ERROR] Connection Timed Out / Network Error\n"
            "  বাংলা অর্থ : নেটওয়ার্ক বা সার্ভারের ধীরগতির কারণে টেলিগ্রাম সার্ভারের সাথে সংযোগ বিচ্ছিন্ন হয়েছে বা সময় শেষ (Timeout) হয়ে গেছে।\n"
            "  করণীয়     : আপনার ইন্টারনেট সংযোগ (বা VPN/Proxy থাকলে তা) চেক করে আবার চেষ্টা করুন।\n"
        )
    if is_resend:
        return (
            "\n[!] Unable to Resend OTP\n"
            "  বাংলা অর্থ : এই মুহূর্তে টেলিগ্রাম এই নাম্বারে পুনরায় OTP পাঠাতে পারেনি (অপশন সাময়িকভাবে শেষ বা সীমাবদ্ধ হতে পারে)।\n"
            "  করণীয়     :\n"
            "    1. কিছু সময় অপেক্ষা করে আবার চেষ্টা করুন এবং অফিসিয়াল Telegram অ্যাপ চেক করুন।\n"
            "    2. আগে কোনো কোড পেয়ে থাকলে সেটি লিখুন, অথবা ভিন্ন API ID / API Hash ব্যবহার করুন।\n"
        )
    cleaned = re.sub(r"\s*\(caused by .*\)$", "", str(exc)).strip()
    reason = cleaned or type(exc).__name__
    return (
        f"\n[ERROR] Authentication Error: {reason}\n"
        "  বাংলা অর্থ : একটি অপ্রত্যাশিত ত্রুটির কারণে লগইন বা OTP প্রক্রিয়া সম্পন্ন করা যায়নি।\n"
        "  করণীয়     : ইন্টারনেট সংযোগ, API ID / API Hash এবং ফোন নাম্বার যাচাই করে আবার চেষ্টা করুন।\n"
    )


def _describe_delivery(sent: object) -> str:
    sent_type = getattr(sent, "type", None)
    type_name = sent_type.__class__.__name__ if sent_type is not None else "Unknown"
    mapping = {
        "SentCodeTypeApp": "Telegram App (check your Telegram messages on another logged-in device)",
        "SentCodeTypeSms": "SMS (check your phone's text messages)",
        "SentCodeTypeFirebaseSms": "SMS (check your phone's text messages)",
        "SentCodeTypeFragmentSms": "Fragment SMS",
        "SentCodeTypeCall": "Phone Call",
        "SentCodeTypeFlashCall": "Flash Phone Call",
        "SentCodeTypeMissedCall": "Missed Phone Call",
        "SentCodeTypeEmailCode": "Email",
    }
    return mapping.get(type_name, f"Telegram ({type_name})")


def _prompt_api_credentials(env_vals: dict[str, str]) -> tuple[int, str]:
    default_id = env_vals.get("API_ID") or env_vals.get("TELEGRAM_API_ID") or ""
    default_hash = env_vals.get("API_HASH") or env_vals.get("TELEGRAM_API_HASH") or ""

    while True:
        if default_id:
            raw_id = input(f"Enter API ID [Enter to use .env value '{default_id}']: ").strip()
            if not raw_id:
                raw_id = default_id
        else:
            raw_id = input("Enter API ID (from https://my.telegram.org): ").strip()

        api_id = _validate_api_id(raw_id)
        if api_id is not None:
            break
        print("  [!] API ID must be a positive integer (e.g. 12345678). Try again.")

    while True:
        if default_hash:
            preview = f"{default_hash[:6]}...{default_hash[-4:]}" if len(default_hash) > 10 else "****"
            raw_hash = input(f"Enter API Hash [Enter to use .env value '{preview}']: ").strip()
            if not raw_hash:
                raw_hash = default_hash
        else:
            raw_hash = input("Enter API Hash (from https://my.telegram.org): ").strip()

        api_hash = _validate_api_hash(raw_hash)
        if api_hash is not None:
            break
        print("  [!] API Hash must be a non-empty string with no spaces. Try again.")

    return api_id, api_hash


def _prompt_phone() -> str:
    while True:
        raw = input("Enter Phone Number with country code (e.g. +8801712345678): ").strip()
        phone = _sanitize_phone(raw)
        if phone is not None:
            return phone
        print("  [!] Invalid phone number. Include '+' and country code (e.g. +8801712345678).")


def _prompt_2fa_password() -> str:
    while True:
        try:
            pwd = getpass.getpass("Enter 2FA Cloud Password (input hidden): ").strip()
        except Exception:
            pwd = input("Enter 2FA Cloud Password: ").strip()
        if pwd:
            return pwd
        print("  [!] Password cannot be empty. Try again.")


def _save_to_file(label: str, phone: str, api_id: int, session_str: str) -> Path:
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    entry = (
        f"============================================================\n"
        f"Timestamp : {timestamp}\n"
        f"Label     : {label}\n"
        f"Phone     : {phone}\n"
        f"API ID    : {api_id}\n"
        f"Session   :\n{session_str}\n"
        f"============================================================\n\n"
    )
    with _OUTPUT_FILE.open("a", encoding="utf-8") as fh:
        fh.write(entry)
    return _OUTPUT_FILE


async def _generate_session() -> int:
    print("============================================================")
    print("  Telethon StringSession Generator (Manual Session Paste)   ")
    print("============================================================\n")

    env_vals = _load_dotenv_values()
    label = input("Account Label / Name (optional, for your own reference): ").strip()
    api_id, api_hash = _prompt_api_credentials(env_vals)
    phone = _prompt_phone()
    if not label:
        label = phone

    profile = _get_client_profile(phone=phone, api_id=api_id)
    client = TelegramClient(
        StringSession(),
        api_id,
        api_hash,
        receive_updates=False,
        **profile,
    )

    try:
        try:
            print(
                f"\n[*] Connecting to Telegram as {profile['device_model']} "
                f"({profile['system_version']}, {profile['app_version']})..."
            )
            await asyncio.wait_for(client.connect(), timeout=_RPC_TIMEOUT)

            print(f"[*] Requesting OTP verification code for {phone}...")
            sent = await asyncio.wait_for(
                client.send_code_request(phone),
                timeout=_RPC_TIMEOUT,
            )
        except Exception as e:
            print(_format_auth_error(e))
            return 1

        phone_code_hash = sent.phone_code_hash
        last_otp_ts = time.monotonic()
        print(f"[OK] OTP sent via: {_describe_delivery(sent)}")
        print("     Tip: You can enter digits normally (12345) or with spaces/dashes (12-34-5).")
        print("     Type 'resend' to request a new code, or 'quit' to cancel.\n")

        # ── OTP Sign-in Loop ──
        while True:
            raw_input = input("Enter OTP code: ").strip()
            low = raw_input.lower()
            if low in ("q", "quit", "exit", "cancel"):
                print("\n[*] Cancelled by user.")
                return 0

            if low == "resend":
                elapsed = time.monotonic() - last_otp_ts
                if elapsed < _RESEND_COOLDOWN:
                    wait_left = int(_RESEND_COOLDOWN - elapsed) + 1
                    print(
                        f"  [!] Please wait {wait_left}s before resending OTP.\n"
                        f"      বাংলা অর্থ: বারবার resend করলে টেলিগ্রাম লিমিট দিতে পারে — {wait_left} সেকেন্ড অপেক্ষা করুন।\n"
                    )
                    continue
                print("[*] Requesting fresh OTP...")
                try:
                    if not client.is_connected():
                        await asyncio.wait_for(client.connect(), timeout=_RPC_TIMEOUT)
                    try:
                        sent = await asyncio.wait_for(
                            client.send_code_request(phone, force_sms=True),
                            timeout=_RPC_TIMEOUT,
                        )
                    except (
                        SendCodeUnavailableError,
                        PhoneCodeExpiredError,
                        FloodWaitError,
                        PhoneNumberInvalidError,
                        PhoneNumberBannedError,
                        ApiIdInvalidError,
                        ApiIdPublishedFloodError,
                        AuthRestartError,
                        asyncio.TimeoutError,
                        ConnectionError,
                        OSError,
                    ):
                        raise
                    except Exception as resend_err:
                        if _is_options_exhausted(resend_err):
                            raise
                        sent = await asyncio.wait_for(
                            client.send_code_request(phone),
                            timeout=_RPC_TIMEOUT,
                        )
                    phone_code_hash = sent.phone_code_hash
                    last_otp_ts = time.monotonic()
                    print(f"[OK] OTP resent via: {_describe_delivery(sent)}\n")
                except (
                    PhoneCodeExpiredError,
                    PhoneNumberInvalidError,
                    PhoneNumberBannedError,
                    ApiIdInvalidError,
                    ApiIdPublishedFloodError,
                    AuthRestartError,
                ) as e:
                    print(_format_auth_error(e, is_resend=True))
                    return 1
                except Exception as e:
                    print(_format_auth_error(e, is_resend=True))
                continue

            clean_code = re.sub(r"\D", "", raw_input)
            if not clean_code:
                print(
                    "  [!] Please enter numeric digits (e.g. 12345 or 12-34-5).\n"
                    "      বাংলা অর্থ: শুধু সংখ্যার OTP কোড দিন (যেমন: 12345 বা 12-34-5)।"
                )
                continue

            try:
                if not client.is_connected():
                    await asyncio.wait_for(client.connect(), timeout=_RPC_TIMEOUT)
                await asyncio.wait_for(
                    client.sign_in(
                        phone=phone,
                        code=clean_code,
                        phone_code_hash=phone_code_hash,
                    ),
                    timeout=_RPC_TIMEOUT,
                )
                break  # Authorized!
            except SessionPasswordNeededError:
                print("\n[*] Two-Step Verification (2FA) is enabled on this account.")
                while True:
                    password = _prompt_2fa_password()
                    try:
                        if not client.is_connected():
                            await asyncio.wait_for(client.connect(), timeout=_RPC_TIMEOUT)
                        await asyncio.wait_for(
                            client.sign_in(password=password),
                            timeout=_RPC_TIMEOUT,
                        )
                        break
                    except PasswordHashInvalidError as e:
                        print(_format_auth_error(e))
                    except (asyncio.TimeoutError, ConnectionError, OSError) as e:
                        print(_format_auth_error(e))
                    except Exception as e:
                        print(_format_auth_error(e))
                        return 1
                break  # Authorized with 2FA!
            except (PhoneCodeInvalidError, PhoneCodeExpiredError, asyncio.TimeoutError, ConnectionError, OSError) as e:
                print(_format_auth_error(e))
            except Exception as e:
                print(_format_auth_error(e))
                return 1

        # ── Extract StringSession ──
        session_str = (client.session.save() or "").strip()
        if not session_str:
            print("\n[ERROR] Login succeeded, but the generated StringSession was empty.")
            return 1

        me = None
        try:
            me = await asyncio.wait_for(client.get_me(), timeout=_RPC_TIMEOUT)
        except Exception:
            pass

    finally:
        try:
            await asyncio.wait_for(client.disconnect(), timeout=5.0)
        except Exception:
            pass

    display_user = ""
    if me is not None:
        first = getattr(me, "first_name", "") or ""
        last = getattr(me, "last_name", "") or ""
        uname = getattr(me, "username", None)
        full = f"{first} {last}".strip()
        display_user = f" ({full}" + (f" / @{uname}" if uname else "") + ")" if full else ""

    print("\n============================================================")
    print(f"  SUCCESS! Session generated for {phone}{display_user}")
    print("============================================================\n")
    print("Copy the StringSession below and paste it into the bot's")
    print("'Manual Session Paste' option:\n")
    print("-" * 60)
    print(session_str)
    print("-" * 60)
    print("\n[SECURITY] Never share this session string with anyone!\n")

    save_choice = input("Save this session to 'generated_sessions.txt'? [y/N]: ").strip().lower()
    if save_choice in ("y", "yes"):
        saved_path = _save_to_file(label, phone, api_id, session_str)
        print(f"[OK] Saved to: {saved_path}")
        print("     (Keep this file private — it is listed in .gitignore so it won't be committed.)")

    return 0


def main() -> None:
    _configure_console_encoding()
    try:
        exit_code = asyncio.run(_generate_session())
    except KeyboardInterrupt:
        print("\n\n[*] Cancelled by user (Ctrl+C).")
        exit_code = 130
    sys.exit(exit_code)


if __name__ == "__main__":
    main()

"""Auto-Reaction Engine (v8) – Guaranteed Multi-Account Delivery.

Only the **Master Account** monitors target channels (event listener +
fast 15-second fallback poll).  When a new post is detected the master
dispatches reactions across ALL connected accounts (master + workers).
Worker accounts stay idle until dispatched — no event handlers, no
catch_up — which minimises Telegram rate-limit exposure.

v8 changes
──────────
• **Guaranteed delivery**: ``_sweep_reactions`` now tracks per-account
  success/failure.  Failed accounts are retried with exponential
  backoff (5 → 10 → 20 → … capped at 60 s) until every active account
  has reacted, up to ``_MAX_SWEEP_RETRIES`` rounds (default 10).
  The task stays alive on the ``asyncio.Queue`` until 100 %% delivery
  or the retry limit is exhausted.
• Fatal errors (``AuthKeyUnregistered``, ``UserDeactivatedBan``) and
  permanent channel errors (``ChannelPrivate``, ``ChatWriteForbidden``,
  ``PeerIdInvalid``) are not retried — the account/channel is marked
  and skipped.
• Sweep summary log now includes per-account outcome.

v7 changes (preserved)
──────────────────────
• Master-Worker split, fallback poll loop, entity pre-caching,
  auto-join, reload_master, keepalive priority.

Preserved from v6
──────────────────
• Emoji fallback / multi-try (``_try_react_with_fallback``).
• Instant reaction for arbitrary post links.
• Entity resolution for channels / usernames / user IDs.
• Health-check loop with owner DM alerts.
• Peer caching, per-account flood cooldowns, FIFO dedup.
"""

from __future__ import annotations

import asyncio
import logging
import random
import re
import time
from collections import OrderedDict
from typing import TYPE_CHECKING, Any

from telethon import TelegramClient, events
from telethon.errors import (
    AuthKeyUnregisteredError,
    MsgIdInvalidError,
    ReactionInvalidError,
    ChannelPrivateError,
    ChatWriteForbiddenError,
    FloodWaitError,
    PeerIdInvalidError,
    UserDeactivatedBanError,
    UserNotParticipantError,
    UserAlreadyParticipantError,
    InviteHashExpiredError,
    InviteHashInvalidError,
    ChannelsTooMuchError,
    ChannelInvalidError,
)
from telethon.sessions import StringSession
from telethon.tl.functions.account import UpdateProfileRequest
from telethon.tl.functions.channels import (
    GetFullChannelRequest,
    GetParticipantRequest,
    JoinChannelRequest,
    LeaveChannelRequest,
)
from telethon.tl.functions.messages import (
    CheckChatInviteRequest,
    ExportChatInviteRequest,
    ImportChatInviteRequest,
    GetMessagesViewsRequest,
    SendReactionRequest,
)
from telethon.tl.types import (
    ChatInvite,
    ChatInviteAlready,
    ReactionEmoji,
)

from config import (
    ADAPTIVE_BACKOFF_MAX_MULT,
    ADAPTIVE_STRESS_HALFLIFE,
    BATCH_PAUSE_EVERY,
    BATCH_PAUSE_MAX,
    BATCH_PAUSE_MIN,
    NATURAL_PACING_ENABLED,
    REACT_DELAY_MAX,
    REACT_DELAY_MIN,
    READ_PAUSE_MAX,
    READ_PAUSE_MIN,
    VIEW_DELAY_MAX,
    VIEW_DELAY_MIN,
    get_client_profile,
)

if TYPE_CHECKING:
    from telegram import Bot
    from database import Database

log = logging.getLogger(__name__)

# Maximum processed-message keys kept in memory (FIFO eviction).
_MAX_PROCESSED = 10_000

# Upper bound on concurrent reaction-sweep tasks.
_MAX_CONCURRENT_SWEEPS = 5

# Maximum retry rounds per sweep before giving up.
_MAX_SWEEP_RETRIES = 10

# Maximum transient-failure attempts per account per post before the
# account is auto-deactivated (circuit breaker).
_MAX_ACCOUNT_ATTEMPTS = 3

# Initial backoff (seconds) between retry rounds; doubles each round,
# capped at _MAX_RETRY_BACKOFF.
_INITIAL_RETRY_BACKOFF = 5.0
_MAX_RETRY_BACKOFF = 60.0

# Timeout (seconds) for a single Telethon RPC call.
_RPC_TIMEOUT = 15.0

# How often (seconds) the keepalive loop checks client connectivity.
_KEEPALIVE_INTERVAL = 60

# How often (seconds) the master fallback poll checks for new posts.
_POLL_INTERVAL = 15

# Telethon errors that mean the session is dead / revoked.
_AUTH_FATAL_ERRORS = (AuthKeyUnregisteredError, UserDeactivatedBanError)

# Telethon errors that mean "this emoji is not valid for this channel
# or the message ID is wrong" — the next emoji should be tried.
_EMOJI_RETRY_ERRORS = (ReactionInvalidError, MsgIdInvalidError)

# Regex for parsing Telegram post links.
_POST_LINK_RE = re.compile(
    r"https?://t\.me/(?:c/(\d+)|([a-zA-Z0-9_]+))/(\d+)"
)

# Regex for parsing channel links / usernames during channel addition.
_CHANNEL_LINK_RE = re.compile(
    r"(?:https?://)?(?:www\.)?(?:t\.me/|telegram\.me/)(?:c/(\d+)|([a-zA-Z0-9_]{4,32}))(?:/\d+)?$",
    re.IGNORECASE,
)

# Regex for extracting invite hashes from private channel links.
_INVITE_HASH_RE = re.compile(
    r"(?:https?://)?(?:www\.)?(?:t\.me/(?:\+|joinchat/)|telegram\.me/(?:\+|joinchat/)|tg://join\?invite=)([a-zA-Z0-9_-]+)",
    re.IGNORECASE,
)

# Diverse, realistic first names pool
_FIRST_NAMES: tuple[str, ...] = (
    "Liam", "Noah", "Oliver", "James", "Elijah", "William", "Henry", "Lucas", "Benjamin", "Theodore",
    "Mateo", "Levi", "Sebastian", "Daniel", "Jack", "Alexander", "Owen", "Asher", "Samuel", "Ethan",
    "John", "David", "Joseph", "Matthew", "Luke", "Julian", "Leo", "Gabriel", "Isaac", "Anthony",
    "Dylan", "Thomas", "Charles", "Christopher", "Jaxon", "Maverick", "Josiah", "Isaiah", "Andrew", "Elias",
    "Joshua", "Nathan", "Caleb", "Ryan", "Adrian", "Miles", "Nolan", "Christian", "Aaron", "Cameron",
    "Ezekiel", "Colton", "Luca", "Landon", "Hunter", "Jonathan", "Santiago", "Axel", "Easton", "Cooper",
    "Jeremiah", "Angel", "Roman", "Connor", "Jameson", "Robert", "Greyson", "Jordan", "Ian", "Carson",
    "Jaxson", "Leonardo", "Nicholas", "Dominic", "Austin", "Everett", "Brooks", "Xavier", "Kai", "Jose",
    "Parker", "Adam", "Jace", "Wesley", "Kayden", "Silas", "Bennett", "Declan", "Waylon", "Weston",
    "Evan", "Emmett", "Micah", "Ryder", "Beau", "Damian", "Brayden", "Rowan", "Harrison", "Bryson",
    "Emma", "Olivia", "Ava", "Sophia", "Isabella", "Mia", "Charlotte", "Amelia", "Harper", "Evelyn",
    "Abigail", "Emily", "Ella", "Elizabeth", "Camila", "Luna", "Sofia", "Avery", "Mila", "Aria",
    "Scarlett", "Penelope", "Layla", "Chloe", "Victoria", "Madison", "Eleanor", "Grace", "Nora", "Riley",
    "Zoey", "Hannah", "Hazel", "Lily", "Ellie", "Violet", "Lillian", "Zoe", "Stella", "Aurora",
    "Natalie", "Emilia", "Everly", "Leah", "Aubrey", "Willow", "Addison", "Lucy", "Audrey", "Bella",
    "Claire", "Skylar", "Elliana", "Paisley", "Savannah", "Anna", "Delilah", "Serenity", "Caroline", "Kennedy",
)

# Diverse, realistic last names pool
_LAST_NAMES: tuple[str, ...] = (
    "Smith", "Johnson", "Williams", "Brown", "Jones", "Garcia", "Miller", "Davis", "Rodriguez", "Martinez",
    "Hernandez", "Lopez", "Gonzalez", "Wilson", "Anderson", "Thomas", "Taylor", "Moore", "Jackson", "Martin",
    "Lee", "Perez", "Thompson", "White", "Harris", "Sanchez", "Clark", "Ramirez", "Lewis", "Robinson",
    "Walker", "Young", "Allen", "King", "Wright", "Scott", "Torres", "Nguyen", "Hill", "Flores",
    "Green", "Adams", "Nelson", "Baker", "Hall", "Rivera", "Campbell", "Mitchell", "Carter", "Roberts",
    "Gomez", "Phillips", "Evans", "Turner", "Diaz", "Parker", "Cruz", "Edwards", "Collins", "Reyes",
    "Stewart", "Morris", "Morales", "Murphy", "Cook", "Rogers", "Gutierrez", "Ortiz", "Morgan", "Cooper",
    "Peterson", "Bailey", "Reed", "Kelly", "Howard", "Ramos", "Kim", "Cox", "Ward", "Richardson",
    "Watson", "Brooks", "Chavez", "Wood", "James", "Bennett", "Gray", "Mendoza", "Ruiz", "Hughes",
    "Price", "Alvarez", "Castillo", "Sanders", "Patel", "Myers", "Long", "Ross", "Foster", "Jimenez",
    "Powell", "Jenkins", "Perry", "Russell", "Sullivan", "Bell", "Coleman", "Butler", "Henderson", "Barnes",
)


def generate_unique_names(count: int) -> list[str]:
    """Generate `count` strictly unique, non-duplicate full names from the pool."""
    firsts = list(_FIRST_NAMES)
    lasts = list(_LAST_NAMES)
    random.shuffle(firsts)
    random.shuffle(lasts)

    generated: set[str] = set()
    result: list[str] = []

    for fn in firsts:
        for ln in lasts:
            full = f"{fn} {ln}"
            if full not in generated:
                generated.add(full)
                result.append(full)
                if len(result) >= max(count * 2, 100):
                    break
        if len(result) >= max(count * 2, 100):
            break

    random.shuffle(result)
    return result[:count]


class Reactor:
    """Manages Telethon user-clients with a Master-Worker architecture.

    The Master Account monitors target channels and dispatches reactions
    across all connected accounts (master + workers).
    """

    def __init__(self, db: Database, health_interval: int = 300) -> None:
        self.db = db

        # account_id → TelegramClient
        self.clients: dict[str, TelegramClient] = {}

        # Master account tracking.
        self.master_id: str | None = None

        # account_id → handler callback (only master gets one).
        self._handlers: dict[str, Any] = {}

        # Fast-path copies of DB state (refreshed via reload_*).
        self.target_channels: set[int] = set()
        self.allowed_emojis: list[str] = []

        # De-duplication of (chat_id, msg_id) across all listener clients.
        self._processed: OrderedDict[tuple[int, int], None] = OrderedDict()
        self._dedup_lock = asyncio.Lock()

        # Per-account reaction dedup: (acc_id, chat_id, msg_id) → None.
        # Bounded OrderedDict (FIFO eviction capped at _MAX_PROCESSED) so
        # long-running deployments never suffer unbounded memory growth.
        # Once an account has reacted to a post, it is never sent again
        # (prevents toggling / overwriting / removing reactions).
        self._reacted: OrderedDict[tuple[str, int, int], None] = OrderedDict()

        # Semaphore that caps concurrent sweep tasks.
        self._sweep_sem = asyncio.Semaphore(_MAX_CONCURRENT_SWEEPS)

        # Per-account flood cooldown: account_id → earliest-allowed monotonic ts.
        self._cooldowns: dict[str, float] = {}

        # Per-account adaptive stress tracker: account_id → (stress_score, last_ts).
        # Accounts that recently hit FloodWait or transient timeouts automatically
        # get a slower, safer delay multiplier on subsequent sweeps.
        self._account_stress: dict[str, tuple[float, float]] = {}

        # Peer cache: (account_id, chat_id) → resolved InputPeer.
        self._peer_cache: dict[tuple[str, int], object] = {}

        # Background tasks we need to cancel on stop().
        self._bg_tasks: set[asyncio.Task] = set()

        # Health monitor settings.
        self._health_interval = health_interval
        self._health_task: asyncio.Task | None = None

        # Keepalive loop task.
        self._keepalive_task: asyncio.Task | None = None

        # Master poll loop task.
        self._poll_task: asyncio.Task | None = None

        # Per-channel last-seen message ID for fast poll comparison.
        self._last_seen: dict[int, int] = {}

        # Telegram Bot reference – set via set_bot(), used to send alerts.
        self._bot: Bot | None = None

        # Concurrency safety flags for account renaming:
        self.is_renaming_all: bool = False
        self.pending_posts_queue: list[tuple[int, int]] = []
        self.excluded_account_ids: set[str] = set()

    # ================================================================ #
    #  Master client property                                          #
    # ================================================================ #

    @property
    def master_client(self) -> TelegramClient | None:
        """Return the master TelegramClient, or None."""
        if self.master_id is None:
            return None
        return self.clients.get(self.master_id)

    # ================================================================ #
    #  Bot reference (for sending owner alerts)                        #
    # ================================================================ #

    def set_bot(self, bot: Bot) -> None:
        """Store the python-telegram-bot ``Bot`` instance so the health
        monitor can send DM alerts to the owner."""
        self._bot = bot

    # ================================================================ #
    #  Lifecycle                                                       #
    # ================================================================ #

    async def start(self) -> None:
        """Load state from the DB, connect active accounts, and start
        the health-monitor loop."""
        await self.reload_channels()
        await self.reload_emojis()

        # Identify the master account from DB.
        master_row = self.db.get_master_account()
        if master_row:
            self.master_id = master_row["id"]
            log.info("Master account identified: %s (%s)", master_row["name"], self.master_id)
        else:
            self.master_id = None
            log.warning(
                "No master account configured. Background monitoring "
                "will not work until a master is set."
            )

        accounts = self.db.get_active_accounts()

        if not accounts:
            log.warning(
                "No active accounts found in the database. "
                "The reactor will idle until accounts are added via the bot UI."
            )
        else:
            results = await asyncio.gather(
                *(self._safe_add_client(acc) for acc in accounts),
                return_exceptions=True,
            )
            for acc, res in zip(accounts, results):
                if isinstance(res, Exception):
                    log.error("Startup connect failed for %s: %s", acc["name"], res)

        # Prime the master's entity cache so Telethon subscribes to
        # channel updates and the poll loop can resolve entities.
        await self._prime_master_channels()

        # Launch the master fallback poll loop.
        self._start_poll_loop()

        # Launch the periodic health-check loop.
        self._health_task = asyncio.create_task(self._health_check_loop())
        # Launch the keepalive loop.
        self._keepalive_task = asyncio.create_task(self._client_keepalive_loop())

        log.info(
            "Reactor started – %d clients, master=%s, %d channels, "
            "%d emojis, health interval %ds",
            len(self.clients),
            self.master_id[:8] if self.master_id else "NONE",
            len(self.target_channels),
            len(self.allowed_emojis),
            self._health_interval,
        )

    async def stop(self) -> None:
        """Cancel the health monitor, keepalive, poll loop, background
        sweeps, and disconnect every Telethon client."""
        # Cancel poll task.
        if self._poll_task is not None:
            self._poll_task.cancel()
            try:
                await self._poll_task
            except (asyncio.CancelledError, Exception):
                pass
            self._poll_task = None

        # Cancel health task.
        if self._health_task is not None:
            self._health_task.cancel()
            try:
                await self._health_task
            except (asyncio.CancelledError, Exception):
                pass
            self._health_task = None

        # Cancel keepalive task.
        if self._keepalive_task is not None:
            self._keepalive_task.cancel()
            try:
                await self._keepalive_task
            except (asyncio.CancelledError, Exception):
                pass
            self._keepalive_task = None

        # Cancel sweep tasks.
        for task in self._bg_tasks:
            task.cancel()
        if self._bg_tasks:
            await asyncio.gather(*self._bg_tasks, return_exceptions=True)
        self._bg_tasks.clear()

        for acc_id in list(self.clients):
            await self.remove_client(acc_id)

        self._peer_cache.clear()
        self._account_stress.clear()
        log.info("Reactor stopped.")

    # ================================================================ #
    #  Client management                                               #
    # ================================================================ #

    async def _safe_add_client(self, account: dict) -> None:
        """Wrapper that marks the account *failed* on any exception."""
        try:
            await self.add_client(account)
        except Exception:
            log.exception(
                "Failed to connect account %s (%s)", account["name"], account["id"]
            )
            self.db.update_account_status(account["id"], "failed")

    def _mark_reacted(self, key: tuple[str, int, int]) -> None:
        """Record a per-account reaction key with bounded FIFO eviction."""
        self._reacted[key] = None
        while len(self._reacted) > _MAX_PROCESSED:
            self._reacted.popitem(last=False)

    # ── Adaptive flood/transient stress & natural pacing helpers ───── #

    def _decayed_stress(self, acc_id: str, now: float | None = None) -> float:
        entry = self._account_stress.get(acc_id)
        if entry is None:
            return 0.0
        score, last_ts = entry
        if score <= 0.0:
            return 0.0
        cur = time.monotonic() if now is None else now
        elapsed = max(0.0, cur - last_ts)
        if elapsed <= 0.0:
            return score
        decayed = score * (0.5 ** (elapsed / ADAPTIVE_STRESS_HALFLIFE))
        return 0.0 if decayed < 0.02 else decayed

    def _record_account_stress(self, acc_id: str, delta: float) -> None:
        """Increase adaptive stress for *acc_id* after FloodWait or transient errors."""
        now = time.monotonic()
        current = self._decayed_stress(acc_id, now=now)
        updated = min(4.0, current + max(0.0, delta))
        self._account_stress[acc_id] = (updated, now)
        log.debug(
            "Adaptive pacing: stress for %s updated %.2f -> %.2f (mult=%.2fx)",
            acc_id[:8],
            current,
            updated,
            self._get_pacing_multiplier(acc_id),
        )

    def _record_account_success(self, acc_id: str) -> None:
        """Gently relax adaptive stress after a clean reaction."""
        if acc_id not in self._account_stress:
            return
        now = time.monotonic()
        current = self._decayed_stress(acc_id, now=now)
        updated = max(0.0, current * 0.75 - 0.15)
        if updated < 0.02:
            self._account_stress.pop(acc_id, None)
        else:
            self._account_stress[acc_id] = (updated, now)

    def _get_pacing_multiplier(self, acc_id: str | None) -> float:
        """Return the adaptive delay multiplier (>= 1.0) for *acc_id*."""
        if not acc_id or not NATURAL_PACING_ENABLED:
            return 1.0
        stress = self._decayed_stress(acc_id)
        if stress <= 0.0:
            return 1.0
        return min(ADAPTIVE_BACKOFF_MAX_MULT, 1.0 + 0.35 * stress)

    async def _natural_sleep(
        self, low: float, high: float, acc_id: str | None = None
    ) -> None:
        """Sleep for a jittered human-like duration scaled by per-account stress."""
        base = random.uniform(low, max(low, high))
        delay = base * self._get_pacing_multiplier(acc_id)
        if delay > 0:
            await asyncio.sleep(delay)

    async def _maybe_batch_pause(
        self, processed_idx: int, total_items: int, batch_every: int
    ) -> None:
        """Insert an occasional longer natural pause every few accounts in larger sweeps."""
        if (
            not NATURAL_PACING_ENABLED
            or batch_every <= 0
            or processed_idx <= 0
            or processed_idx >= total_items
            or processed_idx % batch_every != 0
        ):
            return
        if BATCH_PAUSE_MAX <= 0:
            return
        pause = random.uniform(BATCH_PAUSE_MIN, BATCH_PAUSE_MAX)
        log.debug(
            "Natural pacing: batch breather %.2fs after %d/%d accounts",
            pause,
            processed_idx,
            total_items,
        )
        await asyncio.sleep(pause)

    @staticmethod
    def _pick_batch_interval() -> int:
        """Pick a slightly varied batch breather cadence per sweep."""
        if not NATURAL_PACING_ENABLED or BATCH_PAUSE_EVERY <= 0:
            return 0
        low = max(2, BATCH_PAUSE_EVERY - 1)
        high = BATCH_PAUSE_EVERY + 1
        return random.randint(low, high)

    async def add_client(self, account: dict) -> None:
        """Create a Telethon client, connect it.

        If the account is the master, register the new-message handler
        and call catch_up().  Workers only connect — no handler, no
        catch_up — they react only when dispatched by the master.
        """
        acc_id = account["id"]
        is_master = account.get("is_master", False)

        session_str = (account.get("session_str") or "").strip()
        api_hash = (account.get("api_hash") or "").strip()
        try:
            api_id = int(str(account.get("api_id", "")).strip())
        except (TypeError, ValueError) as exc:
            raise ValueError(f"Invalid api_id for account {acc_id}") from exc
        if api_id <= 0 or not api_hash or not session_str:
            raise ValueError(f"Missing/invalid credentials or session_str for account {acc_id}")

        # Clean up any previously registered client for the same account ID.
        if acc_id in self.clients:
            await self.remove_client(acc_id)

        profile = get_client_profile(
            phone=account.get("phone"),
            api_id=api_id,
            account_id=acc_id,
        )
        session = StringSession(session_str)
        client = TelegramClient(
            session,
            api_id,
            api_hash,
            receive_updates=is_master,  # only master needs updates
            **profile,
        )
        log.debug(
            "Client profile for %s (%s): %s / %s / %s (%s)",
            account["name"],
            acc_id[:8],
            profile["device_model"],
            profile["system_version"],
            profile["app_version"],
            profile["system_lang_code"],
        )

        try:
            await asyncio.wait_for(client.connect(), timeout=_RPC_TIMEOUT)

            if not await asyncio.wait_for(
                client.is_user_authorized(), timeout=_RPC_TIMEOUT
            ):
                log.warning("Account %s (%s) is not authorised.", account["name"], acc_id)
                self.db.update_account_status(acc_id, "failed")
                try:
                    await asyncio.wait_for(client.disconnect(), timeout=5.0)
                except Exception:
                    pass
                return
        except Exception:
            try:
                await asyncio.wait_for(client.disconnect(), timeout=5.0)
            except Exception:
                pass
            raise

        # Master-specific setup.
        if is_master:
            self.master_id = acc_id
            self._register_event_handler(acc_id, client)

            try:
                await asyncio.wait_for(client.catch_up(), timeout=_RPC_TIMEOUT)
                log.info(
                    "Master %s (%s): catch_up complete – update receiver active.",
                    account["name"],
                    acc_id,
                )
            except Exception as e:
                log.warning(
                    "Master %s (%s): catch_up raised %s – continuing anyway.",
                    account["name"],
                    acc_id,
                    e,
                )
        else:
            log.debug(
                "Worker %s (%s): connected (no event handler).",
                account["name"],
                acc_id,
            )

        self.clients[acc_id] = client
        self.db.update_account_status(acc_id, "active")
        role_label = "MASTER" if is_master else "worker"
        log.info("Connected account %s (%s) as %s.", account["name"], acc_id, role_label)

    def _register_event_handler(self, acc_id: str, client: TelegramClient) -> None:
        """Register (or re-register) the NewMessage handler on *client*.

        Only the master account should have this handler.  The handler
        is a catch-all — channel filtering happens at runtime inside
        ``_maybe_dispatch_sweep``.
        """
        old = self._handlers.pop(acc_id, None)
        if old is not None:
            try:
                client.remove_event_handler(old, events.NewMessage)
            except Exception:
                pass

        async def _handler(event: events.NewMessage.Event) -> None:
            try:
                await self._maybe_dispatch_sweep(event)
            except Exception:
                log.exception(
                    "Unhandled error in NewMessage handler (master %s)",
                    acc_id[:8],
                )

        client.add_event_handler(_handler, events.NewMessage())
        self._handlers[acc_id] = _handler
        log.debug("Event handler registered for master %s", acc_id[:8])

    async def remove_client(self, account_id: str) -> None:
        """Disconnect and forget a client."""
        # If removing the master, clear the reference.
        if account_id == self.master_id:
            self.master_id = None
            log.warning("Master account %s removed — no master active.", account_id[:8])

        client = self.clients.pop(account_id, None)
        # Remove handler reference.
        self._handlers.pop(account_id, None)
        if client is not None:
            try:
                await asyncio.wait_for(client.disconnect(), timeout=5.0)
            except Exception:
                pass
        stale = [k for k in self._peer_cache if k[0] == account_id]
        for k in stale:
            del self._peer_cache[k]
        self._account_stress.pop(account_id, None)

    # ================================================================ #
    #  Entity pre-caching — force Telethon to subscribe to channels   #
    # ================================================================ #

    async def _prime_master_channels(self) -> None:
        """Ensure the master client has fully resolved and cached every
        target channel entity.

        Telethon only delivers ``events.NewMessage`` for chats whose
        entities it has seen.  Calling ``get_dialogs()`` populates the
        internal entity cache, and per-channel ``get_entity()`` calls
        ensure each target is individually resolved.  Finally, a quick
        ``get_messages(limit=1)`` seeds ``_last_seen`` so the poll loop
        knows the current high-water mark and won't false-fire on old
        posts.
        """
        mc = self.master_client
        if mc is None or not mc.is_connected():
            log.debug("_prime_master_channels: master not available, skipping.")
            return

        if not self.target_channels:
            log.debug("_prime_master_channels: no target channels, skipping.")
            return

        # Step 1: fetch full dialog list so Telethon populates its
        # internal entity cache and subscribes to update channels.
        try:
            await asyncio.wait_for(mc.get_dialogs(), timeout=30.0)
            log.info(
                "Master dialogs fetched – Telethon entity cache populated."
            )
        except Exception as e:
            log.warning("_prime_master_channels: get_dialogs failed: %s", e)

        # Step 2: explicitly resolve each target channel entity and
        # seed the _last_seen high-water mark.
        for ch_id in list(self.target_channels):
            try:
                entity = await asyncio.wait_for(
                    mc.get_entity(ch_id), timeout=_RPC_TIMEOUT
                )
                title = getattr(entity, "title", None) or str(ch_id)
                log.info(
                    "Primed channel entity: %s (%s)", title, ch_id
                )
            except Exception as e:
                log.warning(
                    "_prime_master_channels: get_entity failed for %s: %s",
                    ch_id, e,
                )

            # Seed _last_seen so the poll loop doesn't react to
            # already-existing messages on first cycle.
            try:
                msgs = await asyncio.wait_for(
                    mc.get_messages(ch_id, limit=1), timeout=_RPC_TIMEOUT
                )
                if msgs and msgs[0] is not None:
                    self._last_seen[ch_id] = msgs[0].id
                    log.debug(
                        "Seeded _last_seen[%s] = %d", ch_id, msgs[0].id
                    )
            except Exception as e:
                log.debug(
                    "_prime_master_channels: seed get_messages failed for %s: %s",
                    ch_id, e,
                )

    # ================================================================ #
    #  Master poll loop — fallback that catches missed events          #
    # ================================================================ #

    def _start_poll_loop(self) -> None:
        """(Re)start the master fallback poll task."""
        if self._poll_task is not None:
            self._poll_task.cancel()
        self._poll_task = asyncio.create_task(self._master_poll_loop())

    async def _master_poll_loop(self) -> None:
        """Every ``_POLL_INTERVAL`` seconds, use the master client to
        fetch the latest messages from each target channel and dispatch
        sweeps for any that are newer than ``_last_seen[channel]``.

        Uses a per-channel high-water mark (``_last_seen``) for fast
        comparison instead of the global ``_processed`` dedup set, so
        even if the event handler already processed a message the poll
        loop won't re-fire.  New detections are also recorded in
        ``_processed`` to prevent the event handler from double-firing.
        """
        try:
            while True:
                await asyncio.sleep(_POLL_INTERVAL)

                mc = self.master_client
                if mc is None or not mc.is_connected():
                    log.debug("Poll loop: master not available, skipping cycle.")
                    continue

                if not self.target_channels:
                    continue

                for chat_id in list(self.target_channels):
                    try:
                        messages = await asyncio.wait_for(
                            mc.get_messages(chat_id, limit=3),
                            timeout=_RPC_TIMEOUT,
                        )
                        if not messages:
                            continue

                        prev_last = self._last_seen.get(chat_id, 0)
                        new_last = prev_last

                        for m in messages:
                            if m is None:
                                continue
                            # Track the highest ID we've seen.
                            if m.id > new_last:
                                new_last = m.id

                            # Skip messages we already know about.
                            if m.id <= prev_last:
                                continue

                            key = (chat_id, m.id)
                            async with self._dedup_lock:
                                if key in self._processed:
                                    continue
                                self._processed[key] = None
                                while len(self._processed) > _MAX_PROCESSED:
                                    self._processed.popitem(last=False)

                            if not self.allowed_emojis:
                                continue

                            if self.is_renaming_all:
                                log.info(
                                    "Poll: Bulk rename in progress – queuing post %s/%s",
                                    chat_id,
                                    m.id,
                                )
                                self.pending_posts_queue.append((chat_id, m.id))
                                continue

                            log.info(
                                "Poll: new post detected %s/%s – dispatching sweep",
                                chat_id,
                                m.id,
                            )
                            task = asyncio.create_task(
                                self._sweep_reactions(chat_id, m.id)
                            )
                            self._bg_tasks.add(task)
                            task.add_done_callback(self._bg_tasks.discard)

                        # Update the high-water mark.
                        if new_last > prev_last:
                            self._last_seen[chat_id] = new_last

                    except asyncio.CancelledError:
                        raise
                    except _AUTH_FATAL_ERRORS as e:
                        log.warning(
                            "Poll: master session dead: %s", e
                        )
                        break
                    except Exception:
                        log.debug(
                            "Poll: error fetching messages for %s",
                            chat_id,
                            exc_info=True,
                        )

        except asyncio.CancelledError:
            log.debug("Master poll loop cancelled.")
            raise

    # ================================================================ #
    #  Smart Membership Check                                          #
    # ================================================================ #

    async def _is_member(
        self, client: TelegramClient, entity: object, acc_label: str = "",
    ) -> bool:
        """Return ``True`` if *client* is already a participant of *entity*.

        Uses ``GetParticipantRequest`` with the client's own user as the
        participant.  Returns ``False`` on ``UserNotParticipantError`` or
        any other unexpected failure (best-effort).
        """
        try:
            me = await asyncio.wait_for(client.get_me(), timeout=_RPC_TIMEOUT)
            await asyncio.wait_for(
                client(GetParticipantRequest(channel=entity, participant=me)),
                timeout=_RPC_TIMEOUT,
            )
            return True
        except UserNotParticipantError:
            return False
        except Exception as e:
            # Fail-open: if we can't determine membership, assume NOT
            # a member so the caller proceeds with join/leave safely.
            log.debug(
                "Membership check failed for %s: %s – assuming not a member",
                acc_label or "?",
                e,
            )
            return False

    # ================================================================ #
    #  Metadata Backfill & Channel Routing                             #
    # ================================================================ #

    async def _backfill_channel_metadata(self, channel_id: int) -> dict[str, str] | None:
        """Fallback for channels that only have a raw numeric ID.

        Uses the master account (which has access_hash cached) to inspect
        the channel entity, extract its public @username or export its
        private invite link, and update the database so worker accounts
        can join without hitting PeerChannel / ChannelInvalidError.
        """
        client = self.master_client or self._get_any_client()
        if client is None or not client.is_connected():
            log.warning("Cannot backfill channel %d: no connected client available", channel_id)
            return None

        username: str | None = None
        invite_link: str | None = None

        try:
            entity = await asyncio.wait_for(client.get_entity(channel_id), timeout=_RPC_TIMEOUT)

            # 1. Check for public username
            uname = getattr(entity, "username", None)
            if uname:
                username = uname.lstrip("@").strip()
                log.info("Discovered public username '@%s' for channel %d", username, channel_id)

            # 2. Check or export invite link for private channel
            if not username:
                try:
                    full = await asyncio.wait_for(
                        client(GetFullChannelRequest(channel=entity)),
                        timeout=_RPC_TIMEOUT,
                    )
                    exported = getattr(full.full_chat, "exported_invite", None)
                    if exported and hasattr(exported, "link"):
                        invite_link = exported.link
                        log.info("Discovered existing invite link for channel %d: %s", channel_id, invite_link)
                except Exception as e:
                    log.debug("GetFullChannelRequest check failed for %d: %s", channel_id, e)

                if not invite_link:
                    try:
                        res = await asyncio.wait_for(
                            client(ExportChatInviteRequest(peer=entity)),
                            timeout=_RPC_TIMEOUT,
                        )
                        if hasattr(res, "link"):
                            invite_link = res.link
                            log.info("Exported fresh invite link for channel %d: %s", channel_id, invite_link)
                    except Exception as e:
                        log.debug("ExportChatInviteRequest failed for %d: %s", channel_id, e)

            if username or invite_link:
                self.db.update_channel_metadata(channel_id, username=username, invite_link=invite_link)
                await self.reload_channels()
                return {"username": username, "invite_link": invite_link}

        except Exception as e:
            log.warning("Failed to resolve channel entity %d for metadata backfill: %s", channel_id, e)

        return None

    async def ensure_channel_metadata(self, channel_id: int) -> dict[str, str] | None:
        """Ensure a channel has its username or invite_link populated in the DB."""
        ch = next((c for c in self.db.get_channels() if int(c["channel_id"]) == channel_id), None)
        if ch and (ch.get("username") or ch.get("invite_link")):
            return {"username": ch.get("username"), "invite_link": ch.get("invite_link")}
        return await self._backfill_channel_metadata(channel_id)

    def _ensure_channel_dict(self, channel_entity: int | str | dict) -> dict[str, Any]:
        """Convert a channel_id, username, or raw entity into a channel dict with metadata."""
        if isinstance(channel_entity, dict):
            return channel_entity
        try:
            cid_str = str(channel_entity).replace("-100", "")
            for c in self.db.get_channels():
                if str(c["channel_id"]).replace("-100", "") == cid_str:
                    return c
        except Exception:
            pass
        return {"channel_id": channel_entity, "channel_name": str(channel_entity)}

    # ================================================================ #
    #  Protocol-Routed Channel Joining Logic                           #
    # ================================================================ #

    async def _join_single_account(
        self,
        acc_id: str,
        client: TelegramClient,
        ch: dict[str, Any],
        max_retries: int = 3,
    ) -> tuple[str, str]:
        """Join a single client account to a target channel using MTProto protocol routing.

        Solves the access_hash / PeerChannel isolation issue:
        • Public channels route via @username (resolvable globally without cached hash).
        • Private channels route via ImportChatInviteRequest using extracted invite hash.
        • Channels with only a numeric ID trigger master account backfill.
        • Catches UserAlreadyParticipantError and categorizes as 'already' (success).
        • Handles FloodWaitError with automatic backoff up to max_retries attempts.

        Returns:
            (status, reason) where status is 'already', 'joined', or 'failed'.
        """
        acc_label = acc_id[:8]
        try:
            ch_id = int(ch["channel_id"])
        except (ValueError, TypeError):
            ch_id = 0
        ch_name = ch.get("channel_name") or str(ch.get("channel_id", ""))
        username = ch.get("username")
        invite_link = ch.get("invite_link")

        # Fallback: if both username and invite link are absent, trigger master backfill
        if not username and not invite_link and ch_id != 0:
            metadata = await self._backfill_channel_metadata(ch_id)
            if metadata:
                username = metadata.get("username")
                invite_link = metadata.get("invite_link")
                if username:
                    ch["username"] = username
                if invite_link:
                    ch["invite_link"] = invite_link

        # Check membership if client already has this entity in its local session cache
        if ch_id != 0:
            try:
                cached_entity = await client.get_input_entity(ch_id)
                if await self._is_member(client, cached_entity, acc_label=acc_label):
                    log.debug("ℹ️ Account %s already a member of %s. Skipping join.", acc_label, ch_name)
                    return ("already", "Already Member")
            except Exception:
                # Expected cache miss for isolated worker sessions
                pass

        # Begin 3-attempt retry loop
        for attempt in range(1, max_retries + 1):
            try:
                # ── ROUTE 1: Private Channel Invite Link ──
                if invite_link:
                    m = _INVITE_HASH_RE.search(invite_link)
                    invite_hash = m.group(1) if m else invite_link.strip()
                    try:
                        await asyncio.wait_for(
                            client(ImportChatInviteRequest(hash=invite_hash)),
                            timeout=_RPC_TIMEOUT,
                        )
                        log.info("✅ Account %s joined private channel %s via invite hash", acc_label, ch_name)
                        return ("joined", "Joined via invite link")
                    except UserAlreadyParticipantError:
                        log.info("ℹ️ Account %s already participant of %s (private invite)", acc_label, ch_name)
                        return ("already", "Already Member")
                    except InviteHashExpiredError:
                        log.error("❌ Invite hash for %s has expired.", ch_name)
                        return ("failed", "Invite link expired")
                    except InviteHashInvalidError:
                        log.error("❌ Invite hash for %s is invalid.", ch_name)
                        return ("failed", "Invalid invite link")

                # ── ROUTE 2: Public Channel (@username) ──
                elif username:
                    uname = username.lstrip("@").strip()
                    entity = await asyncio.wait_for(
                        client.get_entity(uname),
                        timeout=_RPC_TIMEOUT,
                    )
                    if await self._is_member(client, entity, acc_label=acc_label):
                        log.info("ℹ️ Account %s already a member of %s. Skipping join.", acc_label, ch_name)
                        return ("already", "Already Member")

                    await asyncio.wait_for(
                        client(JoinChannelRequest(channel=entity)),
                        timeout=_RPC_TIMEOUT,
                    )
                    log.info("✅ Account %s joined public channel %s (@%s)", acc_label, ch_name, uname)
                    return ("joined", "Joined public channel")

                # ── ROUTE 3: Fallback via Raw Numeric ID ──
                else:
                    entity = await asyncio.wait_for(
                        client.get_entity(ch_id),
                        timeout=_RPC_TIMEOUT,
                    )
                    if await self._is_member(client, entity, acc_label=acc_label):
                        return ("already", "Already Member")

                    await asyncio.wait_for(
                        client(JoinChannelRequest(channel=entity)),
                        timeout=_RPC_TIMEOUT,
                    )
                    log.info("✅ Account %s joined channel %s via numeric ID", acc_label, ch_name)
                    return ("joined", "Joined via numeric ID")

            except UserAlreadyParticipantError:
                log.info("ℹ️ Account %s already a member of %s", acc_label, ch_name)
                return ("already", "Already Member")
            except ChannelsTooMuchError:
                log.error("❌ Account %s reached 500-channel limit (ChannelsTooMuchError).", acc_label)
                return ("failed", "Channel limit reached (500 max)")
            except (ChannelPrivateError, ChatWriteForbiddenError) as e:
                log.error("❌ Account %s cannot join %s: %s", acc_label, ch_name, e)
                return ("failed", "Channel private/forbidden")
            except (ValueError, KeyError, ChannelInvalidError, PeerIdInvalidError) as e:
                log.error(
                    "❌ Account %s cannot resolve %s (%d): missing access_hash in isolated session. "
                    "Need @username or invite link: %s",
                    acc_label, ch_name, ch_id, e,
                )
                return ("failed", "access_hash missing for raw numeric ID")
            except FloodWaitError as e:
                self._record_account_stress(acc_id, 1.5 if e.seconds >= 30 else 1.0)
                wait_time = min(e.seconds, 30)
                log.warning(
                    "Join FloodWait: %s must wait %ds on %s (attempt %d/%d)",
                    acc_label, e.seconds, ch_name, attempt, max_retries,
                )
                if attempt < max_retries:
                    await asyncio.sleep(wait_time)
                    continue
                return ("failed", f"FloodWait ({e.seconds}s)")
            except Exception as e:
                log.warning(
                    "Join attempt %d/%d failed for %s on %s: %s",
                    attempt, max_retries, acc_label, ch_name, e,
                )
                if attempt < max_retries:
                    await asyncio.sleep(2 * attempt)
                    continue
                return ("failed", str(e))

        return ("failed", "Max retries exceeded")

    # ================================================================ #
    #  Auto-join & All-account join                                    #
    # ================================================================ #

    async def auto_join_channel(self, channel_entity: int | str | dict) -> None:
        """Make the master account (or any available client) join a channel."""
        client = self.master_client
        if client is None or not client.is_connected():
            client = self._get_any_client()
        if client is None:
            log.warning("auto_join_channel: no client available to join %s", channel_entity)
            return

        ch = self._ensure_channel_dict(channel_entity)
        await self._join_single_account(self.master_id or "master", client, ch)

    async def _join_client_to_channel(
        self, acc_id: str, client: TelegramClient, channel_entity: int | str | dict
    ) -> None:
        """Make a single client join a channel. Best-effort, non-fatal."""
        ch = self._ensure_channel_dict(channel_entity)
        await self._join_single_account(acc_id, client, ch)

    async def auto_join_all_accounts(self, channel_entity: int | str | dict) -> None:
        """Make ALL connected accounts (master + workers) join a channel using proper routing."""
        ch = self._ensure_channel_dict(channel_entity)
        for acc_id, client in list(self.clients.items()):
            if not client.is_connected():
                continue
            await self._join_single_account(acc_id, client, ch)
            await asyncio.sleep(0.5)  # light stagger to avoid flood

    async def join_all_accounts_all_channels(
        self,
        progress_callback: Any = None,
    ) -> dict[str, Any]:
        """Join every connected account to every saved channel using proper protocol routing.

        Each account × channel pair is attempted up to 3 times with exponential backoff.
        Accounts already in the channel are counted as ``already`` (success).

        Returns::

            {
                "total": int,
                "joined": int,
                "already": int,
                "failed_count": int,
                "failed_details": [{"account": str, "channel": str, "reason": str}, ...],
            }
        """
        channels = self.db.get_channels()
        accounts = [(aid, c) for aid, c in self.clients.items() if c.is_connected()]

        total = len(accounts) * len(channels)
        joined = 0
        already = 0
        failed_details: list[dict[str, str]] = []
        done = 0

        for ch in channels:
            ch_name = ch.get("channel_name") or str(ch["channel_id"])

            for acc_id, client in accounts:
                acc_label = acc_id[:8]
                status, msg = await self._join_single_account(
                    acc_id=acc_id,
                    client=client,
                    ch=ch,
                    max_retries=3,
                )

                if status == "already":
                    already += 1
                elif status == "joined":
                    joined += 1
                else:
                    acc = self.db.get_account(acc_id)
                    failed_details.append({
                        "account": acc["name"] if acc else acc_label,
                        "channel": ch_name,
                        "reason": msg,
                    })

                done += 1
                if progress_callback is not None:
                    info_icon = "ℹ️" if status == "already" else ("✅" if status == "joined" else "❌")
                    await progress_callback(
                        done, total,
                        f"{info_icon} `{acc_label}` → `{ch_name}` ({msg})",
                    )

                await asyncio.sleep(0.5)  # stagger between accounts

        return {
            "total": total,
            "joined": joined,
            "already": already,
            "failed_count": len(failed_details),
            "failed_details": failed_details,
        }

    async def auto_leave_channel(self, channel_entity: int | str) -> None:
        """Make ALL connected accounts leave a channel.

        Uses a smart membership check — if the account is already NOT
        a member, the leave request is skipped entirely.
        """
        for acc_id, client in list(self.clients.items()):
            if not client.is_connected():
                continue
            try:
                entity = await asyncio.wait_for(
                    client.get_entity(channel_entity), timeout=_RPC_TIMEOUT
                )
                # Smart membership check — skip if already left.
                if not await self._is_member(client, entity, acc_label=acc_id[:8]):
                    log.debug(
                        "ℹ️ Account %s is already not in %s. Skipping leave.",
                        acc_id[:8],
                        channel_entity,
                    )
                    continue
                await asyncio.wait_for(
                    client(LeaveChannelRequest(channel=entity)),
                    timeout=_RPC_TIMEOUT,
                )
                log.debug("Account %s left channel %s", acc_id[:8], channel_entity)
            except Exception as e:
                log.debug(
                    "Account %s failed to leave %s: %s",
                    acc_id[:8], channel_entity, e,
                )
            await asyncio.sleep(0.5)

    async def _leave_workers_from_channel(self, channel_entity: int | str) -> None:
        """Make only WORKER accounts leave a channel (master stays).

        Uses a smart membership check — if the worker is already NOT
        a member, the leave request is skipped entirely.
        """
        for acc_id, client in list(self.clients.items()):
            if acc_id == self.master_id:
                continue  # master stays for monitoring
            if not client.is_connected():
                continue
            try:
                entity = await asyncio.wait_for(
                    client.get_entity(channel_entity), timeout=_RPC_TIMEOUT
                )
                # Smart membership check — skip if already left.
                if not await self._is_member(client, entity, acc_label=acc_id[:8]):
                    log.debug(
                        "ℹ️ Worker %s is already not in %s. Skipping leave.",
                        acc_id[:8],
                        channel_entity,
                    )
                    continue
                await asyncio.wait_for(
                    client(LeaveChannelRequest(channel=entity)),
                    timeout=_RPC_TIMEOUT,
                )
                log.debug("Worker %s left channel %s post-reaction", acc_id[:8], channel_entity)
            except Exception as e:
                log.debug(
                    "Worker %s failed to leave %s: %s",
                    acc_id[:8], channel_entity, e,
                )
            await asyncio.sleep(0.5)

    # ================================================================ #
    #  Auto-rebind (background session recovery)                        #
    # ================================================================ #

    async def _try_auto_rebind(self, acc_id: str) -> bool:
        """Attempt to reconnect a failed account using its stored session.

        Returns ``True`` if the session is still valid and the client
        was reconnected successfully.  Returns ``False`` if the session
        is dead (requires manual OTP/2FA re-authentication).

        This does NOT do OTP/2FA — it only tests if the existing
        ``session_str`` still works and reconnects if so.
        """
        acc = self.db.get_account(acc_id)
        if acc is None:
            log.debug("auto_rebind: account %s not found in DB", acc_id[:8])
            return False

        session_str = (acc.get("session_str") or "").strip()
        api_hash = (acc.get("api_hash") or "").strip()
        try:
            api_id = int(str(acc.get("api_id", "")).strip())
        except (TypeError, ValueError):
            return False
        if api_id <= 0 or not api_hash or not session_str:
            return False

        client: TelegramClient | None = None
        try:
            profile = get_client_profile(
                phone=acc.get("phone"),
                api_id=api_id,
                account_id=acc_id,
            )
            session = StringSession(session_str)
            client = TelegramClient(
                session,
                api_id,
                api_hash,
                receive_updates=False,
                **profile,
            )
            await asyncio.wait_for(client.connect(), timeout=_RPC_TIMEOUT)

            authorized = await asyncio.wait_for(
                client.is_user_authorized(), timeout=_RPC_TIMEOUT
            )
        except _AUTH_FATAL_ERRORS:
            log.debug("auto_rebind: session permanently dead for %s", acc_id[:8])
            return False
        except Exception as e:
            log.debug("auto_rebind: failed for %s: %s", acc_id[:8], e)
            return False
        finally:
            if client is not None:
                try:
                    await asyncio.wait_for(client.disconnect(), timeout=5.0)
                except Exception:
                    pass

        if not authorized:
            return False

        try:
            # Session is valid — re-add through the normal path.
            await self.add_client(acc)
            self.db.update_account_status(acc_id, "active")

            log.info("Auto-rebind SUCCESS for %s (%s)", acc["name"], acc_id[:8])

            # Notify admin.
            await self._send_rebind_success_alert(acc)
            return True

        except _AUTH_FATAL_ERRORS:
            log.debug("auto_rebind: session permanently dead for %s", acc_id[:8])
            return False
        except Exception as e:
            log.debug("auto_rebind: failed for %s: %s", acc_id[:8], e)
            return False

    async def _send_rebind_success_alert(self, acc: dict) -> None:
        """Log that an account was auto-recovered (silent — no DM).

        The admin can review recovery events from the /stats dashboard.
        """
        log.info(
            "Auto-rebind success for %s — recovered silently.", acc["name"]
        )

    # ================================================================ #
    #  Aggressive Instant Self-Revive                                   #
    # ================================================================ #

    def _fire_instant_revive(self, acc_id: str, reason: str) -> None:
        """Schedule an immediate background auto-rebind attempt.

        Unlike the periodic health check, this fires **instantly** when
        a fatal / severe error is detected — zero delay.

        If the rebind succeeds the admin gets a special "Instant
        Self-Revive" alert.  If it fails the account falls into the
        normal circuit-breaker / failed state.
        """
        task = asyncio.create_task(
            self._instant_revive_task(acc_id, reason)
        )
        self._bg_tasks.add(task)
        task.add_done_callback(self._bg_tasks.discard)

    async def _instant_revive_task(self, acc_id: str, reason: str) -> None:
        """Background coroutine that attempts instant self-revive."""
        log.info(
            "🚨 Instant Self-Revive triggered for %s — reason: %s",
            acc_id[:8],
            reason,
        )

        ok = await self._try_auto_rebind(acc_id)

        if ok:
            # Send special instant-revive alert (distinct from normal
            # rebind alert so the admin knows it was auto-triggered).
            await self._send_instant_revive_alert(acc_id, reason)
        else:
            # Rebind failed — make sure the account is marked failed
            # (it may already be if the caller did so; update_account_status
            # is idempotent).
            self.db.update_account_status(acc_id, "failed")
            await self._send_health_alert(
                acc_id,
                f"Instant Self-Revive FAILED for reason: {reason}. "
                f"Manual OTP/2FA re-authentication required.",
                critical=True,
            )

    async def _send_instant_revive_alert(self, acc_id: str, reason: str) -> None:
        """Log that an instant self-revive succeeded (silent — no DM).

        The admin can review revive events from the /stats dashboard.
        """
        acc = self.db.get_account(acc_id)
        name = acc["name"] if acc else acc_id[:8]
        log.info(
            "Instant Self-Revive success for %s (reason: %s) — recovered silently.",
            name,
            reason,
        )

    # ================================================================ #
    #  Bulk rebind – attempt reconnect for all / failed accounts       #
    # ================================================================ #

    async def rebind_all_accounts(
        self,
        failed_only: bool = False,
        progress_callback: Any = None,
    ) -> dict[str, Any]:
        """Attempt to reconnect all (or only failed) accounts using
        their stored credentials.

        *progress_callback* is an optional ``async def(done, total, name, ok)``
        called after each account attempt — used by the bot UI to send
        live progress edits.

        Returns a summary dict::

            {
                "total": int,
                "success": [{"id": str, "name": str}, ...],
                "failed": [{"id": str, "name": str, "reason": str}, ...],
            }
        """
        if failed_only:
            accounts = self.db.get_failed_accounts()
        else:
            accounts = self.db.get_all_accounts()

        total = len(accounts)
        success_list: list[dict[str, str]] = []
        failed_list: list[dict[str, str]] = []

        for idx, acc in enumerate(accounts, 1):
            acc_id = acc["id"]
            acc_name = acc["name"]

            # If already connected and healthy, count as success.
            client = self.clients.get(acc_id)
            if client is not None and client.is_connected():
                try:
                    await asyncio.wait_for(client.get_me(), timeout=_RPC_TIMEOUT)
                    success_list.append({"id": acc_id, "name": acc_name})
                    if progress_callback:
                        await progress_callback(idx, total, acc_name, True)
                    continue
                except Exception:
                    # Connection is stale — remove and try rebind.
                    await self.remove_client(acc_id)

            # Attempt rebind using stored session.
            ok = await self._try_auto_rebind(acc_id)
            if ok:
                success_list.append({"id": acc_id, "name": acc_name})
            else:
                reason = "Session expired/revoked — needs manual OTP/2FA"
                failed_list.append({"id": acc_id, "name": acc_name, "reason": reason})
                # Ensure status is 'failed' in DB.
                self.db.update_account_status(acc_id, "failed")

            if progress_callback:
                await progress_callback(idx, total, acc_name, ok)

            # Small stagger to avoid flooding Telegram.
            await asyncio.sleep(0.5)

        log.info(
            "Rebind-all complete: %d/%d succeeded, %d failed",
            len(success_list),
            total,
            len(failed_list),
        )
        return {
            "total": total,
            "success": success_list,
            "failed": failed_list,
        }

    # ================================================================ #
    #  Account Renaming & Concurrency Safety                           #
    # ================================================================ #

    def exclude_account(self, account_id: str) -> None:
        """Temporarily exclude an account from active reactor sweeps (e.g. during renaming)."""
        self.excluded_account_ids.add(account_id)
        log.info("Account %s temporarily excluded from reactor sweeps", account_id[:8])

    def include_account(self, account_id: str) -> None:
        """Restore an account back into active reactor sweeps."""
        self.excluded_account_ids.discard(account_id)
        log.info("Account %s restored to reactor sweeps", account_id[:8])

    async def flush_pending_posts(self) -> None:
        """Execute reaction sweeps for all channel posts that arrived while bulk renaming."""
        if not self.pending_posts_queue:
            return
        pending = list(self.pending_posts_queue)
        self.pending_posts_queue.clear()
        log.info("Flushing %d pending post(s) queued during bulk rename...", len(pending))
        for chat_id, msg_id in pending:
            task = asyncio.create_task(self._sweep_reactions(chat_id, msg_id))
            self._bg_tasks.add(task)
            task.add_done_callback(self._bg_tasks.discard)

    async def rename_single_account(self, account_id: str, new_name: str) -> tuple[bool, str]:
        """Update the profile name of a single account on Telegram and in the database.

        Uses Telethon's UpdateProfileRequest.
        """
        acc = self.db.get_account(account_id)
        if acc is None:
            return False, "Account not found in database."

        client = self.clients.get(account_id)
        if client is None or not client.is_connected():
            return False, "Account client is not connected."

        clean_name = new_name.strip()
        parts = clean_name.split(maxsplit=1)
        first_name = parts[0]
        last_name = parts[1] if len(parts) > 1 else ""

        try:
            if last_name:
                await asyncio.wait_for(
                    client(UpdateProfileRequest(first_name=first_name, last_name=last_name)),
                    timeout=_RPC_TIMEOUT,
                )
            else:
                await asyncio.wait_for(
                    client(UpdateProfileRequest(first_name=first_name, last_name="")),
                    timeout=_RPC_TIMEOUT,
                )

            # Update database
            self.db.update_account_name(account_id, clean_name)
            log.info("Account %s profile renamed on Telegram to '%s'", account_id[:8], clean_name)
            return True, "Success"

        except FloodWaitError as e:
            log.warning("Rename FloodWait for %s: %ds", account_id[:8], e.seconds)
            return False, f"FloodWait ({e.seconds}s)"
        except Exception as e:
            log.exception("Failed to rename account %s on Telegram", account_id[:8])
            return False, str(e)

    async def rename_all_worker_accounts(
        self,
        progress_callback: Any = None,
    ) -> dict[str, Any]:
        """Bulk rename all worker accounts with unique, non-duplicate random names.

        Enforces the global bulk rename lock (`is_renaming_all`).
        Any channel posts detected during this time are queued in `pending_posts_queue`.
        Once complete, pending posts are flushed and executed.
        """
        self.is_renaming_all = True
        log.info("Global bulk rename lock ACTIVATED.")

        # Target active worker accounts (exclude master if workers exist)
        targets = [acc for acc in self.db.get_active_accounts() if not acc.get("is_master")]
        if not targets:
            targets = self.db.get_active_accounts()

        total = len(targets)
        success_list: list[dict[str, str]] = []
        failed_list: list[dict[str, str]] = []

        if total == 0:
            self.is_renaming_all = False
            await self.flush_pending_posts()
            return {"total": 0, "success": [], "failed": []}

        # Generate strictly distinct, non-duplicate names
        unique_names = generate_unique_names(total)

        try:
            for idx, (acc, new_name) in enumerate(zip(targets, unique_names), 1):
                acc_id = acc["id"]
                old_name = acc["name"]
                client = self.clients.get(acc_id)

                if client is None or not client.is_connected():
                    reason = "Account is disconnected"
                    failed_list.append({"id": acc_id, "name": old_name, "reason": reason})
                    if progress_callback:
                        await progress_callback(idx, total, old_name, new_name, False)
                    continue

                parts = new_name.split(maxsplit=1)
                fname = parts[0]
                lname = parts[1] if len(parts) > 1 else ""

                try:
                    if lname:
                        await asyncio.wait_for(
                            client(UpdateProfileRequest(first_name=fname, last_name=lname)),
                            timeout=_RPC_TIMEOUT,
                        )
                    else:
                        await asyncio.wait_for(
                            client(UpdateProfileRequest(first_name=fname, last_name="")),
                            timeout=_RPC_TIMEOUT,
                        )

                    self.db.update_account_name(acc_id, new_name)
                    success_list.append({"id": acc_id, "old_name": old_name, "new_name": new_name})
                    log.info("Bulk rename: %s -> '%s'", old_name, new_name)
                    if progress_callback:
                        await progress_callback(idx, total, old_name, new_name, True)

                except FloodWaitError as e:
                    reason = f"FloodWait ({e.seconds}s)"
                    log.warning("Bulk rename FloodWait for %s: %ds", old_name, e.seconds)
                    failed_list.append({"id": acc_id, "name": old_name, "reason": reason})
                    if progress_callback:
                        await progress_callback(idx, total, old_name, new_name, False)

                except Exception as e:
                    reason = str(e)
                    log.exception("Bulk rename failed for %s", old_name)
                    failed_list.append({"id": acc_id, "name": old_name, "reason": reason})
                    if progress_callback:
                        await progress_callback(idx, total, old_name, new_name, False)

                # Micro-stagger between accounts to prevent Telegram rate limits
                await asyncio.sleep(random.uniform(0.8, 1.8))

        finally:
            self.is_renaming_all = False
            log.info("Global bulk rename lock RELEASED. Flushing pending sweeps...")
            await self.flush_pending_posts()

        log.info(
            "Bulk rename complete: %d/%d succeeded, %d failed",
            len(success_list),
            total,
            len(failed_list),
        )
        return {
            "total": total,
            "success": success_list,
            "failed": failed_list,
        }

    # ================================================================ #
    #  Reload helpers                                                  #
    # ================================================================ #

    async def reload_channels(self) -> None:
        old_channels = set(self.target_channels)
        rows = self.db.get_channels()
        self.target_channels = {int(r["channel_id"]) for r in rows}
        log.info("Channels reloaded: %d targets", len(self.target_channels))

        # Auto-join any newly added channels.
        new_channels = self.target_channels - old_channels
        for ch_id in new_channels:
            await self.auto_join_channel(ch_id)

        # Re-prime entity cache if channels changed so Telethon
        # subscribes to the new channel's updates.
        if new_channels:
            await self._prime_master_channels()

    async def reload_emojis(self) -> None:
        rows = self.db.get_emojis()
        self.allowed_emojis = [r["emoji"] for r in rows]
        log.info("Emojis reloaded: %d configured", len(self.allowed_emojis))

    async def reload_accounts(self) -> None:
        """Synchronise running clients with the DB."""
        db_accounts = {a["id"]: a for a in self.db.get_active_accounts()}

        for acc_id in list(self.clients):
            if acc_id not in db_accounts:
                await self.remove_client(acc_id)

        to_add = [acc for aid, acc in db_accounts.items() if aid not in self.clients]
        if to_add:
            await asyncio.gather(
                *(self._safe_add_client(acc) for acc in to_add),
                return_exceptions=True,
            )

    async def reload_master(self) -> None:
        """Hot-swap the master account at runtime.

        Called from the bot UI when the user promotes a different
        account to master.
        """
        master_row = self.db.get_master_account()

        old_master_id = self.master_id

        if master_row is None:
            # No master set — remove handler from old master if any.
            if old_master_id and old_master_id in self.clients:
                old_handler = self._handlers.pop(old_master_id, None)
                if old_handler:
                    try:
                        self.clients[old_master_id].remove_event_handler(
                            old_handler, events.NewMessage
                        )
                    except Exception:
                        pass
            self.master_id = None
            log.warning("reload_master: no master configured.")
            self._start_poll_loop()
            return

        new_master_id = master_row["id"]

        # Remove event handler from old master if it changed.
        if old_master_id and old_master_id != new_master_id:
            old_handler = self._handlers.pop(old_master_id, None)
            if old_handler and old_master_id in self.clients:
                try:
                    self.clients[old_master_id].remove_event_handler(
                        old_handler, events.NewMessage
                    )
                except Exception:
                    pass
                log.info(
                    "Removed event handler from old master %s",
                    old_master_id[:8],
                )

        self.master_id = new_master_id

        # Register handler on new master if it's connected.
        if new_master_id in self.clients:
            client = self.clients[new_master_id]
            self._register_event_handler(new_master_id, client)
            try:
                await asyncio.wait_for(client.catch_up(), timeout=_RPC_TIMEOUT)
            except Exception as e:
                log.warning("reload_master: catch_up raised %s", e)
            log.info("Master switched to %s", new_master_id[:8])
        else:
            # Master account isn't connected yet — connect it.
            acc = self.db.get_account(new_master_id)
            if acc:
                await self._safe_add_client(acc)
                log.info("Connected new master %s during reload", new_master_id[:8])

        # Restart the poll loop with the new master.
        self._start_poll_loop()

        # Prime entity cache and auto-join all target channels.
        await self._prime_master_channels()
        for ch_id in list(self.target_channels):
            await self.auto_join_channel(ch_id)

    # ================================================================ #
    #  Keepalive loop — ensures clients stay alive                     #
    # ================================================================ #

    async def _client_keepalive_loop(self) -> None:
        """Periodically verify every client is still connected.

        Prioritises the master account — if the master dropped, it is
        reconnected first.
        """
        try:
            while True:
                await asyncio.sleep(_KEEPALIVE_INTERVAL)

                # Prioritise master reconnection.
                mid = self.master_id
                if mid and mid in self.clients:
                    mc = self.clients[mid]
                    try:
                        if not mc.is_connected():
                            log.warning(
                                "Keepalive: MASTER %s disconnected – reconnecting.",
                                mid[:8],
                            )
                            acc = self.db.get_account(mid)
                            await self.remove_client(mid)
                            if acc and acc["status"] == "active":
                                await self._safe_add_client(acc)
                    except asyncio.CancelledError:
                        raise
                    except Exception:
                        log.exception("Keepalive: error for master %s", mid[:8])

                # Check workers.
                for acc_id, client in list(self.clients.items()):
                    if acc_id == self.master_id:
                        continue  # already handled above
                    try:
                        if not client.is_connected():
                            log.warning(
                                "Keepalive: worker %s disconnected – reconnecting.",
                                acc_id[:8],
                            )
                            acc = self.db.get_account(acc_id)
                            await self.remove_client(acc_id)
                            if acc and acc["status"] == "active":
                                await self._safe_add_client(acc)
                    except asyncio.CancelledError:
                        raise
                    except Exception:
                        log.exception("Keepalive: error for %s", acc_id[:8])
        except asyncio.CancelledError:
            log.debug("Keepalive loop cancelled.")
            raise

    # ================================================================ #
    #  Health monitor                                                  #
    # ================================================================ #

    async def _health_check_loop(self) -> None:
        """Runs forever, checking every ``_health_interval`` seconds."""
        try:
            while True:
                await asyncio.sleep(self._health_interval)
                try:
                    await self._run_health_check()
                except asyncio.CancelledError:
                    raise
                except Exception:
                    log.exception("Health-check iteration failed")
        except asyncio.CancelledError:
            log.debug("Health-check loop cancelled.")
            raise

    async def _run_health_check(self) -> None:
        """Probe each connected client and try to reconnect DB-active but
        disconnected accounts."""
        if self.clients:
            log.info("Health check – probing %d connected clients …", len(self.clients))
        else:
            log.info("Health check – no connected clients; checking DB-active accounts for recovery …")

        for acc_id, client in list(self.clients.items()):
            try:
                if not client.is_connected():
                    raise ConnectionError("Client disconnected")
                await asyncio.wait_for(client.get_me(), timeout=_RPC_TIMEOUT)
            except _AUTH_FATAL_ERRORS as e:
                log.warning("Session revoked/banned for %s: %s", acc_id[:8], e)
                await self.remove_client(acc_id)
                # Try auto-rebind before giving up.
                if await self._try_auto_rebind(acc_id):
                    continue
                self.db.update_account_status(acc_id, "failed")
                await self._send_health_alert(acc_id, str(e), critical=True)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log.warning("Health probe failed for %s: %s", acc_id[:8], e)
                await self.remove_client(acc_id)
                # Try auto-rebind first.
                if await self._try_auto_rebind(acc_id):
                    continue
                # Fall back to simple reconnect.
                acc = self.db.get_account(acc_id)
                if acc:
                    try:
                        await self.add_client(acc)
                        log.info("Reconnected %s during health check.", acc["name"])
                        continue
                    except Exception:
                        pass
                self.db.update_account_status(acc_id, "failed")
                await self._send_health_alert(acc_id, str(e), critical=True)

        # Try to bring up accounts that are 'active' in DB but not running.
        for acc in self.db.get_active_accounts():
            if acc["id"] not in self.clients:
                try:
                    await self.add_client(acc)
                    log.info("Recovered account %s during health check.", acc["name"])
                except _AUTH_FATAL_ERRORS as e:
                    # Try auto-rebind before marking failed.
                    if not await self._try_auto_rebind(acc["id"]):
                        self.db.update_account_status(acc["id"], "failed")
                        await self._send_health_alert(acc["id"], str(e), critical=True)
                except Exception as e:
                    log.warning("Recovery failed for %s: %s", acc["name"], e)
                    if not await self._try_auto_rebind(acc["id"]):
                        self.db.update_account_status(acc["id"], "failed")
                        await self._send_health_alert(acc["id"], str(e), critical=True)

    async def _send_health_alert(
        self, account_id: str, error: str, *, critical: bool = False,
    ) -> None:
        """Record a health event for *account_id*.

        When *critical* is ``True`` the admin receives a Telegram DM
        (e.g. session permanently dead, manual OTP required).  Otherwise
        the event is only logged — the admin can review it later from
        the analytics dashboard.
        """
        acc = self.db.get_account(account_id)
        name = acc["name"] if acc else account_id[:8]
        phone = (acc.get("phone") or "N/A") if acc else "N/A"

        # Always write to the application log.
        log.warning("Health alert [%s] %s: %s", name, error, "CRITICAL" if critical else "silent")

        if not critical:
            return  # silent — admin checks via /stats dashboard

        if self._bot is None:
            log.warning("Cannot send health alert – bot reference not set.")
            return

        from config import PERMANENT_OWNER_ID

        text = (
            "🔴 *Account Health Alert*\n\n"
            f"• *Account:* {name}\n"
            f"• *Phone:* {phone}\n"
            f"• *Error:* `{error}`\n\n"
            "⚠️ Session may be revoked or expired.\n"
            "Please re-authenticate or replace the session string.\n"
            "Tap /start → 📱 Accounts → select → Delete 🗑️ and re-register."
        )
        try:
            await self._bot.send_message(
                chat_id=PERMANENT_OWNER_ID,
                text=text,
                parse_mode="Markdown",
            )
        except Exception:
            log.exception("Failed to send health alert for %s", name)

    # ================================================================ #
    #  Message View Increment & Reaction Helper                        #
    # ================================================================ #

    async def _send_view_increment(
        self,
        client: TelegramClient,
        peer: object,
        msg_id: int,
        acc_label: str = "",
    ) -> None:
        """Trigger a view increment signal (messages.GetMessagesViewsRequest with increment=True)
        to Telegram right before reacting.

        Strictly ordered: View increment MUST occur before SendReactionRequest to mimic real
        user browsing behavior and register a unique view on Telegram servers.
        """
        try:
            input_peer = await client.get_input_entity(peer) if not hasattr(peer, "SUBCLASS_OF_ID") else peer
            await asyncio.wait_for(
                client(GetMessagesViewsRequest(peer=input_peer, id=[msg_id], increment=True)),
                timeout=_RPC_TIMEOUT,
            )
            log.debug("  %s: post view incremented for msg_id=%s", acc_label, msg_id)
        except Exception as e:
            # View increment is best-effort and should never block the reaction attempt
            log.debug("  %s: view increment notice for msg_id=%s: %s", acc_label, msg_id, e)

    async def _try_react_with_fallback(
        self,
        client: TelegramClient,
        peer: object,
        msg_id: int,
        emojis: list[str],
        acc_label: str,
        shuffle: bool = False,
        acc_id: str | None = None,
    ) -> str | None:
        """Try to send a reaction using each emoji in *emojis* until one succeeds.

        Sequence strictly enforces:
        1. Trigger view increment request so Telegram registers a unique view.
        2. Brief human-like reading pause before reacting.
        3. Follow with SendReactionRequest.

        Returns the successful emoji string, or ``None`` if all failed.

        Raises:
            FloodWaitError — caller must handle cooldown.
            _AUTH_FATAL_ERRORS — caller must handle session death.
            ChannelPrivateError, ChatWriteForbiddenError, PeerIdInvalidError
                — caller must handle (retrying emojis won't help).
        """
        # 1) Trigger the view increment signal
        await self._send_view_increment(client, peer, msg_id, acc_label)

        # 2) Short human-like reading pause between viewing and reacting
        if NATURAL_PACING_ENABLED and READ_PAUSE_MAX > 0:
            await self._natural_sleep(READ_PAUSE_MIN, READ_PAUSE_MAX, acc_id=acc_id)

        # 3) Follow with reaction request
        candidates = list(emojis)
        if shuffle:
            random.shuffle(candidates)

        last_error: Exception | None = None

        for emoji in candidates:
            try:
                await asyncio.wait_for(
                    client(
                        SendReactionRequest(
                            peer=peer,
                            msg_id=msg_id,
                            reaction=[ReactionEmoji(emoticon=emoji)],
                        )
                    ),
                    timeout=_RPC_TIMEOUT,
                )
                log.debug("  %s reacted with %s", acc_label, emoji)
                return emoji

            except _EMOJI_RETRY_ERRORS as e:
                log.debug(
                    "  %s: emoji %s rejected (%s) – trying next",
                    acc_label,
                    emoji,
                    type(e).__name__,
                )
                last_error = e
                continue

            except asyncio.TimeoutError as e:
                log.debug(
                    "  %s: emoji %s timed out – trying next", acc_label, emoji
                )
                last_error = e
                continue

            # All other errors propagate to caller (FloodWait, AuthKey, etc.).

        log.warning(
            "  %s: all %d emojis failed. Last error: %s",
            acc_label,
            len(candidates),
            last_error,
        )
        return None

    # ================================================================ #
    #  Core reaction logic                                             #
    # ================================================================ #

    async def _maybe_dispatch_sweep(self, event: events.NewMessage.Event) -> None:
        chat_id = event.chat_id
        msg_id = event.message.id

        if chat_id not in self.target_channels:
            return

        key = (chat_id, msg_id)
        async with self._dedup_lock:
            if key in self._processed:
                return
            self._processed[key] = None
            while len(self._processed) > _MAX_PROCESSED:
                self._processed.popitem(last=False)

        if not self.allowed_emojis:
            log.debug(
                "New post %s/%s ignored – no emojis configured.", chat_id, msg_id
            )
            return

        if self.is_renaming_all:
            log.info(
                "Event: Bulk rename in progress – queuing post %s/%s in pending queue",
                chat_id,
                msg_id,
            )
            self.pending_posts_queue.append((chat_id, msg_id))
            return

        log.info(
            "New post detected in channel %s, message %d – dispatching sweep",
            chat_id,
            msg_id,
        )

        task = asyncio.create_task(self._sweep_reactions(chat_id, msg_id))
        self._bg_tasks.add(task)
        task.add_done_callback(self._bg_tasks.discard)

    async def _sweep_reactions(self, chat_id: int, msg_id: int) -> None:
        """React to a post using the Toggle-Based Dynamic Range Engine.

        1. Fetches target channel config from DB:
           - random_view_enabled (bool): if True -> 70% to 100% dynamic; if False -> 100% full pool.
           - random_react_enabled (bool): if True -> 30% to 70% dynamic; if False -> 100% full pool.
        2. Calculates target views:
           - pct = random.randint(70, 100) if random_view_enabled else 100
           - target_views = max(1, round(total_workers * (pct / 100.0)))
           - Executes GetMessagesViewsRequest(increment=True).
        3. Calculates target reactions:
           - pct = random.randint(30, 70) if random_react_enabled else 100
           - target_reacts = max(1, round(total_workers * (pct / 100.0)))
        4. Enforces strict viewer invariant:
           - actual_reacts = min(target_reacts, len(viewed_accounts))
           - selected_react_accounts = random.sample(viewed_accounts, actual_reacts)
        5. Pure random emoji selection:
           - Each reacting worker independently and randomly selects an emoji from self.allowed_emojis.
        6. Jitter safety:
           - asyncio.sleep(random.uniform(0.8, 2.2)) between worker requests.
        """
        if self.is_renaming_all:
            log.info("Sweep: Bulk rename in progress – queuing post %s/%s", chat_id, msg_id)
            self.pending_posts_queue.append((chat_id, msg_id))
            return

        async with self._sweep_sem:
            ch_config = self.db.get_channel_by_tg_id(chat_id)
            ch_name = ch_config.get("channel_name") if ch_config else self._channel_name_for(chat_id)
            random_view_enabled = bool(ch_config.get("random_view_enabled", False)) if ch_config else False
            random_react_enabled = bool(ch_config.get("random_react_enabled", False)) if ch_config else False

            # ── Step 0: Identify available connected worker pool ─────
            worker_items = [
                (acc_id, client)
                for acc_id, client in self.clients.items()
                if client.is_connected() and acc_id != self.master_id and acc_id not in self.excluded_account_ids
            ]
            if not worker_items:
                worker_items = [
                    (acc_id, client)
                    for acc_id, client in self.clients.items()
                    if client.is_connected() and acc_id not in self.excluded_account_ids
                ]

            total_workers = len(worker_items)
            if total_workers == 0:
                log.warning("Sweep %s/%s [%s]: No connected accounts available", chat_id, msg_id, ch_name)
                return

            # ── Step A: View Calculation ─────
            if random_view_enabled:
                view_pct = random.randint(70, 100)
            else:
                view_pct = 100

            target_views = max(1, min(total_workers, round(total_workers * (view_pct / 100.0))))

            # Select exact number of worker accounts randomly from pool and shuffle order
            random.shuffle(worker_items)
            selected_view_accounts = random.sample(worker_items, target_views)
            random.shuffle(selected_view_accounts)

            log.info(
                "Sweep %s/%s [%s]: random_view=%s -> %d%% views (%d/%d workers)",
                chat_id,
                msg_id,
                ch_name,
                "ON" if random_view_enabled else "OFF",
                view_pct,
                target_views,
                total_workers,
            )

            # Ensure accounts are joined and trigger view increments with natural pacing
            viewed_accounts: list[tuple[str, TelegramClient]] = []
            view_batch_every = self._pick_batch_interval()
            for idx, (acc_id, client) in enumerate(selected_view_accounts, 1):
                acc_label = acc_id[:8]
                try:
                    if NATURAL_PACING_ENABLED:
                        await self._natural_sleep(0.15, 0.45, acc_id=acc_id)
                    await self._join_client_to_channel(acc_id, client, chat_id)
                    peer = await self._resolve_peer(acc_id, client, chat_id)
                    await self._send_view_increment(client, peer, msg_id, acc_label=acc_label)
                    viewed_accounts.append((acc_id, client))
                except FloodWaitError as e:
                    self._cooldowns[acc_id] = time.monotonic() + e.seconds
                    self._record_account_stress(acc_id, 1.5 if e.seconds >= 30 else 1.0)
                    log.debug("View FloodWait %ds for %s on %s/%s", e.seconds, acc_label, chat_id, msg_id)
                except (asyncio.TimeoutError, ConnectionError, OSError) as e:
                    self._record_account_stress(acc_id, 0.5)
                    log.debug("View transient error for %s on %s/%s: %s", acc_label, chat_id, msg_id, e)
                except Exception as e:
                    log.debug("View increment failed for %s on %s/%s: %s", acc_label, chat_id, msg_id, e)
                if idx < len(selected_view_accounts):
                    await self._natural_sleep(VIEW_DELAY_MIN, VIEW_DELAY_MAX, acc_id=acc_id)
                    await self._maybe_batch_pause(idx, len(selected_view_accounts), view_batch_every)

            if not viewed_accounts:
                viewed_accounts = selected_view_accounts

            # ── Step B: Reaction Calculation ─────
            if random_react_enabled:
                react_pct = random.randint(30, 70)
            else:
                react_pct = 100

            target_reacts = max(1, round(total_workers * (react_pct / 100.0)))

            # ── Step C: Strict Viewer Invariant (reactions <= views) ─────
            actual_reacts = min(target_reacts, len(viewed_accounts))
            selected_react_accounts = random.sample(viewed_accounts, actual_reacts)
            random.shuffle(selected_react_accounts)

            if not self.allowed_emojis:
                log.debug("Sweep %s/%s: No emojis configured – views sent, reactions skipped", chat_id, msg_id)
                return

            # Brief natural browsing pause between viewing wave and reaction wave
            if NATURAL_PACING_ENABLED:
                await asyncio.sleep(random.uniform(0.6, 1.6))

            log.info(
                "Sweep %s/%s [%s]: random_react=%s -> %d%% reactions (%d workers from %d viewers)",
                chat_id,
                msg_id,
                ch_name,
                "ON" if random_react_enabled else "OFF",
                react_pct,
                len(selected_react_accounts),
                len(viewed_accounts),
            )

            # ── Step C: Guaranteed Reaction Delivery with Retries ────
            attempt_counts: dict[str, int] = {}
            pending: set[str] = {acc_id for acc_id, _ in selected_react_accounts}
            succeeded: set[str] = set()
            permanently_failed: set[str] = set()
            circuit_broken: set[str] = set()  # auto-deactivated accounts
            retry_round = 0
            backoff = _INITIAL_RETRY_BACKOFF
            react_batch_every = self._pick_batch_interval()

            while pending and retry_round <= _MAX_SWEEP_RETRIES:
                if retry_round > 0:
                    log.info(
                        "Sweep %s/%s retry round %d – %d accounts remaining, "
                        "backoff %.1fs",
                        chat_id,
                        msg_id,
                        retry_round,
                        len(pending),
                        backoff,
                    )
                    await asyncio.sleep(backoff)
                    backoff = min(backoff * 2, _MAX_RETRY_BACKOFF)

                round_targets = list(pending)
                random.shuffle(round_targets)
                round_failures: set[str] = set()

                for idx, acc_id in enumerate(round_targets, 1):
                    client = self.clients.get(acc_id)
                    if client is None or not client.is_connected():
                        attempt_counts[acc_id] = attempt_counts.get(acc_id, 0) + 1
                        if attempt_counts[acc_id] >= _MAX_ACCOUNT_ATTEMPTS:
                            log.warning(
                                "Circuit breaker: %s disconnected %d times "
                                "– auto-deactivating",
                                acc_id[:8],
                                attempt_counts[acc_id],
                            )
                            self.db.update_account_status(acc_id, "failed")
                            await self.remove_client(acc_id)
                            await self._send_health_alert(
                                acc_id,
                                f"Auto-deactivated: disconnected {attempt_counts[acc_id]} "
                                f"times during sweep {chat_id}/{msg_id}",
                            )
                            # 🚨 Instant Self-Revive — fire background rebind.
                            self._fire_instant_revive(
                                acc_id,
                                f"Disconnected {attempt_counts[acc_id]}x (circuit breaker)",
                            )
                            circuit_broken.add(acc_id)
                            self._log_outcome(
                                chat_id, msg_id, acc_id, "failed",
                                f"Disconnected {attempt_counts[acc_id]}x (circuit breaker)",
                            )
                        else:
                            log.debug(
                                "Sweep: %s not connected (attempt %d/%d), will retry.",
                                acc_id[:8],
                                attempt_counts[acc_id],
                                _MAX_ACCOUNT_ATTEMPTS,
                            )
                            round_failures.add(acc_id)
                        continue

                    # Cooldown check.
                    cooldown_until = self._cooldowns.get(acc_id, 0)
                    now = time.monotonic()
                    if now < cooldown_until:
                        wait = cooldown_until - now
                        log.debug(
                            "Account %s in cooldown for %.1fs",
                            acc_id[:8],
                            wait,
                        )
                        await asyncio.sleep(wait)

                    acc_label = acc_id[:8]

                    # Per-account dedup — never re-react on same post.
                    react_key = (acc_id, chat_id, msg_id)
                    if react_key in self._reacted:
                        log.debug(
                            "Sweep: %s already reacted to %s/%s — skipping.",
                            acc_label, chat_id, msg_id,
                        )
                        succeeded.add(acc_id)
                        continue

                    try:
                        peer = await self._resolve_peer(acc_id, client, chat_id)

                        # Independent pure random emoji selection per worker
                        worker_emoji = random.choice(self.allowed_emojis)
                        other_emojis = [e for e in self.allowed_emojis if e != worker_emoji]
                        random.shuffle(other_emojis)
                        candidate_emojis = [worker_emoji] + other_emojis

                        result = await self._try_react_with_fallback(
                            client=client,
                            peer=peer,
                            msg_id=msg_id,
                            emojis=candidate_emojis,
                            acc_label=acc_label,
                            shuffle=False,
                            acc_id=acc_id,
                        )
                        if result is not None:
                            self._mark_reacted(react_key)
                            self._record_account_success(acc_id)
                            succeeded.add(acc_id)
                            self._log_outcome(chat_id, msg_id, acc_id, "success")
                        else:
                            # All emojis rejected — permanent for this post.
                            log.warning(
                                "Sweep: %s all emojis rejected for %s/%s "
                                "– marking permanent failure",
                                acc_label,
                                chat_id,
                                msg_id,
                            )
                            permanently_failed.add(acc_id)
                            self._log_outcome(
                                chat_id, msg_id, acc_id, "failed",
                                "All emojis rejected",
                            )

                    except FloodWaitError as e:
                        self._cooldowns[acc_id] = time.monotonic() + e.seconds
                        self._record_account_stress(acc_id, 1.5 if e.seconds >= 30 else 1.0)
                        attempt_counts[acc_id] = attempt_counts.get(acc_id, 0) + 1
                        if attempt_counts[acc_id] >= _MAX_ACCOUNT_ATTEMPTS:
                            log.warning(
                                "Circuit breaker: %s hit %d FloodWaits "
                                "– auto-deactivating",
                                acc_label,
                                attempt_counts[acc_id],
                            )
                            self.db.update_account_status(acc_id, "failed")
                            await self.remove_client(acc_id)
                            await self._send_health_alert(
                                acc_id,
                                f"Auto-deactivated: {attempt_counts[acc_id]} "
                                f"FloodWait errors during sweep {chat_id}/{msg_id}",
                            )
                            # 🚨 Instant Self-Revive — fire background rebind.
                            self._fire_instant_revive(
                                acc_id,
                                f"FloodWait {attempt_counts[acc_id]}x (circuit breaker)",
                            )
                            circuit_broken.add(acc_id)
                            self._log_outcome(
                                chat_id, msg_id, acc_id, "failed",
                                f"Circuit breaker: {attempt_counts[acc_id]}x FloodWait",
                            )
                        else:
                            log.warning(
                                "FloodWait %ds for %s (attempt %d/%d) – will retry",
                                e.seconds,
                                acc_label,
                                attempt_counts[acc_id],
                                _MAX_ACCOUNT_ATTEMPTS,
                            )
                            round_failures.add(acc_id)

                    except _AUTH_FATAL_ERRORS as e:
                        log.warning(
                            "Session dead for %s during sweep: %s",
                            acc_label,
                            e,
                        )
                        await self.remove_client(acc_id)
                        # Try auto-rebind before permanently failing.
                        if await self._try_auto_rebind(acc_id):
                            round_failures.add(acc_id)  # retry in next round
                        else:
                            self.db.update_account_status(acc_id, "failed")
                            await self._send_health_alert(acc_id, str(e))
                            # 🚨 Instant Self-Revive — fire background retry.
                            self._fire_instant_revive(
                                acc_id, f"Session dead: {e}"
                            )
                            permanently_failed.add(acc_id)
                            self._log_outcome(
                                chat_id, msg_id, acc_id, "failed",
                                f"Session dead: {e}",
                            )

                    except (
                        ChannelPrivateError,
                        ChatWriteForbiddenError,
                        PeerIdInvalidError,
                    ) as e:
                        log.warning(
                            "Permanent channel error for %s: %s – "
                            "skipping retries",
                            acc_label,
                            e,
                        )
                        permanently_failed.add(acc_id)
                        self._log_outcome(
                            chat_id, msg_id, acc_id, "failed",
                            f"Channel error: {type(e).__name__}",
                        )

                    except (asyncio.TimeoutError, ConnectionError, OSError) as e:
                        self._record_account_stress(acc_id, 0.5)
                        attempt_counts[acc_id] = attempt_counts.get(acc_id, 0) + 1
                        if attempt_counts[acc_id] >= _MAX_ACCOUNT_ATTEMPTS:
                            log.warning(
                                "Circuit breaker: %s hit %d transient errors "
                                "– auto-deactivating",
                                acc_label,
                                attempt_counts[acc_id],
                            )
                            self.db.update_account_status(acc_id, "failed")
                            await self.remove_client(acc_id)
                            await self._send_health_alert(
                                acc_id,
                                f"Auto-deactivated: {attempt_counts[acc_id]} transient "
                                f"errors ({type(e).__name__}) during sweep "
                                f"{chat_id}/{msg_id}",
                            )
                            # 🚨 Instant Self-Revive — fire background rebind.
                            self._fire_instant_revive(
                                acc_id,
                                f"Transient {type(e).__name__} {attempt_counts[acc_id]}x",
                            )
                            circuit_broken.add(acc_id)
                            self._log_outcome(
                                chat_id, msg_id, acc_id, "failed",
                                f"Circuit breaker: {attempt_counts[acc_id]}x "
                                f"{type(e).__name__}",
                            )
                        else:
                            log.warning(
                                "Transient error for %s on %s/%s: %s "
                                "(attempt %d/%d) – will retry",
                                acc_label,
                                chat_id,
                                msg_id,
                                e,
                                attempt_counts[acc_id],
                                _MAX_ACCOUNT_ATTEMPTS,
                            )
                            round_failures.add(acc_id)

                    except Exception:
                        attempt_counts[acc_id] = attempt_counts.get(acc_id, 0) + 1
                        if attempt_counts[acc_id] >= _MAX_ACCOUNT_ATTEMPTS:
                            log.warning(
                                "Circuit breaker: %s hit %d unexpected errors "
                                "– auto-deactivating",
                                acc_id[:8],
                                attempt_counts[acc_id],
                            )
                            self.db.update_account_status(acc_id, "failed")
                            await self.remove_client(acc_id)
                            await self._send_health_alert(
                                acc_id,
                                f"Auto-deactivated: {attempt_counts[acc_id]} unexpected "
                                f"errors during sweep {chat_id}/{msg_id}",
                            )
                            # 🚨 Instant Self-Revive — fire background rebind.
                            self._fire_instant_revive(
                                acc_id,
                                f"Unexpected errors {attempt_counts[acc_id]}x (circuit breaker)",
                            )
                            circuit_broken.add(acc_id)
                            self._log_outcome(
                                chat_id, msg_id, acc_id, "failed",
                                f"Circuit breaker: {attempt_counts[acc_id]}x unexpected error",
                            )
                        else:
                            log.exception(
                                "Unexpected error for %s (attempt %d/%d) "
                                "– will retry",
                                acc_id[:8],
                                attempt_counts[acc_id],
                                _MAX_ACCOUNT_ATTEMPTS,
                            )
                            round_failures.add(acc_id)

                    # Micro-staggered adaptive jitter delay + occasional batch pause
                    if idx < len(round_targets):
                        await self._natural_sleep(REACT_DELAY_MIN, REACT_DELAY_MAX, acc_id=acc_id)
                        await self._maybe_batch_pause(idx, len(round_targets), react_batch_every)

                # Update the pending set for the next round.
                excluded = succeeded | permanently_failed | circuit_broken
                pending = round_failures - excluded
                retry_round += 1

            # ── Sweep summary ────────────────────────────────────────
            total = (
                len(succeeded) + len(permanently_failed)
                + len(circuit_broken) + len(pending)
            )
            if pending:
                log.warning(
                    "Sweep %s/%s INCOMPLETE after %d retries – "
                    "succeeded=%d, permanent_fail=%d, circuit_broken=%d, "
                    "still_pending=%d",
                    chat_id,
                    msg_id,
                    _MAX_SWEEP_RETRIES,
                    len(succeeded),
                    len(permanently_failed),
                    len(circuit_broken),
                    len(pending),
                )
            else:
                log.info(
                    "Sweep %s/%s COMPLETE – succeeded=%d, "
                    "permanent_fail=%d, circuit_broken=%d "
                    "(total=%d, retries=%d)",
                    chat_id,
                    msg_id,
                    len(succeeded),
                    len(permanently_failed),
                    len(circuit_broken),
                    total,
                    max(0, retry_round - 1),
                )

            # ── Step C: Workers stay joined ───────────────────────────
            # Workers remain in target channels permanently until the
            # channel is manually removed from the bot database.
            # Auto-leave is only used by instant_react (ad-hoc posts).

    async def _resolve_peer(
        self, acc_id: str, client: TelegramClient, chat_id: int | str
    ) -> object:
        """Resolve the InputPeer for *chat_id* with automatic entity
        priming for worker accounts.

        Workers may not have the channel in their local session cache
        (unlike the master, which runs ``get_dialogs``).  When the fast
        ``get_input_entity`` fails with ``ValueError``, we fall back to
        a full ``get_entity`` (API call) which populates the cache for
        subsequent calls.
        """
        key = (acc_id, chat_id if isinstance(chat_id, int) else hash(chat_id))
        peer = self._peer_cache.get(key)
        if peer is not None:
            return peer

        try:
            peer = await asyncio.wait_for(
                client.get_input_entity(chat_id), timeout=_RPC_TIMEOUT
            )
        except (ValueError, KeyError):
            # Entity not in local session cache — prime it via full
            # get_entity API call, then extract the InputPeer.
            log.debug(
                "Peer cache miss for %s / %s — priming via get_entity",
                acc_id[:8],
                chat_id,
            )
            entity = None
            if isinstance(chat_id, int):
                # Try finding channel in DB to see if it has a public @username
                cid_str = str(chat_id).replace("-100", "")
                ch_info = next(
                    (c for c in self.db.get_channels() if str(c["channel_id"]).replace("-100", "") == cid_str),
                    None,
                )
                if ch_info and ch_info.get("username"):
                    try:
                        uname = ch_info["username"].lstrip("@").strip()
                        entity = await asyncio.wait_for(
                            client.get_entity(uname), timeout=_RPC_TIMEOUT
                        )
                    except Exception as e:
                        log.debug("Priming via username @%s failed: %s", ch_info["username"], e)

            if entity is None:
                entity = await asyncio.wait_for(
                    client.get_entity(chat_id), timeout=_RPC_TIMEOUT
                )
            peer = await asyncio.wait_for(
                client.get_input_entity(entity), timeout=_RPC_TIMEOUT
            )

        self._peer_cache[key] = peer
        return peer

    # ================================================================ #
    #  Reaction logging helper                                          #
    # ================================================================ #

    def _channel_name_for(self, chat_id: int) -> str:
        """Best-effort channel name lookup from cached DB channels."""
        for ch in self.db.get_channels():
            if int(ch["channel_id"]) == chat_id:
                return ch.get("channel_name") or str(chat_id)
        return str(chat_id)

    def _account_name_for(self, acc_id: str) -> str:
        """Best-effort account name lookup."""
        acc = self.db.get_account(acc_id)
        return acc["name"] if acc else acc_id[:8]

    def _log_outcome(
        self,
        chat_id: int,
        msg_id: int,
        acc_id: str,
        status: str,
        error_message: str | None = None,
    ) -> None:
        """Write a reaction outcome to the ``reaction_logs`` table."""
        try:
            self.db.log_reaction(
                channel_id=chat_id,
                channel_name=self._channel_name_for(chat_id),
                post_id=msg_id,
                account_id=acc_id,
                account_name=self._account_name_for(acc_id),
                status=status,
                error_message=error_message,
            )
        except Exception:
            log.debug("_log_outcome: failed to log %s for %s", status, acc_id[:8])

    # ================================================================ #
    #  Check helper (bot "Check 🔍" button)                            #
    # ================================================================ #

    async def check_react(self, account_id: str, post_link: str) -> str:
        """Single-account check with emoji fallback."""
        client = self.clients.get(account_id)
        if client is None:
            return "❌ Account is not connected."

        match = _POST_LINK_RE.match(post_link)
        if not match:
            return "❌ Invalid post link. Expected format:\n`https://t.me/channel/123`"

        raw_id, username, msg_id_str = match.groups()
        msg_id = int(msg_id_str)

        emojis = list(self.allowed_emojis) if self.allowed_emojis else ["👍"]

        try:
            if raw_id:
                chat_id = int(f"-100{raw_id}")
                peer = await asyncio.wait_for(
                    client.get_input_entity(chat_id), timeout=_RPC_TIMEOUT
                )
            else:
                peer = await asyncio.wait_for(
                    client.get_input_entity(username), timeout=_RPC_TIMEOUT
                )

            result = await self._try_react_with_fallback(
                client=client,
                peer=peer,
                msg_id=msg_id,
                emojis=emojis,
                acc_label=account_id[:8],
                acc_id=account_id,
            )
            if result:
                self._record_account_success(account_id)
                return f"✅ Reacted with {result} successfully!"
            return "❌ All emojis failed for this post."

        except FloodWaitError as e:
            self._cooldowns[account_id] = time.monotonic() + e.seconds
            self._record_account_stress(account_id, 1.5 if e.seconds >= 30 else 1.0)
            return f"❌ FloodWait: please wait {e.seconds}s."
        except asyncio.TimeoutError:
            self._record_account_stress(account_id, 0.5)
            return "❌ Request timed out."
        except Exception as e:
            return f"❌ Reaction failed: `{e}`"

    # ================================================================ #
    #  Instant Reaction – ALL active accounts react to any post link   #
    # ================================================================ #

    async def instant_react(self, post_link: str) -> str:
        """Parse a Telegram post link, then trigger ALL active/connected
        accounts to react with guaranteed delivery + circuit breaker.

        The channel does NOT need to be in the target-channels list.
        Returns a human-readable status summary.
        """
        match = _POST_LINK_RE.match(post_link.strip())
        if not match:
            return "❌ Invalid post link.\nExpected: `https://t.me/channel/123`"

        raw_id, username, msg_id_str = match.groups()
        msg_id = int(msg_id_str)

        if not self.clients:
            return "❌ No active accounts connected."

        if not self.allowed_emojis:
            return "❌ No reaction emojis configured. Add emojis first."

        attempt_counts: dict[str, int] = {}
        pending: set[str] = set(self.clients.keys())
        succeeded: set[str] = set()
        permanently_failed: dict[str, str] = {}  # acc_id → reason
        circuit_broken: dict[str, str] = {}      # acc_id → reason
        retry_round = 0
        backoff = _INITIAL_RETRY_BACKOFF
        instant_batch_every = self._pick_batch_interval()

        while pending and retry_round <= _MAX_SWEEP_RETRIES:
            if retry_round > 0:
                log.info(
                    "Instant retry round %d – %d accounts remaining",
                    retry_round,
                    len(pending),
                )
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, _MAX_RETRY_BACKOFF)

            round_targets = list(pending)
            random.shuffle(round_targets)
            round_failures: set[str] = set()

            for idx, acc_id in enumerate(round_targets, 1):
                client = self.clients.get(acc_id)
                if client is None or not client.is_connected():
                    attempt_counts[acc_id] = attempt_counts.get(acc_id, 0) + 1
                    if attempt_counts[acc_id] >= _MAX_ACCOUNT_ATTEMPTS:
                        self.db.update_account_status(acc_id, "failed")
                        await self.remove_client(acc_id)
                        await self._send_health_alert(
                            acc_id,
                            f"Auto-deactivated: disconnected "
                            f"{attempt_counts[acc_id]} times (instant react)",
                        )
                        # 🚨 Instant Self-Revive — fire background rebind.
                        self._fire_instant_revive(
                            acc_id,
                            f"Disconnected {attempt_counts[acc_id]}x (instant react)",
                        )
                        circuit_broken[acc_id] = "Disconnected (circuit breaker)"
                    else:
                        round_failures.add(acc_id)
                    continue

                cooldown_until = self._cooldowns.get(acc_id, 0)
                now = time.monotonic()
                if now < cooldown_until:
                    wait = cooldown_until - now
                    log.debug(
                        "Instant: account %s in cooldown for %.1fs",
                        acc_id[:8],
                        wait,
                    )
                    await asyncio.sleep(wait)

                try:
                    if raw_id:
                        chat_id: int | str = int(f"-100{raw_id}")
                        peer = await asyncio.wait_for(
                            client.get_input_entity(chat_id),
                            timeout=_RPC_TIMEOUT,
                        )
                    else:
                        peer = await asyncio.wait_for(
                            client.get_input_entity(username),
                            timeout=_RPC_TIMEOUT,
                        )

                    # Per-account dedup — never re-react on same post.
                    ir_chat = chat_id if raw_id else username
                    ir_key = (acc_id, hash(ir_chat), msg_id)
                    if ir_key in self._reacted:
                        log.debug(
                            "Instant: %s already reacted to msg %d — skipping.",
                            acc_id[:8], msg_id,
                        )
                        succeeded.add(acc_id)
                        continue

                    worker_emoji = random.choice(self.allowed_emojis)
                    other_emojis = [e for e in self.allowed_emojis if e != worker_emoji]
                    random.shuffle(other_emojis)
                    candidate_emojis = [worker_emoji] + other_emojis

                    result = await self._try_react_with_fallback(
                        client=client,
                        peer=peer,
                        msg_id=msg_id,
                        emojis=candidate_emojis,
                        acc_label=acc_id[:8],
                        shuffle=False,
                        acc_id=acc_id,
                    )
                    if result:
                        self._mark_reacted(ir_key)
                        self._record_account_success(acc_id)
                        log.info(
                            "Instant: %s reacted with %s", acc_id[:8], result
                        )
                        succeeded.add(acc_id)
                    else:
                        permanently_failed[acc_id] = "All emojis rejected"

                except FloodWaitError as e:
                    self._cooldowns[acc_id] = time.monotonic() + e.seconds
                    self._record_account_stress(acc_id, 1.5 if e.seconds >= 30 else 1.0)
                    attempt_counts[acc_id] = attempt_counts.get(acc_id, 0) + 1
                    if attempt_counts[acc_id] >= _MAX_ACCOUNT_ATTEMPTS:
                        self.db.update_account_status(acc_id, "failed")
                        await self.remove_client(acc_id)
                        await self._send_health_alert(
                            acc_id,
                            f"Auto-deactivated: {attempt_counts[acc_id]} "
                            f"FloodWait errors (instant react)",
                        )
                        # 🚨 Instant Self-Revive — fire background rebind.
                        self._fire_instant_revive(
                            acc_id,
                            f"FloodWait {attempt_counts[acc_id]}x (instant react)",
                        )
                        circuit_broken[acc_id] = "FloodWait (circuit breaker)"
                    else:
                        log.warning(
                            "Instant: FloodWait %ds for %s (attempt %d/%d)",
                            e.seconds,
                            acc_id[:8],
                            attempt_counts[acc_id],
                            _MAX_ACCOUNT_ATTEMPTS,
                        )
                        round_failures.add(acc_id)

                except _AUTH_FATAL_ERRORS as e:
                    log.warning(
                        "Instant: session dead for %s: %s",
                        acc_id[:8],
                        e,
                    )
                    await self.remove_client(acc_id)
                    # Try auto-rebind before permanently failing.
                    if await self._try_auto_rebind(acc_id):
                        round_failures.add(acc_id)  # retry in next round
                    else:
                        self.db.update_account_status(acc_id, "failed")
                        await self._send_health_alert(acc_id, str(e))
                        # 🚨 Instant Self-Revive — fire background retry.
                        self._fire_instant_revive(
                            acc_id, f"Session dead (instant react): {e}"
                        )
                        permanently_failed[acc_id] = "Session revoked"

                except (
                    ChannelPrivateError,
                    ChatWriteForbiddenError,
                    PeerIdInvalidError,
                ) as e:
                    log.warning(
                        "Instant: channel error for %s: %s",
                        acc_id[:8],
                        e,
                    )
                    permanently_failed[acc_id] = str(e)

                except (asyncio.TimeoutError, ConnectionError, OSError) as e:
                    self._record_account_stress(acc_id, 0.5)
                    attempt_counts[acc_id] = attempt_counts.get(acc_id, 0) + 1
                    if attempt_counts[acc_id] >= _MAX_ACCOUNT_ATTEMPTS:
                        self.db.update_account_status(acc_id, "failed")
                        await self.remove_client(acc_id)
                        await self._send_health_alert(
                            acc_id,
                            f"Auto-deactivated: {attempt_counts[acc_id]} "
                            f"transient errors (instant react)",
                        )
                        # 🚨 Instant Self-Revive — fire background rebind.
                        self._fire_instant_revive(
                            acc_id,
                            f"Transient {type(e).__name__} {attempt_counts[acc_id]}x (instant react)",
                        )
                        circuit_broken[acc_id] = f"{type(e).__name__} (circuit breaker)"
                    else:
                        log.warning(
                            "Instant: transient error for %s: %s "
                            "(attempt %d/%d) – will retry",
                            acc_id[:8],
                            e,
                            attempt_counts[acc_id],
                            _MAX_ACCOUNT_ATTEMPTS,
                        )
                        round_failures.add(acc_id)

                except Exception as e:
                    attempt_counts[acc_id] = attempt_counts.get(acc_id, 0) + 1
                    if attempt_counts[acc_id] >= _MAX_ACCOUNT_ATTEMPTS:
                        self.db.update_account_status(acc_id, "failed")
                        await self.remove_client(acc_id)
                        await self._send_health_alert(
                            acc_id,
                            f"Auto-deactivated: {attempt_counts[acc_id]} "
                            f"unexpected errors (instant react)",
                        )
                        # 🚨 Instant Self-Revive — fire background rebind.
                        self._fire_instant_revive(
                            acc_id,
                            f"Unexpected {type(e).__name__} {attempt_counts[acc_id]}x (instant react)",
                        )
                        circuit_broken[acc_id] = f"{type(e).__name__} (circuit breaker)"
                    else:
                        log.exception(
                            "Instant: unexpected error for %s "
                            "(attempt %d/%d) – will retry",
                            acc_id[:8],
                            attempt_counts[acc_id],
                            _MAX_ACCOUNT_ATTEMPTS,
                        )
                        round_failures.add(acc_id)

                # Micro-staggered adaptive jitter delay + occasional batch pause
                if idx < len(round_targets):
                    await self._natural_sleep(REACT_DELAY_MIN, REACT_DELAY_MAX, acc_id=acc_id)
                    await self._maybe_batch_pause(idx, len(round_targets), instant_batch_every)

            excluded = (
                succeeded
                | set(permanently_failed.keys())
                | set(circuit_broken.keys())
            )
            pending = round_failures - excluded
            retry_round += 1

        # Build summary.
        total_failed = len(permanently_failed) + len(circuit_broken)
        lines = ["⚡ *Instant Reaction Complete*\n"]
        lines.append(
            f"✅ Success: {len(succeeded)}  |  "
            f"❌ Failed: {total_failed}  |  "
            f"⏳ Pending: {len(pending)}"
        )
        retries_used = max(0, retry_round - 1)
        if retries_used > 0:
            lines.append(f"🔄 Retry rounds used: {retries_used}")
        if circuit_broken:
            lines.append(f"\n🔌 *Circuit Breaker ({len(circuit_broken)}):*")
            for reason in list(dict.fromkeys(circuit_broken.values()))[:3]:
                lines.append(f"• `{reason}`")
        if permanently_failed:
            unique_errors = list(dict.fromkeys(permanently_failed.values()))[:5]
            lines.append("\n*Permanent Errors:*")
            for err in unique_errors:
                lines.append(f"• `{err}`")
        if pending:
            lines.append(
                f"\n⚠️ {len(pending)} account(s) still failed after "
                f"{_MAX_SWEEP_RETRIES} retries."
            )
        return "\n".join(lines)

    # ================================================================ #
    #  Entity resolution helpers (for channel/username → ID)           #
    # ================================================================ #

    def _get_any_client(self) -> TelegramClient | None:
        """Return the first available connected client.

        Prefers the master client if available.
        """
        # Prefer master.
        mc = self.master_client
        if mc is not None and mc.is_connected():
            return mc
        # Fall back to any connected client.
        for client in self.clients.values():
            if client.is_connected():
                return client
        return None

    async def resolve_channel_entity(
        self, link_or_username: str
    ) -> tuple[int, str, str | None, str | None] | str:
        """Resolve a Telegram channel link (https://t.me/..., private invite link) or @username
        to a ``(channel_id, channel_title, username, invite_link)`` tuple.

        Returns a string error message on failure.
        """
        client = self._get_any_client()
        if client is None:
            return "❌ No active accounts to resolve entity. Add an account first."

        raw = link_or_username.strip()

        # ── 1. Private Invite Link (t.me/+hash or t.me/joinchat/hash) ──
        invite_match = _INVITE_HASH_RE.search(raw)
        if invite_match:
            invite_hash = invite_match.group(1)
            invite_link = f"https://t.me/+{invite_hash}"
            try:
                check_res = await asyncio.wait_for(
                    client(CheckChatInviteRequest(hash=invite_hash)),
                    timeout=_RPC_TIMEOUT,
                )
                if isinstance(check_res, ChatInviteAlready):
                    chat = check_res.chat
                    entity_id = chat.id
                    if entity_id > 0:
                        entity_id = int(f"-100{entity_id}")
                    title = getattr(chat, "title", "Private Channel")
                    return (entity_id, title, None, invite_link)
                else:
                    # Account has not yet joined this private channel.
                    # Join via ImportChatInviteRequest to acquire entity and ID.
                    title = getattr(check_res, "title", "Private Channel")
                    try:
                        updates = await asyncio.wait_for(
                            client(ImportChatInviteRequest(hash=invite_hash)),
                            timeout=_RPC_TIMEOUT,
                        )
                        if hasattr(updates, "chats") and updates.chats:
                            chat = updates.chats[0]
                            entity_id = chat.id
                            if entity_id > 0:
                                entity_id = int(f"-100{entity_id}")
                            title = getattr(chat, "title", title)
                            return (entity_id, title, None, invite_link)
                    except UserAlreadyParticipantError:
                        pass
                    return (-1, title, None, invite_link)
            except Exception as e:
                return f"❌ Could not resolve invite link: `{e}`"

        # ── 2. Public Channel / Username / Message link ──
        pub_username: str | None = None
        m = _CHANNEL_LINK_RE.match(raw)
        if m:
            raw_id, uname = m.groups()
            if raw_id:
                entity_ref: int | str = int(f"-100{raw_id}")
                pub_username = None
            else:
                entity_ref = uname
                pub_username = uname
        elif raw.startswith("@"):
            entity_ref = raw[1:]
            pub_username = entity_ref
        else:
            entity_ref = raw
            pub_username = raw if not raw.lstrip("-").isdigit() else None

        try:
            entity = await asyncio.wait_for(
                client.get_entity(entity_ref), timeout=_RPC_TIMEOUT
            )
            title = getattr(entity, "title", None) or getattr(entity, "username", None) or str(entity_ref)
            entity_id = entity.id
            if hasattr(entity, "broadcast") or hasattr(entity, "megagroup"):
                if entity_id > 0:
                    entity_id = int(f"-100{entity_id}")
            discovered_username = getattr(entity, "username", None) or pub_username
            return (entity_id, title, discovered_username, None)
        except asyncio.TimeoutError:
            return "❌ Timed out while resolving entity."
        except Exception as e:
            return f"❌ Could not resolve: `{e}`"

    async def resolve_user_id(self, username: str) -> int | str:
        """Resolve a Telegram @username to a numeric user ID.

        Returns the int user-ID on success, or a string error message on failure.
        """
        client = self._get_any_client()
        if client is None:
            return "❌ No active accounts to resolve username. Add an account first."

        clean = username.strip()
        if clean.startswith("@"):
            clean = clean[1:]

        try:
            entity = await asyncio.wait_for(
                client.get_entity(clean), timeout=_RPC_TIMEOUT
            )
            return entity.id
        except asyncio.TimeoutError:
            return "❌ Timed out while resolving username."
        except Exception as e:
            return f"❌ Could not resolve @{clean}: `{e}`"

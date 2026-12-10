"""
Coaching Group Joining Bot
--------------------------
Students open the bot, pick a coaching group, and get a personal invite link.
A student may be in at most MAX_GROUPS of the configured groups.

How the limit is enforced (three layers):
  1. When the student taps a group, the bot counts how many of the configured
     groups they are already in. At the limit -> no link.
  2. The link is a personal "join request" link. When the student uses it, the
     bot re-checks the limit at that moment and approves/declines. This stops:
       - generating several links at once and joining all of them later
       - forwarding the link to a friend (the link is tied to one user ID)
  3. Backstop: if someone joins a group by any other route (an old public link,
     added by a member...) and is now over the limit, the bot removes them
     from that group.
"""

import asyncio
import json
import logging
import os
import threading
import time
import urllib.request
import weakref
from http.server import BaseHTTPRequestHandler, HTTPServer
from datetime import datetime, timedelta, timezone
from pathlib import Path

from dotenv import load_dotenv
from telegram import (
    ChatMember,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    ReplyKeyboardMarkup,
    Update,
)
from telegram.constants import ChatType, ParseMode
from telegram.error import NetworkError, RetryAfter, TelegramError, TimedOut
from telegram.ext import (
    Application,
    CallbackQueryHandler,
    ChatJoinRequestHandler,
    ChatMemberHandler,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)

BASE_DIR = Path(__file__).resolve().parent
load_dotenv(BASE_DIR / ".env")
# Where groups.json lives (point at a persistent volume in production).
DATA_DIR = Path(os.getenv("DATA_DIR", str(BASE_DIR)))
DATA_DIR.mkdir(parents=True, exist_ok=True)
GROUPS_PATH = DATA_DIR / "groups.json"
if not GROUPS_PATH.exists() and (BASE_DIR / "groups.json").exists():
    GROUPS_PATH.write_text((BASE_DIR / "groups.json").read_text(encoding="utf-8"), encoding="utf-8")

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
MAX_GROUPS = int(os.getenv("MAX_GROUPS", "2"))
LINK_VALID_MINUTES = int(os.getenv("LINK_VALID_MINUTES", "10"))
# Remove people who get in over the limit through some other link.
ENFORCE_ON_JOIN = os.getenv("ENFORCE_ON_JOIN", "true").lower() == "true"
# Telegram user IDs that are never limited (teachers / staff), comma separated.
EXEMPT_USER_IDS = {
    int(x) for x in os.getenv("EXEMPT_USER_IDS", "").replace(" ", "").split(",") if x
}

logging.basicConfig(
    format="%(asctime)s | %(levelname)s | %(message)s", level=logging.INFO
)
logging.getLogger("httpx").setLevel(logging.WARNING)
log = logging.getLogger("joinbot")

MEMBER_STATUSES = {
    ChatMember.OWNER,
    ChatMember.ADMINISTRATOR,
    ChatMember.MEMBER,
}
STAFF_STATUSES = {ChatMember.OWNER, ChatMember.ADMINISTRATOR}


# --------------------------------------------------------------------------- #
# Group configuration
# --------------------------------------------------------------------------- #
# Optional free-database storage (Supabase REST). Set SUPABASE_URL and
# SUPABASE_KEY to keep groups across restarts on hosts with no persistent disk.
SUPABASE_URL = os.getenv("SUPABASE_URL", "").strip().rstrip("/")
SUPABASE_KEY = os.getenv("SUPABASE_KEY", "").strip()
# Or a plain Postgres database (e.g. Neon): set DATABASE_URL to its connection string.
DATABASE_URL = os.getenv("DATABASE_URL", "").strip()
USE_PG = bool(DATABASE_URL)
USE_DB = USE_PG or bool(SUPABASE_URL and SUPABASE_KEY)


def _db_request(method: str, query: str = "", body=None, extra_headers=None):
    req = urllib.request.Request(
        f"{SUPABASE_URL}/rest/v1/bot_state{query}",
        data=None if body is None else json.dumps(body).encode(),
        method=method,
        headers={
            "apikey": SUPABASE_KEY,
            "Authorization": f"Bearer {SUPABASE_KEY}",
            "Content-Type": "application/json",
            **(extra_headers or {}),
        },
    )
    with urllib.request.urlopen(req, timeout=20) as r:
        raw = r.read()
    return json.loads(raw) if raw else None


def _pg_connect():
    import ssl
    from urllib.parse import parse_qs, unquote, urlparse

    import pg8000.dbapi

    u = urlparse(DATABASE_URL)
    sslmode = parse_qs(u.query).get("sslmode", ["require"])[0]
    return pg8000.dbapi.connect(
        user=unquote(u.username or ""),
        password=unquote(u.password or ""),
        host=u.hostname,
        port=u.port or 5432,
        database=(u.path or "/").lstrip("/") or "postgres",
        ssl_context=ssl.create_default_context() if sslmode != "disable" else None,
        timeout=20,
    )


def _pg_load(key: str = "groups") -> dict | None:
    conn = _pg_connect()
    try:
        cur = conn.cursor()
        cur.execute("create table if not exists bot_state "
                    "(key text primary key, value jsonb not null)")
        cur.execute("select value from bot_state where key = %s", (key,))
        row = cur.fetchone()
        conn.commit()
    finally:
        conn.close()
    if not row:
        return None
    return row[0] if isinstance(row[0], dict) else json.loads(row[0])


def _pg_save(data: dict, key: str = "groups") -> None:
    conn = _pg_connect()
    try:
        cur = conn.cursor()
        cur.execute("create table if not exists bot_state "
                    "(key text primary key, value jsonb not null)")
        cur.execute(
            "insert into bot_state (key, value) values (%s, %s::jsonb) "
            "on conflict (key) do update set value = excluded.value",
            (key, json.dumps(data)))
        conn.commit()
    finally:
        conn.close()


def _db_load(key: str = "groups") -> dict | None:
    if USE_PG:
        return _pg_load(key)
    rows = _db_request("GET", f"?key=eq.{key}&select=value")
    return rows[0]["value"] if rows else None


def _db_save(data: dict, key: str = "groups") -> None:
    if USE_PG:
        _pg_save(data, key)
        return
    _db_request("POST", "?on_conflict=key", {"key": key, "value": data},
                {"Prefer": "resolution=merge-duplicates,return=minimal"})


def _local_data() -> dict:
    return json.loads(GROUPS_PATH.read_text(encoding="utf-8"))


def load_groups() -> list[dict]:
    """Read groups.json -> list of {"chat_id": int, "name": str}."""
    if USE_DB:
        data = _db_load()
        if data is None:  # first run: seed the database from groups.json
            data = _local_data()
            _db_save(data)
            log.info("Seeded database with groups from groups.json")
    else:
        data = _local_data()
    groups = []
    for g in data.get("groups", []):
        if not g.get("chat_id"):
            log.warning("Skipping group without chat_id: %s", g)
            continue
        groups.append({"chat_id": int(g["chat_id"]), "name": g.get("name") or ""})
    return groups


GROUPS: list[dict] = load_groups()

# --------------------------------------------------------------------------- #
# Join statistics: students who joined a group *through this bot*
# --------------------------------------------------------------------------- #
JOINS_PATH = DATA_DIR / "joins.json"
IST = timezone(timedelta(hours=5, minutes=30))  # "today" is counted in Indian time


def load_joins() -> dict[str, dict[str, str]]:
    """{ "<chat_id>": { "<user_id>": "<ISO time of first join via the bot>" } }"""
    if USE_DB:
        data = _db_load("joins")
    else:
        data = json.loads(JOINS_PATH.read_text(encoding="utf-8")) if JOINS_PATH.exists() else None
    return data or {}


JOINS: dict[str, dict[str, str]] = load_joins()
_joins_lock = asyncio.Lock()


def _save_joins_sync(data: dict) -> None:
    if USE_DB:
        _db_save(data, "joins")
    else:
        JOINS_PATH.write_text(json.dumps(data), encoding="utf-8")


async def record_join(chat_id: int, user_id: int) -> None:
    """Count a student once per group, then save without blocking the bot."""
    users = JOINS.setdefault(str(chat_id), {})
    if str(user_id) in users:
        return
    users[str(user_id)] = datetime.now(timezone.utc).isoformat()
    async with _joins_lock:
        snapshot = {k: dict(v) for k, v in JOINS.items()}
        try:
            await asyncio.to_thread(_save_joins_sync, snapshot)
        except Exception as e:  # noqa: BLE001
            log.error("Could not save join stats: %s", e)


def stats_text() -> str:
    lines = [f"• <b>{g['name']}</b>: <b>{len(JOINS.get(str(g['chat_id']), {}))}</b>"
             for g in GROUPS]
    total = sum(len(JOINS.get(str(g["chat_id"]), {})) for g in GROUPS)
    return (
        "📊 <b>Joined through this bot</b>\n\n"
        + ("\n".join(lines) or "No groups yet.")
        + f"\n\nTotal: <b>{total}</b>"
    )


def group_by_id(chat_id: int) -> dict | None:
    return next((g for g in GROUPS if g["chat_id"] == chat_id), None)


def link_name_for(user_id: int) -> str:
    # Invite link names are visible only to admins; max 32 chars.
    return f"u{user_id}"


# --------------------------------------------------------------------------- #
# Membership helpers
# --------------------------------------------------------------------------- #
_user_locks: "weakref.WeakValueDictionary[int, asyncio.Lock]" = weakref.WeakValueDictionary()


def user_lock(user_id: int) -> asyncio.Lock:
    """One lock per student. Updates run concurrently, but a single student's
    limit checks are serialized so two simultaneous requests can't both slip
    under the limit."""
    lock = _user_locks.get(user_id)
    if lock is None:
        lock = asyncio.Lock()
        _user_locks[user_id] = lock
    return lock


async def get_member_retry(bot, chat_id: int, user_id: int):
    """get_chat_member that waits out Telegram flood limits / network blips."""
    for attempt in range(4):
        try:
            return await bot.get_chat_member(chat_id, user_id)
        except RetryAfter as e:
            if attempt == 3:
                raise
            delay = e.retry_after.total_seconds() if hasattr(e.retry_after, "total_seconds") \
                else float(e.retry_after)
            log.warning("Flood limit on get_chat_member, waiting %.1fs", delay)
            await asyncio.sleep(delay + 0.5)
        except (TimedOut, NetworkError):
            if attempt == 3:
                raise
            await asyncio.sleep(0.5 * (attempt + 1))


async def is_member(bot, chat_id: int, user_id: int) -> bool:
    try:
        m = await get_member_retry(bot, chat_id, user_id)
    except TelegramError as e:
        log.warning("get_chat_member failed for chat %s: %s", chat_id, e)
        return False
    if m.status in MEMBER_STATUSES:
        return True
    if m.status == ChatMember.RESTRICTED:
        return bool(getattr(m, "is_member", False))
    return False


async def joined_groups(bot, user_id: int) -> list[dict]:
    """All configured groups the user is currently in (checked in parallel)."""
    groups = list(GROUPS)
    results = await asyncio.gather(*(is_member(bot, g["chat_id"], user_id) for g in groups))
    return [g for g, ok in zip(groups, results) if ok]


async def is_staff_anywhere(bot, user_id: int) -> bool:
    if user_id in EXEMPT_USER_IDS:
        return True

    async def staff_in(chat_id: int) -> bool:
        try:
            m = await get_member_retry(bot, chat_id, user_id)
            return m.status in STAFF_STATUSES
        except TelegramError:
            return False

    results = await asyncio.gather(*(staff_in(g["chat_id"]) for g in list(GROUPS)))
    return any(results)


# --------------------------------------------------------------------------- #
# Student-facing handlers
# --------------------------------------------------------------------------- #
def build_menu(joined_ids: set[int]) -> InlineKeyboardMarkup:
    rows = []
    for i, g in enumerate(GROUPS):
        mark = "✅ " if g["chat_id"] in joined_ids else ""
        rows.append([InlineKeyboardButton(f"{mark}{g['name']}", callback_data=f"join:{i}")])
    rows.append([InlineKeyboardButton("🔄 Refresh", callback_data="menu")])
    return InlineKeyboardMarkup(rows)


BTN_GROUPS = "📚 Groups"
BTN_MY = "✅ My Groups"
BTN_ADMIN = "🛠 Admin Panel"
BTN_STATS = "📊 Stats"


def main_keyboard(user_id: int) -> ReplyKeyboardMarkup:
    """Always-visible buttons under the message box."""
    rows = [[BTN_MY, BTN_GROUPS]]
    if user_id in EXEMPT_USER_IDS:
        rows.append([BTN_ADMIN, BTN_STATS])
    return ReplyKeyboardMarkup(rows, resize_keyboard=True, is_persistent=True)


async def menu_text_and_markup(bot, user_id: int):
    joined = await joined_groups(bot, user_id)
    text = (
        "📚 <b>Coaching Groups</b>\n\n"
        f"Joined: <b>{len(joined)}/{MAX_GROUPS}</b> groups\n"
        "Tap a group below to get your <b>personal invite link</b>."
    )
    return text, build_menu({g["chat_id"] for g in joined})


async def start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if update.effective_chat.type != ChatType.PRIVATE:
        return
    if not GROUPS:
        await update.message.reply_text("No groups are configured yet. Please try later.")
        return
    user = update.effective_user
    await update.message.reply_text(
        f"👋 Welcome <b>{user.first_name}</b>!\n"
        f"You can join up to <b>{MAX_GROUPS} groups</b>. Use the buttons below.",
        reply_markup=main_keyboard(user.id),
        parse_mode=ParseMode.HTML,
    )
    await show_menu(update, context)


async def show_menu(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    text, markup = await menu_text_and_markup(context.bot, update.effective_user.id)
    await update.message.reply_text(text, reply_markup=markup, parse_mode=ParseMode.HTML)


async def on_my_groups(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    joined = await joined_groups(context.bot, update.effective_user.id)
    if joined:
        names = "\n".join(f"• <b>{g['name']}</b>" for g in joined)
        text = f"✅ <b>Your groups</b> ({len(joined)}/{MAX_GROUPS}):\n{names}"
    else:
        text = "You haven't joined any group yet. Tap <b>📚 Groups</b> to start."
    await update.message.reply_text(text, parse_mode=ParseMode.HTML)


def admin_panel_content() -> tuple[str, InlineKeyboardMarkup | None]:
    names = "\n".join(f"• {g['name']} (<code>{g['chat_id']}</code>)" for g in GROUPS) or "—"
    text = (
        f"🛠 <b>Admin Panel</b>\n\n<b>Groups ({len(GROUPS)}):</b>\n{names}\n\n"
        f"Limit: <b>{MAX_GROUPS}</b> · Link validity: <b>{LINK_VALID_MINUTES} min</b>\n\n"
        "/resetlinks — disable every group's old main link\n\n"
        "➕ Add the bot as admin in a new group to register it."
    )
    if GROUPS:
        text += "\n\n🗑 Tap a button below to remove a group from the bot."
    rows = [[InlineKeyboardButton(f"🗑 Remove {g['name']}", callback_data=f"rm:{g['chat_id']}")]
            for g in GROUPS]
    return text, InlineKeyboardMarkup(rows) if rows else None


async def on_stats(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if update.effective_user.id not in EXEMPT_USER_IDS:
        return
    await update.message.reply_text(stats_text(), parse_mode=ParseMode.HTML)


async def on_admin_panel(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if update.effective_user.id not in EXEMPT_USER_IDS:
        return
    text, markup = admin_panel_content()
    await update.message.reply_text(text, reply_markup=markup, parse_mode=ParseMode.HTML)


async def on_admin_button(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Remove-group buttons (admin only): rm:<chat_id> asks, rmy:<chat_id> confirms."""
    query = update.callback_query
    if query.from_user.id not in EXEMPT_USER_IDS:
        await query.answer("Admins only.", show_alert=True)
        return
    action, _, raw = query.data.partition(":")
    group = group_by_id(int(raw)) if raw.lstrip("-").isdigit() else None
    if group is None:
        await query.answer("Already removed.")
        text, markup = admin_panel_content()
        try:
            await query.edit_message_text(text, reply_markup=markup, parse_mode=ParseMode.HTML)
        except TelegramError:
            pass
        return
    if action == "rm":
        await query.answer()
        await query.edit_message_text(
            f"Remove <b>{group['name']}</b> from the bot's list?",
            parse_mode=ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup([[
                InlineKeyboardButton("✅ Yes, remove", callback_data=f"rmy:{group['chat_id']}"),
                InlineKeyboardButton("✖ Cancel", callback_data="rmc"),
            ]]))
        return
    GROUPS.remove(group)
    save_groups()
    log.info("Admin %s removed group %s (%s)", query.from_user.id, group["name"], group["chat_id"])
    await query.answer("Removed")
    text, markup = admin_panel_content()
    await query.edit_message_text(f"🗑 Removed <b>{group['name']}</b>.\n\n{text}",
                                  reply_markup=markup, parse_mode=ParseMode.HTML)


async def on_admin_cancel(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    if query.from_user.id not in EXEMPT_USER_IDS:
        await query.answer()
        return
    await query.answer("Cancelled")
    text, markup = admin_panel_content()
    await query.edit_message_text(text, reply_markup=markup, parse_mode=ParseMode.HTML)


async def on_button(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    user = query.from_user
    bot = context.bot

    if query.data == "menu":
        await query.answer("Refreshed")
        text, markup = await menu_text_and_markup(bot, user.id)
        try:
            await query.edit_message_text(text, reply_markup=markup, parse_mode=ParseMode.HTML)
        except TelegramError:
            pass  # "message is not modified"
        return

    try:
        idx = int(query.data.split(":", 1)[1])
        group = GROUPS[idx]
    except (ValueError, IndexError):
        await query.answer("This menu is outdated. Send /start again.", show_alert=True)
        return

    async with user_lock(user.id):
        await issue_link(query, context, user, group)


async def issue_link(query, context, user, group) -> None:
    bot = context.bot
    joined = await joined_groups(bot, user.id)
    joined_ids = {g["chat_id"] for g in joined}

    if group["chat_id"] in joined_ids:
        await query.answer()
        await query.message.reply_text(f"✅ You are already in <b>{group['name']}</b>.",
                                       parse_mode=ParseMode.HTML)
        return

    if len(joined) >= MAX_GROUPS and not await is_staff_anywhere(bot, user.id):
        names = "\n".join(f"• {g['name']}" for g in joined)
        await query.answer()
        await query.message.reply_text(
            f"❌ <b>Limit reached</b> ({len(joined)}/{MAX_GROUPS}). You are in:\n"
            f"{names}\n\nLeave one first to join <b>{group['name']}</b>.",
            parse_mode=ParseMode.HTML,
        )
        return

    # Revoke this user's previous link for the same group, if any.
    links: dict = context.user_data.setdefault("links", {})
    old = links.pop(group["chat_id"], None)
    if old:
        try:
            await bot.revoke_chat_invite_link(group["chat_id"], old)
        except TelegramError:
            pass

    try:
        invite = await bot.create_chat_invite_link(
            chat_id=group["chat_id"],
            name=link_name_for(user.id),
            expire_date=datetime.now(timezone.utc) + timedelta(minutes=LINK_VALID_MINUTES),
            creates_join_request=True,
        )
    except TelegramError as e:
        log.error("Could not create link for %s: %s", group["name"], e)
        await query.answer()
        await query.message.reply_text(
            "⚠️ Sorry, I couldn't create a link for this group right now. "
            "Please contact the admin."
        )
        return

    links[group["chat_id"]] = invite.invite_link
    log.info("Link created: user=%s group=%s", user.id, group["name"])
    await query.answer()
    await query.message.reply_text(
        f"🔗 <b>Your link for {group['name']}</b>\n\n"
        f"{invite.invite_link}\n\n"
        f"⏳ Valid for <b>{LINK_VALID_MINUTES} minutes</b>\n"
        "👤 Works <b>only for you</b> — tap it, then press <b>Request to Join</b>.",
        parse_mode=ParseMode.HTML,
        disable_web_page_preview=True,
    )


async def on_join_request(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    async with user_lock(update.chat_join_request.from_user.id):
        await handle_join_request(update, context)


async def handle_join_request(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    req = update.chat_join_request
    user = req.from_user
    group = group_by_id(req.chat.id)
    bot = context.bot

    if group is None:
        return  # not one of our groups; leave it alone

    async def tell_user(text: str) -> None:
        try:
            await bot.send_message(req.user_chat_id, text, parse_mode=ParseMode.HTML)
        except TelegramError:
            pass

    async def revoke() -> None:
        if req.invite_link:
            try:
                await bot.revoke_chat_invite_link(req.chat.id, req.invite_link.invite_link)
            except TelegramError:
                pass

    # 1. Link must be the one issued to this exact user.
    if req.invite_link is None or req.invite_link.name != link_name_for(user.id):
        if req.invite_link and (req.invite_link.name or "").startswith("u"):
            # One of our links, but used by someone else (forwarded).
            await req.decline()
            await tell_user(
                "❌ This link was made for <b>someone else</b>. "
                "Get your own from the bot with /start."
            )
            log.info("Declined forwarded link: user=%s group=%s", user.id, group["name"])
        # Join requests via other admin-made links are left for human admins.
        return

    # 2. Re-check the limit now (they may have joined elsewhere meanwhile).
    others = [g for g in await joined_groups(bot, user.id) if g["chat_id"] != req.chat.id]
    if len(others) >= MAX_GROUPS and not await is_staff_anywhere(bot, user.id):
        await req.decline()
        await revoke()
        await tell_user(
            f"❌ <b>{group['name']}</b> — request declined. "
            f"You are already in {len(others)} groups (limit {MAX_GROUPS})."
        )
        log.info("Declined over-limit: user=%s group=%s", user.id, group["name"])
        return

    await req.approve()
    await record_join(req.chat.id, user.id)
    await revoke()
    context.user_data.get("links", {}).pop(req.chat.id, None)
    await tell_user(f"🎉 You are now in <b>{group['name']}</b>. Welcome!")
    log.info("Approved: user=%s group=%s", user.id, group["name"])


async def on_member_update(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Backstop: remove anyone who got in over the limit through another route."""
    if not ENFORCE_ON_JOIN:
        return
    cm = update.chat_member
    group = group_by_id(cm.chat.id)
    if group is None:
        return

    was_in = cm.old_chat_member.status in MEMBER_STATUSES or (
        cm.old_chat_member.status == ChatMember.RESTRICTED
        and getattr(cm.old_chat_member, "is_member", False)
    )
    now_in = cm.new_chat_member.status == ChatMember.MEMBER or (
        cm.new_chat_member.status == ChatMember.RESTRICTED
        and getattr(cm.new_chat_member, "is_member", False)
    )
    user = cm.new_chat_member.user
    if was_in or not now_in or user.is_bot:
        return

    bot = context.bot
    async with user_lock(user.id):
        joined = await joined_groups(bot, user.id)
        if len(joined) <= MAX_GROUPS or await is_staff_anywhere(bot, user.id):
            return
        await remove_over_limit(bot, cm, user, group)


async def remove_over_limit(bot, cm, user, group) -> None:
    try:
        await bot.ban_chat_member(cm.chat.id, user.id)
        await bot.unban_chat_member(cm.chat.id, user.id, only_if_banned=True)  # kick, not ban
        log.info("Removed over-limit member: user=%s group=%s", user.id, group["name"])
        await bot.send_message(
            user.id,
            f"❌ Removed from <b>{group['name']}</b> — max <b>{MAX_GROUPS} groups</b> "
            "per student. Tap <b>✅ My Groups</b> to see yours.",
            parse_mode=ParseMode.HTML,
        )
    except TelegramError as e:
        log.warning("Could not remove/notify user %s: %s", user.id, e)


# --------------------------------------------------------------------------- #
# Setup helpers
# --------------------------------------------------------------------------- #
def save_groups() -> None:
    data = {"groups": [{"name": g["name"], "chat_id": g["chat_id"]} for g in GROUPS]}
    if USE_DB:
        try:
            _db_save(data)
        except Exception as e:  # noqa: BLE001
            log.error("Could not save groups to database: %s", e)
    GROUPS_PATH.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n",
                           encoding="utf-8")


async def on_bot_added(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """When an exempt admin makes the bot admin in a group, register that group."""
    m = update.my_chat_member
    if m.chat.type not in (ChatType.GROUP, ChatType.SUPERGROUP, ChatType.CHANNEL):
        return
    status = m.new_chat_member.status
    log.info("Bot status in “%s” (chat_id=%s) is now: %s (changed by %s)",
             m.chat.title, m.chat.id, status, m.from_user.id)

    existing = group_by_id(m.chat.id)
    if existing and status in (ChatMember.LEFT, ChatMember.BANNED):
        GROUPS.remove(existing)
        save_groups()
        log.info("Bot removed from %s (%s) -> unregistered", existing["name"], m.chat.id)
        for admin_id in EXEMPT_USER_IDS:
            try:
                await context.bot.send_message(
                    admin_id, f"🗑 Bot was removed from <b>{existing['name']}</b> — "
                    "it is no longer in the bot's list.", parse_mode=ParseMode.HTML)
            except TelegramError:
                pass
        return

    if status != ChatMember.ADMINISTRATOR or m.from_user.id not in EXEMPT_USER_IDS:
        return
    if existing:
        return
    GROUPS.append({"chat_id": m.chat.id, "name": m.chat.title or str(m.chat.id)})
    save_groups()
    log.info("Registered new group: %s (%s)", m.chat.title, m.chat.id)
    try:
        await context.bot.send_message(
            m.from_user.id, f"✅ Group <b>{m.chat.title}</b> added to the bot's list.",
            parse_mode=ParseMode.HTML)
    except TelegramError:
        pass


async def reset_links(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """/resetlinks (admin only, in private chat): kill every group's main invite link."""
    if update.effective_user.id not in EXEMPT_USER_IDS:
        return
    lines = []
    for g in GROUPS:
        try:
            await context.bot.export_chat_invite_link(g["chat_id"])  # replaces primary link
            lines.append(f"✅ {g['name']}: old main link disabled")
        except TelegramError as e:
            lines.append(f"❌ {g['name']}: {e}")
    lines.append("\nExtra links you created by hand (if any) must be revoked in "
                 "Group → Edit → Invite Links.")
    await update.message.reply_text("\n".join(lines))


async def post_init(app: Application) -> None:
    """Check every configured group at startup and fill in missing names."""
    me = await app.bot.get_me()
    log.info("Running as @%s — %d group(s) configured", me.username, len(GROUPS))
    for g in GROUPS:
        try:
            chat = await app.bot.get_chat(g["chat_id"])
            if not g["name"]:
                g["name"] = chat.title
            m = await app.bot.get_chat_member(g["chat_id"], me.id)
            ok = m.status == ChatMember.ADMINISTRATOR and getattr(m, "can_invite_users", False)
            can_ban = getattr(m, "can_restrict_members", False)
            log.info("  %s %s (%s)%s", "✓" if ok else "✗", g["name"], g["chat_id"],
                     "" if ok else "  <-- bot must be ADMIN with 'Invite users via link' (channels: 'Add Subscribers')")
            if ok and ENFORCE_ON_JOIN and not can_ban:
                log.warning("    also give the bot 'Ban users' permission here so it can "
                            "remove over-limit members")
        except TelegramError as e:
            g["name"] = g["name"] or str(g["chat_id"])
            log.error("  ✗ %s: cannot access chat (%s)", g["chat_id"], e)


# ---------------------------------------------------------------------------
# Render free-tier keep-alive: tiny HTTP server + self-ping every few minutes.
# Render sleeps a free web service after 15 min without inbound HTTP traffic.
# Pinging our own public URL goes through Render's proxy, which counts as traffic.
# ---------------------------------------------------------------------------
PING_INTERVAL_SECONDS = int(os.getenv("PING_INTERVAL_SECONDS", "600"))  # 10 min


class _HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/plain")
        self.end_headers()
        self.wfile.write(b"ok")

    do_HEAD = do_GET

    def log_message(self, *args):  # keep logs quiet
        pass


def _serve_health(port: int) -> None:
    HTTPServer(("0.0.0.0", port), _HealthHandler).serve_forever()


def _self_ping(url: str) -> None:
    while True:
        time.sleep(PING_INTERVAL_SECONDS)
        try:
            urllib.request.urlopen(url, timeout=30).read()
            log.info("keep-alive ping ok")
        except Exception as e:  # noqa: BLE001
            log.warning("keep-alive ping failed: %s", e)


def start_keepalive() -> None:
    port = os.getenv("PORT")  # Render sets this for web services
    if not port:
        return  # local run: no server needed
    threading.Thread(target=_serve_health, args=(int(port),), daemon=True).start()
    url = os.getenv("RENDER_EXTERNAL_URL") or os.getenv("KEEPALIVE_URL")
    if url:
        threading.Thread(target=_self_ping, args=(url,), daemon=True).start()
    else:
        log.warning("RENDER_EXTERNAL_URL/KEEPALIVE_URL not set; self-ping disabled")


def main() -> None:
    if not BOT_TOKEN:
        raise SystemExit("BOT_TOKEN missing. Put it in .env (see .env.example).")

    start_keepalive()
    app = (Application.builder().token(BOT_TOKEN).post_init(post_init)
           .concurrent_updates(True).build())
    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("resetlinks", reset_links))
    priv = filters.ChatType.PRIVATE
    app.add_handler(MessageHandler(priv & filters.Text([BTN_GROUPS]), show_menu))
    app.add_handler(MessageHandler(priv & filters.Text([BTN_MY]), on_my_groups))
    app.add_handler(MessageHandler(priv & filters.Text([BTN_ADMIN]), on_admin_panel))
    app.add_handler(MessageHandler(priv & filters.Text([BTN_STATS]), on_stats))
    app.add_handler(CommandHandler("stats", on_stats, filters=priv))
    app.add_handler(CallbackQueryHandler(on_admin_button, pattern=r"^rmy?:"))
    app.add_handler(CallbackQueryHandler(on_admin_cancel, pattern=r"^rmc$"))
    app.add_handler(CallbackQueryHandler(on_button))
    app.add_handler(ChatJoinRequestHandler(on_join_request))
    app.add_handler(ChatMemberHandler(on_member_update, ChatMemberHandler.CHAT_MEMBER))
    app.add_handler(ChatMemberHandler(on_bot_added, ChatMemberHandler.MY_CHAT_MEMBER))

    # Updates run concurrently so one slow student doesn't block everyone.
    # Per-student locks (user_lock) keep each student's limit checks atomic.
    app.run_polling(allowed_updates=Update.ALL_TYPES)


if __name__ == "__main__":
    main()

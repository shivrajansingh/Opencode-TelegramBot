"""Private, durable follow-up delivery for the configured local server."""
from __future__ import annotations

import asyncio
import json
import logging
import re
from collections import defaultdict
from contextlib import closing

import config
from opencode_client.client import _assistant_text
from telegram_bot import database

log = logging.getLogger(__name__)
INTERVAL = 10


def output(m):
    if m.get("type") == "idle" and m.get("outcome") in ("failed", "interrupted"):
        return "Run " + m["outcome"] + ". Check Kitty for details."
    return "\n".join(_assistant_text(m)).strip()


def incomplete(m):
    return (m.get("type") == "assistant" and not m.get("finish")
            and not m.get("error") and not (m.get("time") or {}).get("completed"))


class Watches:
    def __init__(self, bot, client):
        self.bot = bot
        self.client = client
        self.owner = config.ADMIN_USER_ID
        self.base = client.base_url.rstrip("/")
        self.locks = defaultdict(asyncio.Lock)
        self.wake = asyncio.Event()
        self.slots = asyncio.Semaphore(4)

    def query(self, sql, *args):
        with closing(database._connect()) as db, db:
            return db.execute(sql, (self.owner, self.base, *args)).fetchall()

    def rows(self):
        return self.query("SELECT * FROM session_watches WHERE owner=? AND base=? AND enabled=1")

    def get(self, sid):
        rows = self.query("SELECT * FROM session_watches WHERE owner=? AND base=? AND sid=?", sid)
        return rows[0] if rows else None

    def current(self):
        user = database.get_user_by_telegram_id(self.owner)
        if user is None:
            return None
        row = database.get_opencode_session(user["id"])
        server = database.get_user_server(self.owner)
        if not row or not server or server["base_url"].rstrip("/") != self.base:
            return None
        if row["server_id"] not in (None, server["id"]):
            return None
        return row["session_id"]

    async def subscribe(self, sid, explicit=False):
        async with self.locks[sid]:
            row = self.get(sid)
            if row and (row["enabled"] or not explicit):
                return bool(row["enabled"])
            session = await self.client.get_session(sid)
            project = str((session.get("location") or {}).get("directory")
                          or session.get("directory") or "").rstrip("/").split("/")[-1]
            title = str(session.get("title") or sid).replace("\n", " ")[:100]
            label = f"{project[:60]} · {title}" if project else title
            head, _ = await self.client.watch_page(sid)
            # If the last message is still streaming, include it once committed.
            if head and incomplete(head[0]):
                head = head[1:]
            anchor = head[0]["id"] if head else ""
            self.query("INSERT OR REPLACE INTO session_watches(owner,base,sid,title,anchor) "
                       "VALUES (?,?,?,?,?)", sid, label, anchor)
            self.wake.set()
            return True

    async def unwatch(self, sid):
        async with self.locks[sid]:
            self.query("INSERT OR REPLACE INTO session_watches(owner,base,sid,enabled) "
                       "VALUES (?,?,?,0)", sid)

    def record_direct(self, sid, ids):
        row = self.get(sid)
        if row and row["enabled"] and ids:
            skip = set(json.loads(row["direct_ids"]))
            skip.update(ids)
            self.query("UPDATE session_watches SET direct_ids=?4 WHERE owner=?1 AND base=?2 AND sid=?3",
                       sid, json.dumps(sorted(skip)))

    async def newer(self, sid, anchor):
        pending, cursors = [], set()
        cursor = None
        while True:
            batch, cursor = await self.client.watch_page(sid, cursor)
            for m in batch:
                if m["id"] == anchor:
                    return pending[::-1]
                pending.append(m)
            if not cursor:
                return None if anchor else pending[::-1]
            if cursor in cursors:
                raise ValueError("Repeated OpenCode pagination cursor")
            cursors.add(cursor)

    async def send(self, row, text, offset=0):
        for i in range(offset, len(text), 1850):
            await self.bot.send_message(chat_id=self.owner,
                text=f"OpenCode · {row['title']} · {row['sid'][-6:]}\n\n{text[i:i+1850]}",
                disable_web_page_preview=True)
            if i + 1850 < len(text):
                self.query("UPDATE session_watches SET offset_chars=?4 WHERE owner=?1 AND base=?2 AND sid=?3",
                           row["sid"], i + 1850)

    async def scan(self, sid):
        if self.locks[sid].locked():
            return 0
        async with self.locks[sid], self.slots:
            row = self.get(sid)
            if not row or not row["enabled"]:
                return 0
            updates = await self.newer(sid, row["anchor"])
            if updates is None:
                await self.bot.send_message(chat_id=self.owner,
                    text=f"Watch paused for {sid}. History changed. Use /watch {sid} to resume from now.")
                self.query("UPDATE session_watches SET enabled=0 WHERE owner=? AND base=? AND sid=?", sid)
                return 0
            skip = set(json.loads(row["direct_ids"]))
            count = 0
            for i, msg in enumerate(updates):
                mid = msg["id"]
                if mid not in skip and i == len(updates)-1 and incomplete(msg):
                    break
                text = output(msg)
                if text and mid not in skip:
                    await self.send(row, text, row["offset_chars"] if i == 0 else 0)
                    count += 1
                skip.discard(mid)
                self.query("UPDATE session_watches SET anchor=?4,direct_ids=?5,offset_chars=0 "
                           "WHERE owner=?1 AND base=?2 AND sid=?3", sid, mid, json.dumps(sorted(skip)))
            return count

    async def refresh(self):
        async def one(sid):
            try:
                return await self.scan(sid)
            except Exception:
                log.exception("Watch delivery deferred for %s", sid)
                return None
        results = await asyncio.gather(*(one(r["sid"]) for r in self.rows()))
        return sum(n or 0 for n in results), results.count(None)

    async def run(self):
        initial = True
        while True:
            self.wake.clear()
            try:
                if initial:
                    sid = self.current()
                    if sid:
                        await self.subscribe(sid)
                    initial = False
            except Exception:
                log.exception("Could not initialize current session watch")
            try:
                await self.refresh()
            except Exception:
                log.exception("Could not read session watches")
            try:
                await asyncio.wait_for(self.wake.wait(), INTERVAL)
            except asyncio.TimeoutError:
                pass


async def auto(context, telegram_id, client, sid):
    data = getattr(context, "bot_data", None) or {}
    watches = data.get("watches")
    if not watches or telegram_id != watches.owner or client is not watches.client:
        return None
    try:
        if await watches.subscribe(sid):
            return watches
    except Exception:
        log.exception("Could not watch selected session")
        await context.bot.send_message(chat_id=telegram_id,
            text="Could not subscribe to follow-ups. Try /watch again.")
    return None


async def command(update, context):
    w = context.bot_data["watches"]
    if not context.bot_data["inbox"].private(update):
        return
    msg = update.effective_message
    action = msg.text.split()[0].split("@")[0].lower()
    if action == "/watchlist":
        rows = w.rows()
        if not rows:
            await msg.reply_text("No watches. Use /watch in the selected session.")
        for row in rows:
            await msg.reply_text(f"{row['title']}\n{row['sid']}\n/unwatch {row['sid']}")
        return
    if action == "/catchup" and not context.args:
        count, errors = await w.refresh()
        await msg.reply_text(f"Delivered {count} updates. {errors} watches deferred.")
        return
    if action == "/catchup" and context.args != ["last"]:
        await msg.reply_text("Use /catchup or /catchup last.")
        return
    sid = context.args[0] if context.args and action != "/catchup" else w.current()
    if not sid or not re.fullmatch(r"ses_[a-zA-Z0-9_-]+", sid):
        await msg.reply_text("Select a local session with /session or supply a session ID.")
        return
    try:
        if action == "/catchup":
            batch, _ = await w.client.watch_page(sid, limit=200)
            latest = next((output(m) for m in batch if not incomplete(m) and output(m)), "")
            if not latest:
                await msg.reply_text("No completed assistant text in the latest 200 messages.")
            for i in range(0, len(latest), 1850):
                await msg.reply_text("Replay · " + sid[-6:] + "\n" + latest[i:i+1850],
                                     disable_web_page_preview=True)
        elif action == "/unwatch":
            await w.unwatch(sid)
            await msg.reply_text(f"Unwatched {sid}. Permission and question cards remain on.")
        else:
            await w.subscribe(sid, explicit=True)
            await msg.reply_text(f"Watching {sid}. Use /catchup last to replay the latest response.")
    except Exception:
        log.exception("Session watch command failed")
        await msg.reply_text("Could not access that session. Check the ID and OpenCode connection.")

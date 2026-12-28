"""Private, request-scoped Telegram cards for the default OpenCode server."""
from __future__ import annotations

import asyncio
import logging
import secrets
from dataclasses import dataclass, field

from telegram import InlineKeyboardButton as Button, InlineKeyboardMarkup as Keyboard

import config
from telegram_bot import database, handlers

log = logging.getLogger(__name__)
PREFIX = "OpenCode inbox · "


@dataclass
class Card:
    kind: str
    sid: str
    rid: str
    item: dict
    title: str
    nonce: str = field(default_factory=lambda: secrets.token_hex(8))
    directory: str = ""
    mid: int = 0
    index: int = 0
    answers: dict = field(default_factory=dict)
    selected: set = field(default_factory=set)

    @property
    def key(self):
        return self.kind, self.sid, self.rid

    @property
    def fields(self):
        return self.item.get("fields", [])

    def render(self):
        def button(label, action):
            return Button(label[:60], callback_data=f"ki:{self.nonce}:{self.index}:{action}")

        text = f"{PREFIX}{self.title}\n{self.sid}\n"
        rows = []
        if self.kind == "permission":
            details = "\n".join(map(str, self.item.get("resources") or []))
            text += f"Permission · {self.item.get('action', '')}\n{details}"
            if details and self.item.get("action") and len(text) <= 1900:
                rows.append([button("Allow once", "once"), button("Reject", "reject")])
            else:
                text = text[:1750] + "\nCheck full details in Kitty before approving."
                rows.append([button("Reject", "reject")])
        else:
            f = self.fields[self.index]
            text += f"Question {self.index+1}/{len(self.fields)} · {f.get('title', '')}\n{f.get('description', '')}"
            options = f.get("options") or []
            for i, opt in enumerate(options[:40]):
                label = str(opt.get("label") or opt.get("value") or i+1)
                text += f"\n{i+1}. {label} {opt.get('description') or ''}"
                rows.append([button(("✓ " if i in self.selected else "") + f"{i+1}. {label}", str(i))])
            if f.get("type") == "multiselect":
                rows.append([button("Submit selected", "done")])
            if not options or f.get("custom", True):
                text += "\nUse Telegram Reply on this card for a typed answer."
            rows.append([button("Skip form", "skip")])
            if len(text) > 1900 or len(options) > 40:
                text = text[:1750] + "\nLarge form — review in Kitty."
                rows = []
        return dict(text=text, reply_markup=Keyboard(rows) if rows else None,
                    disable_web_page_preview=True)


EVENTS = {
    "permission.v2.asked", "permission.asked", "permission.v2.replied",
    "permission.replied", "form.created", "form.replied", "form.cancelled",
    "question.asked", "question.v2.asked",
}


class Inbox:
    def __init__(self, bot, client):
        self.bot, self.client = bot, client
        self.owner = config.ADMIN_USER_ID
        self.cards = {}
        self.lock = asyncio.Lock()

    def private(self, update):
        return (update.effective_user.id == self.owner
                and update.effective_chat.id == self.owner
                and update.effective_chat.type == "private")

    async def close(self, card, status):
        self.cards.pop(card.key, None)
        try:
            await self.bot.edit_message_text(chat_id=self.owner, message_id=card.mid,
                                             text=f"{PREFIX}{card.title}\n{card.sid}\n{status}")
        except Exception:
            log.warning("Unable to retire a Telegram card")

    async def publish(self, kind, item, directory=""):
        sid, rid = item.get("sessionID"), item.get("id")
        if not sid or not rid or (kind, sid, rid) in self.cards:
            return
        if kind == "form" and not handlers._form_to_question_request(item):
            return
        row = database.get_user_by_session_id(sid)
        if row is not None and int(row["telegram_id"]) != self.owner:
            return
        try:
            session = await self.client.get_session(sid)
            title = str(session.get("title") or "Kitty")[:100]
            directory = self.location(session) or directory
            project = directory.rstrip("/").split("/")[-1]
            title = f"{project[:60]} · {title}" if project else title
        except Exception:
            title = "Kitty"
        card = Card(kind, sid, rid, item, title, directory=directory)
        msg = await self.bot.send_message(chat_id=self.owner, **card.render())
        card.mid = msg.message_id
        self.cards[card.key] = card

    async def event(self, event):
        kind = "permission" if event["type"].startswith("permission") else "form"
        data = event.get("data") or event.get("properties") or {}
        item = data.get(kind) if isinstance(data.get(kind), dict) else data
        sid = item.get("sessionID") or data.get("sessionID")
        if not sid:
            return False
        row = database.get_user_by_session_id(sid)
        if row is not None and int(row["telegram_id"]) != self.owner:
            return False
        async with self.lock:
            if event["type"].endswith((".created", ".asked")):
                if kind == "form" and "questions" in item:
                    fields = [dict(q, title=q.get("header"), description=q.get("question"),
                                   type="multiselect" if q.get("multiple") else "string")
                              for q in item["questions"]]
                    item = dict(item, fields=fields)
                await self.publish(kind, dict(item, sessionID=sid), self.location(event))
            else:
                rid = data.get("formID") or data.get("requestID") or item.get("id")
                card = self.cards.get((kind, sid, rid))
                if card:
                    await self.close(card, "No longer pending")
        return True

    @staticmethod
    def location(session):
        loc = session.get("location") or {}
        return str(loc.get("directory") or session.get("directory") or "")

    async def refresh(self):
        # Resolve active sessions even when they are outside the bot's workdir.
        # Avoid scanning every historical project (which can load project plugins).
        errors = 0
        try:
            active = await asyncio.wait_for(self.client.get_session_status(), 5)
        except Exception:
            log.warning("Cannot list active Kitty sessions", exc_info=True)
            active = {}
            errors += 1
        async with self.lock:
            known = {c.sid: c.directory for c in self.cards.values() if c.directory}
            prior = set(self.cards)
        dirs = set(known.values())
        for sid in active:
            if sid in known:
                continue
            try:
                session = await asyncio.wait_for(self.client.get_session(sid), 5)
                directory = self.location(session)
                if directory:
                    dirs.add(directory)
            except Exception:
                errors += 1
                log.warning("Cannot resolve active session directory", exc_info=True)
        for kind, fetch in (("permission", self.client.list_permissions),
                            ("form", self.client.list_forms)):
            live, checked = {}, set()
            for directory in ["", *sorted(dirs)]:
                try:
                    kwargs = {"directory": directory} if directory else {"unscoped": True}
                    items = await asyncio.wait_for(fetch(**kwargs), 8)
                    for x in items:
                        key = (kind, x["sessionID"], x["id"])
                        live[key] = (x, directory)
                    checked.add(directory)
                except Exception:
                    log.exception("Unable to list pending %s requests", kind)
                    errors += 1
            if live:
                log.info("Kitty inbox: %d pending %s across %d locations", len(live), kind, len(checked))
            async with self.lock:
                for card in list(self.cards.values()):
                    if (card.kind == kind and card.key in prior and card.key not in live
                            and card.directory in checked and (card.directory or card.sid not in active)):
                        await self.close(card, "No longer pending")
                for key, (item, directory) in live.items():
                    if key in prior:
                        continue
                    try:
                        await self.publish(kind, item, directory)
                    except Exception:
                        log.exception("Could not display pending %s", kind)
                        errors += 1
        self.last_scan = f"{len(active)} active sessions, {len(dirs)} project directories"
        return errors

    async def act(self, mid, action, *, token=None, text=None):
        async with self.lock:
            card = next((c for c in self.cards.values() if c.mid == mid), None)
            if not card or (token is not None and token != f"{card.nonce}:{card.index}"):
                return "Expired card. Use /waiting."
            try:
                if card.kind == "permission":
                    if action not in ("once", "reject") or token is None:
                        return "Use the permission buttons."
                    await self.client.reply_permission(card.rid, action, session_id=card.sid)
                elif action == "skip" and token is not None:
                    await self.client.cancel_form(card.rid, session_id=card.sid)
                else:
                    f = card.fields[card.index]
                    opts = f.get("options") or []
                    multi = f.get("type") == "multiselect"
                    def value(i):
                        return opts[i].get("value", opts[i].get("label"))
                    if text is not None:
                        if opts and not f.get("custom", True):
                            return "Choose one of the buttons."
                        answer = [text] if multi else text
                    elif action == "done" and multi:
                        if not card.selected:
                            return "Select at least one option."
                        answer = [value(i) for i in sorted(card.selected)]
                    elif action.isdigit() and int(action) < len(opts):
                        i = int(action)
                        if multi:
                            card.selected.symmetric_difference_update({i})
                            await self.edit(card)
                            return ""
                        answer = value(i)
                    else:
                        return "Invalid selection."
                    answers = {**card.answers, f.get("key") or f"q{card.index}": answer}
                    if card.index + 1 < len(card.fields):
                        # A distinct message prevents delayed text replies answering the next field.
                        nxt = Card(*card.key, card.item, card.title, directory=card.directory, index=card.index+1, answers=answers)
                        msg = await self.bot.send_message(chat_id=self.owner, **nxt.render())
                        nxt.mid = msg.message_id
                        await self.close(card, "Answer saved for this form")
                        self.cards[nxt.key] = nxt
                        return ""
                    await self.client.reply_form(card.rid, answers, session_id=card.sid)
                await self.close(card, "Skipped" if action == "skip" else "Submitted · " + (action if card.kind == "permission" else "answered"))
                return ""
            except Exception:
                log.exception("Could not confirm OpenCode request")
                return "Could not confirm. Check /waiting before retrying."

    async def reissue(self):
        # Replace even deleted messages. Old callback tokens and quoted IDs expire.
        async with self.lock:
            for card in list(self.cards.values()):
                old_mid = card.mid
                msg = await self.bot.send_message(chat_id=self.owner, **card.render())
                card.mid = msg.message_id
                try:
                    await self.bot.edit_message_text(chat_id=self.owner, message_id=old_mid,
                                                     text=PREFIX + "See the newer card.")
                except Exception:
                    log.debug("Old card unavailable")

    async def edit(self, card):
        await self.bot.edit_message_text(chat_id=self.owner, message_id=card.mid, **card.render())


async def callback(update, context):
    q = update.callback_query
    box = context.bot_data["inbox"]
    if not box.private(update):
        await q.answer("Private admin chat only.", show_alert=True)
        return
    await q.answer()
    _, nonce, index, action = q.data.split(":", 3)
    note = await box.act(q.message.message_id, action, token=f"{nonce}:{index}")
    if note:
        await q.message.reply_text(note)


async def waiting(update, context):
    box = context.bot_data["inbox"]
    if not box.private(update):
        return
    errors = await box.refresh()
    await update.effective_message.reply_text(
        f"{len(box.cards)} pending · {box.last_scan}."
        + (" Some requests could not be checked." if errors else ""))
    await box.reissue()

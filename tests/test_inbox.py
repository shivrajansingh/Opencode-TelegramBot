import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from telegram_bot import inbox
from opencode_client.client import OpenCodeClient, OpenCodeError


def form(sid, rid="form1"):
    return {"sessionID": sid, "id": rid, "fields": [
        {"key": "db", "title": "Database", "options": [
            {"value": "pg", "label": "Postgres"}, {"value": "lite", "label": "SQLite"}]}]}


@pytest.fixture
def box(monkeypatch):
    monkeypatch.setattr(inbox.database, "get_user_by_session_id", lambda sid: None)
    bot = AsyncMock()
    bot.send_message.side_effect = [SimpleNamespace(message_id=i) for i in range(1, 10)]
    client = AsyncMock()
    client.get_session.return_value = {"title": "Test", "directory": "/tmp/repo"}
    client.get_session_status.return_value = {}
    client.list_forms.return_value = []
    client.list_permissions.return_value = []
    return inbox.Inbox(bot, client)


@pytest.mark.asyncio
async def test_two_sessions_out_of_order_and_dedup(box):
    box.client.list_forms.return_value = [form("A"), form("B")]
    await box.refresh()
    await box.event({"type": "form.created", "data": {"form": form("B")}})
    assert box.bot.send_message.await_count == 2
    a, b = box.cards.values()
    assert await box.act(b.mid, "0", token=f"{a.nonce}:0")
    assert not await box.act(b.mid, "0", token=f"{b.nonce}:0")
    box.client.reply_form.assert_awaited_once_with("form1", {"db": "pg"}, session_id="B")
    await box.act(a.mid, "text", text="other")
    box.client.reply_form.assert_awaited_with("form1", {"db": "other"}, session_id="A")
    assert await box.act(b.mid, "text", text="late")
    assert box.client.reply_form.await_count == 2


@pytest.mark.asyncio
async def test_permission_double_tap_and_private_guard(box):
    box.client.list_permissions.return_value = [
        {"id": "p", "sessionID": "B", "action": "read", "resources": ["file"]}]
    await box.refresh()
    c, = box.cards.values()
    for uid, chat, kind in [(1, box.owner, "private"), (box.owner, 2, "group")]:
        assert not box.private(SimpleNamespace(effective_user=SimpleNamespace(id=uid),
                                               effective_chat=SimpleNamespace(id=chat, type=kind)))
    await asyncio.gather(*(box.act(c.mid, "once", token=f"{c.nonce}:0") for _ in range(2)))
    box.client.reply_permission.assert_awaited_once_with("p", "once", session_id="B")


@pytest.mark.asyncio
async def test_multiselect_typed_answer_and_retired_message(box):
    item = form("A")
    item["fields"][0]["type"] = "multiselect"
    item["fields"].append({"key": "name", "title": "Name"})
    await box.publish("form", item)
    c, = box.cards.values()
    for action in ["0", "1", "done"]:
        await box.act(c.mid, action, token=f"{c.nonce}:0")
    assert await box.act(c.mid, "text", text="stale")
    nxt, = box.cards.values()
    await box.act(nxt.mid, "text", text="test")
    box.client.reply_form.assert_awaited_once_with(
        "form1", {"db": ["pg", "lite"], "name": "test"}, session_id="A")


@pytest.mark.asyncio
async def test_kitty_resolved_and_other_users(box, monkeypatch):
    await box.publish("form", form("A"))
    await box.event({"type": "form.replied", "data": {"sessionID": "A", "formID": "form1"}})
    assert not box.cards
    monkeypatch.setattr(inbox.database, "get_user_by_session_id", lambda sid: {"telegram_id": 1})
    await box.publish("form", form("Z"))
    assert not box.cards


@pytest.mark.asyncio
async def test_same_session_concurrent_turns(monkeypatch):
    client = OpenCodeClient()
    for method in ["_ensure_selection", "_wait", "_prompt", "list_messages"]:
        monkeypatch.setattr(client, method, AsyncMock())
    client._prompt.return_value = "mine"
    def assistant(t):
        return {"type": "assistant", "content": [{"type": "text", "text": t}]}
    old = [{"type": "user", "id": "old"}, assistant("old")]
    messages = old + [{"type": "user", "id": "mine"}, assistant("correct"),
                      {"type": "user", "id": "kitty"}, assistant("wrong")]
    client.list_messages.side_effect = [old, messages, old, old]
    result = await client.send_prompt("A", "hi")
    assert result == "correct" and result.parts == assistant("correct")["content"]
    with pytest.raises(OpenCodeError):
        await client.send_prompt("A", "hi")


@pytest.mark.asyncio
async def test_reissue_invalidates_old_message_and_failed_poll_preserves_card(box):
    await box.publish("form", form("A"))
    box.client.list_forms.side_effect = TimeoutError
    assert await box.refresh() >= 1
    await box.reissue()
    assert await box.act(1, "text", text="late")
    assert not await box.act(2, "text", text="fresh")
    box.client.reply_form.assert_awaited_once_with("form1", {"db": "fresh"}, session_id="A")


@pytest.mark.asyncio
async def test_recovery_uses_no_directory_filter(tmp_path):
    import httpx

    def respond(request):
        assert not request.url.params
        return httpx.Response(200, json={"data": []})

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as http:
        client = OpenCodeClient(directory=tmp_path, client=http)
        assert await client.list_forms(unscoped=True) == []
        assert await client.list_permissions(unscoped=True) == []


@pytest.mark.asyncio
async def test_location_only_permission_and_empty_default(box):
    box.client.get_session_status.return_value = {"A": {}, "B": {}}
    async def get(sid):
        return {"location": {"directory": "/work/" + sid}}
    box.client.get_session.side_effect = get
    async def perms(**kwargs):
        if kwargs.get("directory") == "/work/A":
            return [{"id": "p", "sessionID": "A", "action": "read", "resources": ["file"]}]
        return []
    box.client.list_permissions.side_effect = perms
    assert await box.refresh() == 0
    assert await box.refresh() == 0
    card, = box.cards.values()
    assert card.directory == "/work/A" and card.sid == "A"
    box.bot.send_message.assert_awaited_once()
    box.bot.edit_message_text.assert_not_called()
    box.client.get_session_status.return_value = {}
    box.client.list_permissions.side_effect = None
    await box.refresh()
    assert not box.cards
